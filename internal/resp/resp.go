// Package resp is a small Redis client: RESP2 protocol, a bounded connection
// pool, AUTH, optional TLS. It is deliberately tiny so every line is auditable
// and the service has no third-party dependencies.
package resp

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Error is an error reply sent by Redis itself (as opposed to a network error).
type Error string

func (e Error) Error() string { return string(e) }

// ErrNil is not used for replies; nil bulk strings are returned as a nil value.

type Options struct {
	Addr        string
	Username    string
	Password    string
	DB          int
	TLS         bool
	ServerName  string
	PoolSize    int
	DialTimeout time.Duration
	IOTimeout   time.Duration
}

// ParseURL understands redis://[user:pass@]host[:port][/db] and rediss:// (TLS).
func ParseURL(raw string) (Options, error) {
	var o Options
	u, err := url.Parse(raw)
	if err != nil {
		return o, fmt.Errorf("invalid redis url")
	}
	switch u.Scheme {
	case "redis":
	case "rediss":
		o.TLS = true
	default:
		return o, fmt.Errorf("redis url must start with redis:// or rediss://")
	}
	host, port := u.Hostname(), u.Port()
	if host == "" {
		return o, fmt.Errorf("redis url has no host")
	}
	if port == "" {
		port = "6379"
	}
	o.Addr = net.JoinHostPort(host, port)
	o.ServerName = host
	if u.User != nil {
		o.Username = u.User.Username()
		o.Password, _ = u.User.Password()
	}
	if p := strings.Trim(u.Path, "/"); p != "" {
		n, err := strconv.Atoi(p)
		if err != nil {
			return o, fmt.Errorf("redis url db must be a number")
		}
		o.DB = n
	}
	return o, nil
}

type conn struct {
	c net.Conn
	r *bufio.Reader
	w *bufio.Writer
}

// Pool is a bounded pool of connections. At most PoolSize commands are in
// flight; further callers wait (respecting their context).
type Pool struct {
	o     Options
	sem   chan struct{}
	idle  chan *conn
	inUse atomic.Int64
}

func NewPool(o Options) *Pool {
	if o.PoolSize <= 0 {
		o.PoolSize = 64
	}
	if o.DialTimeout <= 0 {
		o.DialTimeout = 3 * time.Second
	}
	if o.IOTimeout <= 0 {
		o.IOTimeout = 5 * time.Second
	}
	return &Pool{o: o, sem: make(chan struct{}, o.PoolSize), idle: make(chan *conn, o.PoolSize)}
}

func (p *Pool) InUse() int64 { return p.inUse.Load() }
func (p *Pool) Size() int    { return p.o.PoolSize }

func (p *Pool) dial(ctx context.Context) (*conn, error) {
	d := &net.Dialer{Timeout: p.o.DialTimeout}
	var nc net.Conn
	var err error
	if p.o.TLS {
		td := &tls.Dialer{NetDialer: d, Config: &tls.Config{ServerName: p.o.ServerName, MinVersion: tls.VersionTLS12}}
		nc, err = td.DialContext(ctx, "tcp", p.o.Addr)
	} else {
		nc, err = d.DialContext(ctx, "tcp", p.o.Addr)
	}
	if err != nil {
		return nil, err
	}
	c := &conn{c: nc, r: bufio.NewReaderSize(nc, 16<<10), w: bufio.NewWriterSize(nc, 16<<10)}
	var setup [][]any
	if p.o.Password != "" {
		if p.o.Username != "" {
			setup = append(setup, []any{"AUTH", p.o.Username, p.o.Password})
		} else {
			setup = append(setup, []any{"AUTH", p.o.Password})
		}
	}
	if p.o.DB != 0 {
		setup = append(setup, []any{"SELECT", p.o.DB})
	}
	if len(setup) > 0 {
		replies, err := c.roundTrip(setup, p.o.DialTimeout)
		if err == nil {
			for _, r := range replies {
				if e, ok := r.(Error); ok {
					err = e
					break
				}
			}
		}
		if err != nil {
			nc.Close()
			return nil, err
		}
	}
	return c, nil
}

func (c *conn) roundTrip(cmds [][]any, timeout time.Duration) ([]any, error) {
	if err := c.c.SetDeadline(time.Now().Add(timeout)); err != nil {
		return nil, err
	}
	for _, cmd := range cmds {
		writeCommand(c.w, cmd)
	}
	if err := c.w.Flush(); err != nil {
		return nil, err
	}
	out := make([]any, len(cmds))
	for i := range cmds {
		v, err := readReply(c.r)
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

// Pipeline sends all commands on one connection and returns one reply per
// command. Redis error replies come back as values of type Error.
//
// On a network error the whole pipeline is retried once on a fresh
// connection. Callers must therefore only send commands that are safe to
// repeat; every script in this service is written to be.
func (p *Pool) Pipeline(ctx context.Context, cmds [][]any) ([]any, error) {
	select {
	case p.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	p.inUse.Add(1)
	defer func() { p.inUse.Add(-1); <-p.sem }()

	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		var c *conn
		if attempt == 0 {
			select {
			case c = <-p.idle:
			default:
			}
		}
		if c == nil {
			var err error
			if c, err = p.dial(ctx); err != nil {
				return nil, err
			}
		}
		out, err := c.roundTrip(cmds, p.o.IOTimeout)
		if err == nil {
			select {
			case p.idle <- c:
			default:
				c.c.Close()
			}
			return out, nil
		}
		// A connection that failed mid-conversation is never reused: its stream
		// may hold half a reply.
		c.c.Close()
		lastErr = err
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			// Redis is slow, not gone. The command may still be running, so
			// sending it again would only add load.
			break
		}
		// The connection was dead (Redis restarted). The other pooled ones
		// almost certainly are too: drop them all and retry once on a freshly
		// dialled connection.
		p.Close()
	}
	return nil, lastErr
}

// Do runs one command. A Redis error reply is returned as the error.
func (p *Pool) Do(ctx context.Context, args ...any) (any, error) {
	out, err := p.Pipeline(ctx, [][]any{args})
	if err != nil {
		return nil, err
	}
	if e, ok := out[0].(Error); ok {
		return nil, e
	}
	return out[0], nil
}

// Close drops every idle connection. The pool stays usable: it dials again on demand.
func (p *Pool) Close() {
	for {
		select {
		case c := <-p.idle:
			c.c.Close()
		default:
			return
		}
	}
}

func writeCommand(w *bufio.Writer, args []any) {
	w.WriteByte('*')
	w.WriteString(strconv.Itoa(len(args)))
	w.WriteString("\r\n")
	for _, a := range args {
		var s string
		switch v := a.(type) {
		case string:
			s = v
		case []byte:
			s = string(v)
		case int:
			s = strconv.Itoa(v)
		case int64:
			s = strconv.FormatInt(v, 10)
		default:
			s = fmt.Sprint(v)
		}
		w.WriteByte('$')
		w.WriteString(strconv.Itoa(len(s)))
		w.WriteString("\r\n")
		w.WriteString(s)
		w.WriteString("\r\n")
	}
}

var errProtocol = errors.New("redis protocol error")

func readLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	if len(line) < 3 || line[len(line)-2] != '\r' {
		return "", errProtocol
	}
	return line[:len(line)-2], nil
}

// readReply returns string (simple or bulk), int64, nil, []any, or Error.
func readReply(r *bufio.Reader) (any, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	body := line[1:]
	switch line[0] {
	case '+':
		return body, nil
	case '-':
		return Error(body), nil
	case ':':
		n, err := strconv.ParseInt(body, 10, 64)
		if err != nil {
			return nil, errProtocol
		}
		return n, nil
	case '$':
		n, err := strconv.Atoi(body)
		if err != nil {
			return nil, errProtocol
		}
		if n < 0 {
			return nil, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		return string(buf[:n]), nil
	case '*':
		n, err := strconv.Atoi(body)
		if err != nil {
			return nil, errProtocol
		}
		if n < 0 {
			return nil, nil
		}
		arr := make([]any, n)
		for i := range arr {
			if arr[i], err = readReply(r); err != nil {
				return nil, err
			}
		}
		return arr, nil
	}
	return nil, errProtocol
}
