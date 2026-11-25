// Package api is the HTTP layer: routing, authentication, validation, logging.
// It decides nothing about allotment; that happens atomically in the store.
package api

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"ncd-orderbook/internal/auth"
	"ncd-orderbook/internal/metrics"
	"ncd-orderbook/internal/resp"
	"ncd-orderbook/internal/store"
)

type Server struct {
	Store    *store.Store
	Pool     *resp.Pool
	Signer   *auth.Signer
	AdminKey string
	Log      *slog.Logger
	Instance string

	hist     *metrics.Histogram
	inFlight atomic.Int64
	started  time.Time
	mux      *http.ServeMux
}

const maxBody = 64 << 10

func (s *Server) Handler() http.Handler {
	s.hist = metrics.NewHistogram()
	s.started = time.Now()
	m := http.NewServeMux()
	m.HandleFunc("GET /healthz", s.healthz)
	m.HandleFunc("GET /readyz", s.readyz)
	m.HandleFunc("GET /metrics", s.metrics)
	m.HandleFunc("POST /clients", s.admin(s.createClient))
	m.HandleFunc("POST /auth/token", s.admin(s.issueToken))
	m.HandleFunc("POST /issues", s.admin(s.createIssue))
	m.HandleFunc("GET /issues/{id}", s.getIssue)
	m.HandleFunc("GET /issues/{id}/audit", s.admin(s.auditIssue))
	m.HandleFunc("POST /issues/{id}/close", s.admin(s.closeIssue))
	m.HandleFunc("POST /issues/{id}/applications", s.investor(s.apply))
	m.HandleFunc("POST /applications/{id}/withdraw", s.investor(s.withdraw))
	s.mux = m
	return http.HandlerFunc(s.serve)
}

// ---------- per-request plumbing ----------

// reqInfo collects what the single log line for a request will say.
// It must never hold a PAN, a token, or a request body.
type reqInfo struct {
	id         string
	attrs      []slog.Attr
	hasOutcome bool
}

type ctxKey struct{}

func info(r *http.Request) *reqInfo {
	ri, _ := r.Context().Value(ctxKey{}).(*reqInfo)
	if ri == nil {
		ri = &reqInfo{}
	}
	return ri
}

func (ri *reqInfo) set(key string, value any) {
	if key == "outcome" {
		ri.hasOutcome = true
	}
	ri.attrs = append(ri.attrs, slog.Any(key, value))
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

var requestIDRe = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

func randHex(nBytes int) string {
	b := make([]byte, nBytes)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ri := &reqInfo{id: r.Header.Get("X-Request-Id")}
	if !requestIDRe.MatchString(ri.id) {
		ri.id = randHex(8)
	}
	w.Header().Set("X-Request-Id", ri.id)
	sw := &statusWriter{ResponseWriter: w}
	r = r.WithContext(context.WithValue(r.Context(), ctxKey{}, ri))
	r.Body = http.MaxBytesReader(sw, r.Body, maxBody)
	s.inFlight.Add(1)

	defer func() {
		s.inFlight.Add(-1)
		if rec := recover(); rec != nil {
			if sw.status == 0 {
				writeError(sw, r, http.StatusInternalServerError, "internal_error", "unexpected error")
			}
			s.Log.Error("panic", "request_id", ri.id, "panic", rec)
		}
		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		if sw.status == 0 {
			sw.status = http.StatusOK
		}
		d := time.Since(start)
		s.hist.Observe(route, strconv.Itoa(sw.status), d)
		level := slog.LevelInfo
		if route == "GET /healthz" || route == "GET /readyz" || route == "GET /metrics" {
			level = slog.LevelDebug
		}
		// Every application and withdrawal is logged with an outcome, including
		// the ones turned away before the allotment decision.
		if !ri.hasOutcome && (route == "POST /issues/{id}/applications" || route == "POST /applications/{id}/withdraw") {
			switch {
			case sw.status >= 500:
				ri.set("outcome", "error")
			case sw.status == http.StatusUnauthorized:
				ri.set("outcome", "unauthenticated")
			default:
				ri.set("outcome", "rejected_invalid")
			}
		}
		attrs := append([]slog.Attr{
			slog.String("request_id", ri.id), slog.String("instance", s.Instance),
			slog.String("route", route), slog.Int("status", sw.status),
			slog.Float64("duration_ms", float64(d.Microseconds())/1000),
		}, ri.attrs...)
		s.Log.LogAttrs(r.Context(), level, "request", attrs...)
	}()
	s.mux.ServeHTTP(sw, r)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

type errorBody struct {
	Error     string   `json:"error"`
	Reason    string   `json:"reason,omitempty"`
	Message   string   `json:"message"`
	Series    []string `json:"series,omitempty"`
	RequestID string   `json:"request_id"`
}

func writeError(w http.ResponseWriter, r *http.Request, status int, code, msg string) {
	writeJSON(w, status, errorBody{Error: code, Message: msg, RequestID: info(r).id})
}

var declineMessages = map[string]string{
	"category_exhausted":   "not enough units left in the category",
	"pan_limit_exceeded":   "would take the PAN over its category limit",
	"idempotency_conflict": "this Idempotency-Key was already used with a different body",
	"issue_closed":         "issue is not open",
	"series_exhausted":     "a requested series has too few units left under its cap",
	"already_withdrawn":    "application was already withdrawn",
}

func writeDecline(w http.ResponseWriter, r *http.Request, reason string, series []string) {
	writeJSON(w, http.StatusConflict, errorBody{Error: "declined", Reason: reason,
		Message: declineMessages[reason], Series: series, RequestID: info(r).id})
}

// storeError maps datastore failures. The service fails closed: if Redis
// cannot confirm a decision, nothing is accepted.
func (s *Server) storeError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, r, http.StatusNotFound, "not_found", "not found")
		return
	}
	if r.Context().Err() != nil {
		// The caller hung up while the request was queued. Nobody received a
		// response, so this is not recorded as a server error (499 = client closed).
		info(r).set("outcome", "client_gone")
		w.WriteHeader(499)
		return
	}
	info(r).set("error", "datastore_unavailable")
	s.Log.Error("datastore error", "request_id", info(r).id, "err", err.Error())
	w.Header().Set("Retry-After", "1")
	writeError(w, r, http.StatusServiceUnavailable, "datastore_unavailable", "datastore unavailable, retry with the same Idempotency-Key")
}

// decode reads a JSON body. Bad syntax is 400; a well-formed body of the wrong
// shape is 422. Error text is never echoed, since bodies can contain a PAN.
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	data, err := io.ReadAll(r.Body)
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, r, http.StatusRequestEntityTooLarge, "body_too_large", "request body too large")
		} else {
			writeError(w, r, http.StatusBadRequest, "bad_request", "could not read request body")
		}
		return false
	}
	if !json.Valid(data) {
		writeError(w, r, http.StatusBadRequest, "invalid_json", "request body is not valid JSON")
		return false
	}
	if err := json.Unmarshal(data, v); err != nil {
		writeError(w, r, http.StatusUnprocessableEntity, "invalid_body", "request body has the wrong shape")
		return false
	}
	return true
}

func unprocessable(w http.ResponseWriter, r *http.Request, msg string) {
	writeError(w, r, http.StatusUnprocessableEntity, "invalid_request", msg)
}

// ---------- authentication ----------

func bearer(r *http.Request) string {
	h := r.Header.Get("Authorization")
	if len(h) > 7 && strings.EqualFold(h[:7], "Bearer ") {
		return strings.TrimSpace(h[7:])
	}
	return ""
}

func (s *Server) admin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("X-Admin-Key")
		if key == "" {
			key = r.Header.Get("X-API-Key")
		}
		if key == "" {
			key = bearer(r)
		}
		if subtle.ConstantTimeCompare([]byte(key), []byte(s.AdminKey)) != 1 {
			writeError(w, r, http.StatusUnauthorized, "unauthorized", "missing or wrong admin key")
			return
		}
		next(w, r)
	}
}

type clientCtx struct{}

func (s *Server) investor(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		code, err := s.Signer.Verify(bearer(r), time.Now())
		if err != nil {
			writeError(w, r, http.StatusUnauthorized, "unauthorized", "missing or invalid bearer token")
			return
		}
		info(r).set("client_code", code)
		next(w, r.WithContext(context.WithValue(r.Context(), clientCtx{}, code)))
	}
}

func clientCode(r *http.Request) string { c, _ := r.Context().Value(clientCtx{}).(string); return c }
