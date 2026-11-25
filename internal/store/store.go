// Package store holds all state in Redis. Every state change is exactly one
// Lua script (see lua/*.lua), so each change is atomic and serial.
package store

import (
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"ncd-orderbook/internal/resp"
)

//go:embed lua/apply.lua
var applySrc string

//go:embed lua/withdraw.lua
var withdrawSrc string

//go:embed lua/close.lua
var closeSrc string

//go:embed lua/create_issue.lua
var createIssueSrc string

//go:embed lua/create_client.lua
var createClientSrc string

type script struct{ src, sha string }

func newScript(src string) script {
	h := sha1.Sum([]byte(src))
	return script{src: src, sha: hex.EncodeToString(h[:])}
}

var (
	applyScript        = newScript(applySrc)
	withdrawScript     = newScript(withdrawSrc)
	closeScript        = newScript(closeSrc)
	createIssueScript  = newScript(createIssueSrc)
	createClientScript = newScript(createClientSrc)
)

var (
	ErrNotFound    = errors.New("not found")
	ErrConflict    = errors.New("conflict")
	ErrUnavailable = errors.New("datastore unavailable")
)

// IdempotencyTTLAfterClose is how long idempotency keys live once an issue closes.
const IdempotencyTTLAfterClose = 7 * 24 * time.Hour

type Store struct {
	rdb    *resp.Pool // scripts: every state change
	aux    *resp.Pool // reads, readiness, metrics and close
	panKey []byte     // keys the PAN hash
	issues sync.Map   // issue id -> *IssueConfig (immutable once created)
}

// New takes two pools on purpose. During a stampede thousands of applications
// queue for the script pool; issue polls, /readyz and /metrics use their own
// connections so they are answered promptly instead of waiting in that queue.
func New(rdb, aux *resp.Pool, panHashKey []byte) *Store {
	return &Store{rdb: rdb, aux: aux, panKey: panHashKey}
}

// eval runs a script by SHA and falls back to sending the source when Redis
// does not have it cached (first use, or after a Redis restart).
func (s *Store) eval(ctx context.Context, sc script, keys []string, args ...any) ([]string, error) {
	return s.evalOn(ctx, s.rdb, sc, keys, args...)
}

func (s *Store) evalOn(ctx context.Context, pool *resp.Pool, sc script, keys []string, args ...any) ([]string, error) {
	cmd := make([]any, 0, 3+len(keys)+len(args))
	cmd = append(cmd, "EVALSHA", sc.sha, len(keys))
	for _, k := range keys {
		cmd = append(cmd, k)
	}
	cmd = append(cmd, args...)
	v, err := pool.Do(ctx, cmd...)
	var re resp.Error
	if errors.As(err, &re) && strings.HasPrefix(string(re), "NOSCRIPT") {
		cmd[0], cmd[1] = "EVAL", sc.src
		v, err = pool.Do(ctx, cmd...)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	arr, ok := v.([]any)
	if !ok || len(arr) == 0 {
		return nil, fmt.Errorf("%w: unexpected script reply", ErrUnavailable)
	}
	out := make([]string, len(arr))
	for i, x := range arr {
		switch t := x.(type) {
		case string:
			out[i] = t
		case int64:
			out[i] = strconv.FormatInt(t, 10)
		}
	}
	return out, nil
}

func (s *Store) do(ctx context.Context, args ...any) (any, error) {
	v, err := s.aux.Do(ctx, args...)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	return v, nil
}

func clientKey(code string) string { return "client:" + code }
func issueKey(id string) string    { return "issue:" + id }
func idemKey(id string) string     { return "issue:" + id + ":idem" }
func panKey(id string) string      { return "issue:" + id + ":pan" }
func appsKey(id string) string     { return "issue:" + id + ":apps" }
func appKey(id string) string      { return "app:" + id }

const issuesIndex = "issues"

// ---------- clients ----------

// panRef stands in for the PAN everywhere: HMAC-SHA256 under a server-side key.
// Two client codes with the same PAN get the same reference, which is all the
// per-PAN limit needs. The PAN itself is never written to Redis.
func (s *Store) panRef(pan string) string {
	m := hmac.New(sha256.New, s.panKey)
	m.Write([]byte(pan))
	return hex.EncodeToString(m.Sum(nil)[:16])
}

// MaskPAN turns ABCDE1234F into ABCXXXX34F.
func MaskPAN(pan string) string {
	if len(pan) != 10 {
		return "XXXXXXXXXX"
	}
	return pan[:3] + "XXXX" + pan[7:]
}

type Client struct {
	ClientCode string `json:"client_code"`
	PanMasked  string `json:"pan_masked"`
	Category   string `json:"category"`
}

// CreateClient returns created=false when the identical client already existed.
func (s *Store) CreateClient(ctx context.Context, code, pan, category string) (c Client, created bool, err error) {
	c = Client{ClientCode: code, PanMasked: MaskPAN(pan), Category: category}
	r, err := s.eval(ctx, createClientScript, []string{clientKey(code)}, s.panRef(pan), c.PanMasked, category)
	if err != nil {
		return c, false, err
	}
	switch r[0] {
	case "created":
		return c, true, nil
	case "exists":
		return c, false, nil
	}
	return c, false, ErrConflict
}

func (s *Store) ClientExists(ctx context.Context, code string) (bool, error) {
	v, err := s.do(ctx, "EXISTS", clientKey(code))
	if err != nil {
		return false, err
	}
	return v.(int64) == 1, nil
}

// ---------- issues ----------

type SeriesConfig struct {
	Code        string `json:"code"`
	TenorMonths int64  `json:"tenor_months"`
	CouponBps   int64  `json:"coupon_bps"`
	Frequency   string `json:"frequency"`
	CapUnits    int64  `json:"cap_units"`
}

type CategoryConfig struct {
	Code             string `json:"code"`
	QuotaUnits       int64  `json:"quota_units"`
	PerPanLimitPaise *int64 `json:"per_pan_limit_paise,omitempty"`
}

// IssueConfig is the part of an issue that never changes after creation.
type IssueConfig struct {
	ID             string           `json:"id"`
	Name           string           `json:"name"`
	FaceValuePaise int64            `json:"face_value_paise"`
	MinUnits       int64            `json:"min_units"`
	Series         []SeriesConfig   `json:"series"`
	Categories     []CategoryConfig `json:"categories"`
}

func (c *IssueConfig) HasSeries(code string) bool {
	for _, s := range c.Series {
		if s.Code == code {
			return true
		}
	}
	return false
}

type SeriesState struct {
	SeriesConfig
	AcceptedUnits  int64 `json:"accepted_units"`
	AvailableUnits int64 `json:"available_units"`
}

type CategoryState struct {
	CategoryConfig
	AcceptedUnits  int64 `json:"accepted_units"`
	AvailableUnits int64 `json:"available_units"`
}

// IssueState is one consistent snapshot: it is built from a single HGETALL.
type IssueState struct {
	ID             string          `json:"id"`
	Name           string          `json:"name"`
	Status         string          `json:"status"`
	FaceValuePaise int64           `json:"face_value_paise"`
	MinUnits       int64           `json:"min_units"`
	Categories     []CategoryState `json:"categories"`
	Series         []SeriesState   `json:"series"`
	LastSequenceNo int64           `json:"last_sequence_no"`
	CreatedAt      string          `json:"created_at"`
	ClosedAt       *string         `json:"closed_at"`

	// Counters maintained inside the scripts; exported at /metrics.
	AcceptedApps map[string]int64 `json:"-"` // by category
	Declined     map[string]int64 `json:"-"` // by reason
	Withdrawals  int64            `json:"-"`
}

func (s *Store) CreateIssue(ctx context.Context, cfg IssueConfig) (*IssueState, error) {
	blob, _ := json.Marshal(cfg)
	args := []any{cfg.ID, "config", string(blob)}
	for _, c := range cfg.Categories {
		args = append(args, "c:"+c.Code+":quota", c.QuotaUnits, "c:"+c.Code+":acc", 0)
		if c.PerPanLimitPaise != nil {
			args = append(args, "c:"+c.Code+":panlimit", *c.PerPanLimitPaise)
		}
	}
	for _, se := range cfg.Series {
		args = append(args, "s:"+se.Code+":cap", se.CapUnits, "s:"+se.Code+":acc", 0)
	}
	r, err := s.eval(ctx, createIssueScript, []string{issueKey(cfg.ID), issuesIndex}, args...)
	if err != nil {
		return nil, err
	}
	return stateFromHash(cfg.ID, pairs(r[1:]))
}

func pairs(flat []string) map[string]string {
	m := make(map[string]string, len(flat)/2)
	for i := 0; i+1 < len(flat); i += 2 {
		m[flat[i]] = flat[i+1]
	}
	return m
}

func toMap(v any) map[string]string {
	arr, _ := v.([]any)
	m := make(map[string]string, len(arr)/2)
	for i := 0; i+1 < len(arr); i += 2 {
		k, _ := arr[i].(string)
		val, _ := arr[i+1].(string)
		m[k] = val
	}
	return m
}

func atoi(s string) int64 { n, _ := strconv.ParseInt(s, 10, 64); return n }

// FormatMicros turns Redis server time (microseconds since epoch) into RFC 3339.
func FormatMicros(us string) string {
	n := atoi(us)
	if n == 0 {
		return ""
	}
	return time.UnixMicro(n).UTC().Format("2006-01-02T15:04:05.000000Z")
}

func stateFromHash(id string, m map[string]string) (*IssueState, error) {
	var cfg IssueConfig
	if err := json.Unmarshal([]byte(m["config"]), &cfg); err != nil {
		return nil, fmt.Errorf("%w: corrupt issue config", ErrUnavailable)
	}
	st := &IssueState{
		ID: id, Name: cfg.Name, Status: m["status"], FaceValuePaise: cfg.FaceValuePaise,
		MinUnits: cfg.MinUnits, LastSequenceNo: atoi(m["seq"]), CreatedAt: FormatMicros(m["created_at"]),
		AcceptedApps: map[string]int64{}, Declined: map[string]int64{}, Withdrawals: atoi(m["m:wd"]),
	}
	if c := m["closed_at"]; c != "" {
		f := FormatMicros(c)
		st.ClosedAt = &f
	}
	for _, c := range cfg.Categories {
		acc := atoi(m["c:"+c.Code+":acc"])
		st.Categories = append(st.Categories, CategoryState{c, acc, c.QuotaUnits - acc})
		st.AcceptedApps[c.Code] = atoi(m["m:acc:"+c.Code])
	}
	for _, se := range cfg.Series {
		acc := atoi(m["s:"+se.Code+":acc"])
		st.Series = append(st.Series, SeriesState{se, acc, se.CapUnits - acc})
	}
	for k, v := range m {
		if strings.HasPrefix(k, "m:dec:") {
			st.Declined[k[6:]] = atoi(v)
		}
	}
	return st, nil
}

func (s *Store) GetIssue(ctx context.Context, id string) (*IssueState, error) {
	v, err := s.do(ctx, "HGETALL", issueKey(id))
	if err != nil {
		return nil, err
	}
	m := toMap(v)
	if len(m) == 0 {
		return nil, ErrNotFound
	}
	return stateFromHash(id, m)
}

// IssueConfig returns the immutable part of an issue, cached in process.
func (s *Store) IssueConfig(ctx context.Context, id string) (*IssueConfig, error) {
	if c, ok := s.issues.Load(id); ok {
		return c.(*IssueConfig), nil
	}
	v, err := s.do(ctx, "HGET", issueKey(id), "config")
	if err != nil {
		return nil, err
	}
	blob, ok := v.(string)
	if !ok {
		return nil, ErrNotFound
	}
	var cfg IssueConfig
	if err := json.Unmarshal([]byte(blob), &cfg); err != nil {
		return nil, fmt.Errorf("%w: corrupt issue config", ErrUnavailable)
	}
	s.issues.Store(id, &cfg)
	return &cfg, nil
}

// RecentIssues returns snapshots of the most recently created issues.
func (s *Store) RecentIssues(ctx context.Context, limit int) ([]*IssueState, error) {
	v, err := s.do(ctx, "ZREVRANGE", issuesIndex, 0, limit-1)
	if err != nil {
		return nil, err
	}
	ids, _ := v.([]any)
	if len(ids) == 0 {
		return nil, nil
	}
	cmds := make([][]any, len(ids))
	for i, id := range ids {
		cmds[i] = []any{"HGETALL", issueKey(id.(string))}
	}
	replies, err := s.aux.Pipeline(ctx, cmds)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	var out []*IssueState
	for i, r := range replies {
		if st, err := stateFromHash(ids[i].(string), toMap(r)); err == nil {
			out = append(out, st)
		}
	}
	return out, nil
}

func (s *Store) CloseIssue(ctx context.Context, id string) (*IssueState, error) {
	// Close goes through the aux pool so the admin's close is not stuck in the
	// queue behind the very applications it is meant to cut off.
	r, err := s.evalOn(ctx, s.aux, closeScript, []string{issueKey(id), idemKey(id)}, int64(IdempotencyTTLAfterClose/time.Second))
	if err != nil {
		return nil, err
	}
	if r[0] != "ok" {
		return nil, ErrNotFound
	}
	return stateFromHash(id, pairs(r[1:]))
}

// ---------- applications ----------

type Line struct {
	Series string `json:"series"`
	Units  int64  `json:"units"`
}

type Application struct {
	ApplicationID string  `json:"application_id"`
	IssueID       string  `json:"issue_id"`
	ClientCode    string  `json:"client_code"`
	PanMasked     string  `json:"pan_masked"`
	Category      string  `json:"category"`
	Lines         []Line  `json:"lines"`
	TotalUnits    int64   `json:"total_units"`
	AmountPaise   int64   `json:"amount_paise"`
	SequenceNo    int64   `json:"sequence_no"`
	Status        string  `json:"status"`
	CreatedAt     string  `json:"created_at"`
	WithdrawnAt   *string `json:"withdrawn_at,omitempty"`
}

func encodeLines(lines []Line) string {
	parts := make([]string, len(lines))
	for i, l := range lines {
		parts[i] = l.Series + ":" + strconv.FormatInt(l.Units, 10)
	}
	return strings.Join(parts, ",")
}

func decodeLines(s string) []Line {
	var out []Line
	for _, p := range strings.Split(s, ",") {
		if i := strings.LastIndexByte(p, ':'); i > 0 {
			out = append(out, Line{p[:i], atoi(p[i+1:])})
		}
	}
	return out
}

// BodyHash identifies a request body for idempotency. Lines are sorted so the
// same lines in a different order are the same request.
func BodyHash(lines []Line) string {
	sorted := append([]Line(nil), lines...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Series < sorted[j].Series })
	h := sha256.Sum256([]byte(encodeLines(sorted)))
	return hex.EncodeToString(h[:16])
}

// SplitAppID: an application id is "<issue id>-<random>", so the issue (and
// therefore every key a script needs) is known from the id alone.
func SplitAppID(appID string) (issueID string, ok bool) {
	i := strings.LastIndexByte(appID, '-')
	if i <= 0 || i == len(appID)-1 {
		return "", false
	}
	return appID[:i], true
}

type ApplyOutcome struct {
	Kind     string // accepted | replay | declined | no_client | no_issue
	Reason   string
	Category string   // set for declines
	Series   []string // for series_exhausted
	App      *Application
}

// Apply runs the atomic allotment decision. appID is this request's proposed
// application id; amountPaise = totalUnits * face value, computed by the caller.
func (s *Store) Apply(ctx context.Context, issueID, clientCode, idemKeyHdr, appID string, lines []Line, totalUnits, amountPaise int64) (*ApplyOutcome, error) {
	args := []any{clientCode, idemKeyHdr, BodyHash(lines), appID, encodeLines(lines), totalUnits, amountPaise, len(lines)}
	for _, l := range lines {
		args = append(args, l.Series, l.Units)
	}
	keys := []string{clientKey(clientCode), issueKey(issueID), idemKey(issueID), panKey(issueID), appKey(appID), appsKey(issueID), "once:" + appID}
	r, err := s.eval(ctx, applyScript, keys, args...)
	if err != nil {
		return nil, err
	}
	switch r[0] {
	case "accepted":
		return &ApplyOutcome{Kind: "accepted", App: &Application{
			ApplicationID: appID, IssueID: issueID, ClientCode: clientCode, PanMasked: r[3], Category: r[4],
			Lines: lines, TotalUnits: totalUnits, AmountPaise: amountPaise, SequenceNo: atoi(r[1]),
			Status: "accepted", CreatedAt: FormatMicros(r[2]),
		}}, nil
	case "accepted_retry", "replay":
		// The original response is rebuilt from the idempotency record alone:
		// body_hash|application_id|seq|created_at|total_units|amount|lines
		f := strings.SplitN(r[1], "|", 7)
		if len(f) != 7 {
			return nil, fmt.Errorf("%w: corrupt idempotency record", ErrUnavailable)
		}
		app := &Application{
			ApplicationID: f[1], IssueID: issueID, ClientCode: clientCode, PanMasked: r[2], Category: r[3],
			Lines: decodeLines(f[6]), TotalUnits: atoi(f[4]), AmountPaise: atoi(f[5]), SequenceNo: atoi(f[2]),
			Status: "accepted", CreatedAt: FormatMicros(f[3]),
		}
		kind := "replay"
		if r[0] == "accepted_retry" {
			kind = "accepted"
		}
		return &ApplyOutcome{Kind: kind, App: app}, nil
	case "declined":
		o := &ApplyOutcome{Kind: "declined", Reason: r[1], Category: r[3]}
		if r[1] == "series_exhausted" && r[2] != "" {
			o.Series = strings.Split(r[2], ",")
		}
		return o, nil
	case "no_client", "no_issue", "unknown_series":
		return &ApplyOutcome{Kind: r[0], Reason: strings.Join(r[1:], ",")}, nil
	}
	return nil, fmt.Errorf("%w: unexpected apply reply %q", ErrUnavailable, r[0])
}

// Withdraw returns ErrNotFound for unknown or foreign applications, and a
// non-empty reason when the withdrawal is declined.
func (s *Store) Withdraw(ctx context.Context, appID, clientCode, nonce string) (app *Application, reason string, err error) {
	issueID, ok := SplitAppID(appID)
	if !ok {
		return nil, "", ErrNotFound
	}
	keys := []string{appKey(appID), issueKey(issueID), panKey(issueID), clientKey(clientCode)}
	r, err := s.eval(ctx, withdrawScript, keys, clientCode, nonce)
	if err != nil {
		return nil, "", err
	}
	switch r[0] {
	case "ok":
		w := FormatMicros(r[8])
		return &Application{
			ApplicationID: appID, IssueID: issueID, ClientCode: clientCode, Category: r[1],
			Lines: decodeLines(r[2]), TotalUnits: atoi(r[3]), AmountPaise: atoi(r[4]), SequenceNo: atoi(r[5]),
			PanMasked: r[6], CreatedAt: FormatMicros(r[7]), Status: "withdrawn", WithdrawnAt: &w,
		}, "", nil
	case "declined":
		return nil, r[1], nil
	}
	return nil, "", ErrNotFound
}

// ---------- audit and readiness ----------

type Audit struct {
	IssueID      string           `json:"issue_id"`
	Status       string           `json:"status"`
	Applications int64            `json:"applications_accepted"`
	Withdrawn    int64            `json:"applications_withdrawn"`
	ByCategory   map[string]int64 `json:"units_from_application_lines_by_category"`
	BySeries     map[string]int64 `json:"units_from_application_lines_by_series"`
	CounterByCat map[string]int64 `json:"accepted_units_counter_by_category"`
	CounterBySer map[string]int64 `json:"accepted_units_counter_by_series"`
	Reconciled   bool             `json:"reconciled"`
	SequenceOK   bool             `json:"sequence_unique_and_increasing"`
	Note         string           `json:"note"`
}

// Audit recomputes accepted units from the application records themselves and
// compares them with the counters. It is exact when nothing is in flight (for
// example after close); during a burst the two reads are not one snapshot.
func (s *Store) Audit(ctx context.Context, issueID string) (*Audit, error) {
	v, err := s.do(ctx, "ZRANGE", appsKey(issueID), 0, -1, "WITHSCORES")
	if err != nil {
		return nil, err
	}
	arr, _ := v.([]any)
	a := &Audit{IssueID: issueID, ByCategory: map[string]int64{}, BySeries: map[string]int64{},
		CounterByCat: map[string]int64{}, CounterBySer: map[string]int64{}, SequenceOK: true,
		Note: "exact when no request is in flight, e.g. after close"}
	var prevSeq int64
	const chunk = 500
	for start := 0; start < len(arr); start += 2 * chunk {
		end := min(start+2*chunk, len(arr))
		var cmds [][]any
		for i := start; i < end; i += 2 {
			seq := atoi(arr[i+1].(string))
			if seq <= prevSeq {
				a.SequenceOK = false
			}
			prevSeq = seq
			cmds = append(cmds, []any{"HMGET", appKey(arr[i].(string)), "status", "category", "lines", "seq"})
		}
		replies, err := s.aux.Pipeline(ctx, cmds)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
		}
		for _, r := range replies {
			f, _ := r.([]any)
			if len(f) < 4 {
				continue
			}
			status, _ := f[0].(string)
			cat, _ := f[1].(string)
			lines, _ := f[2].(string)
			if status != "accepted" {
				a.Withdrawn++
				continue
			}
			a.Applications++
			for _, l := range decodeLines(lines) {
				a.ByCategory[cat] += l.Units
				a.BySeries[l.Series] += l.Units
			}
		}
	}
	st, err := s.GetIssue(ctx, issueID)
	if err != nil {
		return nil, err
	}
	a.Status = st.Status
	a.Reconciled = true
	for _, c := range st.Categories {
		a.CounterByCat[c.Code] = c.AcceptedUnits
		if a.ByCategory[c.Code] != c.AcceptedUnits {
			a.Reconciled = false
		}
	}
	for _, se := range st.Series {
		a.CounterBySer[se.Code] = se.AcceptedUnits
		if a.BySeries[se.Code] != se.AcceptedUnits {
			a.Reconciled = false
		}
	}
	return a, nil
}

// Ready proves the datastore can take a write right now: it is reachable, not
// loading, not a read-only replica, and not refusing writes.
func (s *Store) Ready(ctx context.Context) error {
	_, err := s.aux.Do(ctx, "SET", "readyz:probe", strconv.FormatInt(time.Now().UnixMilli(), 10), "EX", 60)
	return err
}
