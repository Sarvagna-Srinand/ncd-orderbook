package api

import (
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"ncd-orderbook/internal/store"
)

var (
	clientCodeRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,32}$`)
	panRe        = regexp.MustCompile(`^[A-Z]{5}[0-9]{4}[A-Z]$`)
	codeRe       = regexp.MustCompile(`^[A-Za-z0-9_-]{1,16}$`)
	issueIDRe    = regexp.MustCompile(`^i[0-9a-f]{10}$`)
	appIDRe      = regexp.MustCompile(`^i[0-9a-f]{10}-[0-9a-f]{24}$`)
	idemKeyRe    = regexp.MustCompile(`^[\x21-\x7e]{1,128}$`)
	categories   = map[string]bool{"I": true, "II": true, "III": true, "IV": true}
)

const (
	maxSafeAmount = int64(9_000_000_000_000_000) // below 2^53, so Lua's doubles stay exact
	maxLineUnits  = int64(100_000_000)
	maxFaceValue  = int64(1_000_000_000)
	maxSeries     = 50
)

// ---------- clients and tokens (admin) ----------

func (s *Server) createClient(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ClientCode string `json:"client_code"`
		PAN        string `json:"pan"`
		Category   string `json:"category"`
	}
	if !decode(w, r, &b) {
		return
	}
	pan := strings.ToUpper(strings.TrimSpace(b.PAN))
	switch {
	case !clientCodeRe.MatchString(b.ClientCode):
		unprocessable(w, r, "client_code must be 1-32 characters of A-Z, a-z, 0-9, _ or -")
		return
	case !panRe.MatchString(pan):
		unprocessable(w, r, "pan must look like ABCDE1234F")
		return
	case !categories[b.Category]:
		unprocessable(w, r, "category must be one of I, II, III, IV")
		return
	}
	info(r).set("client_code", b.ClientCode)
	c, created, err := s.Store.CreateClient(r.Context(), b.ClientCode, pan, b.Category)
	if errors.Is(err, store.ErrConflict) {
		writeError(w, r, http.StatusConflict, "client_exists", "client_code already exists with a different pan or category")
		return
	}
	if err != nil {
		s.storeError(w, r, err)
		return
	}
	status := http.StatusCreated
	if !created {
		status = http.StatusOK
	}
	writeJSON(w, status, c)
}

func (s *Server) issueToken(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ClientCode string `json:"client_code"`
	}
	if !decode(w, r, &b) {
		return
	}
	if !clientCodeRe.MatchString(b.ClientCode) {
		unprocessable(w, r, "client_code is required")
		return
	}
	info(r).set("client_code", b.ClientCode)
	ok, err := s.Store.ClientExists(r.Context(), b.ClientCode)
	if err != nil {
		s.storeError(w, r, err)
		return
	}
	if !ok {
		writeError(w, r, http.StatusNotFound, "not_found", "unknown client_code")
		return
	}
	tok := s.Signer.Issue(b.ClientCode, time.Now())
	writeJSON(w, http.StatusOK, map[string]any{
		"token":        tok,
		"access_token": tok, // same value, for clients that expect the OAuth field name
		"token_type":   "Bearer",
		"expires_in":   int64(s.Signer.TTL() / time.Second),
	})
}

// ---------- issues ----------

func (s *Server) createIssue(w http.ResponseWriter, r *http.Request) {
	var cfg store.IssueConfig
	if !decode(w, r, &cfg) {
		return
	}
	if msg := validateIssue(&cfg); msg != "" {
		unprocessable(w, r, msg)
		return
	}
	cfg.ID = "i" + randHex(5)
	info(r).set("issue_id", cfg.ID)
	st, err := s.Store.CreateIssue(r.Context(), cfg)
	if err != nil {
		s.storeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, st)
}

func validateIssue(c *store.IssueConfig) string {
	if c.Name == "" || len(c.Name) > 100 {
		return "name is required (max 100 characters)"
	}
	if c.FaceValuePaise <= 0 || c.FaceValuePaise > maxFaceValue {
		return "face_value_paise must be a positive integer"
	}
	if c.MinUnits < 1 {
		return "min_units must be at least 1"
	}
	if len(c.Series) == 0 || len(c.Series) > maxSeries {
		return "series must have between 1 and 50 entries"
	}
	if len(c.Categories) == 0 {
		return "categories must not be empty"
	}
	maxUnits := maxSafeAmount / c.FaceValuePaise
	seen := map[string]bool{}
	for _, se := range c.Series {
		if !codeRe.MatchString(se.Code) || seen["s"+se.Code] {
			return "series codes must be unique and 1-16 characters of A-Z, a-z, 0-9, _ or -"
		}
		seen["s"+se.Code] = true
		if se.CapUnits < 0 || se.CapUnits > maxUnits {
			return "series cap_units out of range"
		}
		if se.TenorMonths < 0 || se.CouponBps < 0 {
			return "tenor_months and coupon_bps must not be negative"
		}
	}
	for _, ca := range c.Categories {
		if !categories[ca.Code] || seen["c"+ca.Code] {
			return "category codes must be unique and one of I, II, III, IV"
		}
		seen["c"+ca.Code] = true
		if ca.QuotaUnits < 0 || ca.QuotaUnits > maxUnits {
			return "category quota_units out of range"
		}
		if ca.PerPanLimitPaise != nil && (*ca.PerPanLimitPaise <= 0 || *ca.PerPanLimitPaise > maxSafeAmount) {
			return "per_pan_limit_paise out of range"
		}
	}
	return ""
}

func (s *Server) getIssue(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !issueIDRe.MatchString(id) {
		writeError(w, r, http.StatusNotFound, "not_found", "issue not found")
		return
	}
	st, err := s.Store.GetIssue(r.Context(), id)
	if err != nil {
		s.storeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) auditIssue(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !issueIDRe.MatchString(id) {
		writeError(w, r, http.StatusNotFound, "not_found", "issue not found")
		return
	}
	a, err := s.Store.Audit(r.Context(), id)
	if err != nil {
		s.storeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, a)
}

func (s *Server) closeIssue(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !issueIDRe.MatchString(id) {
		writeError(w, r, http.StatusNotFound, "not_found", "issue not found")
		return
	}
	info(r).set("issue_id", id)
	st, err := s.Store.CloseIssue(r.Context(), id)
	if err != nil {
		s.storeError(w, r, err)
		return
	}
	info(r).set("outcome", "closed")
	info(r).set("last_sequence_no", st.LastSequenceNo)
	writeJSON(w, http.StatusOK, st)
}

// ---------- apply ----------

// wholeNumber accepts only a bare JSON integer: not "30", 30.5 or 3e1.
type wholeNumber int64

func (n *wholeNumber) UnmarshalJSON(b []byte) error {
	v, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil {
		return errors.New("not a whole number")
	}
	*n = wholeNumber(v)
	return nil
}

type applyBody struct {
	Lines []struct {
		Series string      `json:"series"`
		Units  wholeNumber `json:"units"`
	} `json:"lines"`
	// client_code, pan and category in the body are ignored on purpose:
	// identity comes from the token and the client master only.
}

func (s *Server) apply(w http.ResponseWriter, r *http.Request) {
	ri := info(r)
	issueID := r.PathValue("id")
	ri.set("issue_id", issueID)
	if !issueIDRe.MatchString(issueID) {
		writeError(w, r, http.StatusNotFound, "not_found", "issue not found")
		return
	}
	cfg, err := s.Store.IssueConfig(r.Context(), issueID)
	if err != nil {
		s.storeError(w, r, err)
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if !idemKeyRe.MatchString(key) {
		unprocessable(w, r, "Idempotency-Key header is required (1-128 printable ASCII characters, no spaces)")
		return
	}
	var b applyBody
	if !decode(w, r, &b) {
		return
	}
	if len(b.Lines) == 0 || len(b.Lines) > len(cfg.Series) {
		unprocessable(w, r, "lines must name between 1 and all of the issue's series, each at most once")
		return
	}
	lines := make([]store.Line, len(b.Lines))
	seen := map[string]bool{}
	var total int64
	for i, l := range b.Lines {
		units := int64(l.Units)
		switch {
		case units <= 0 || units > maxLineUnits:
			unprocessable(w, r, "units must be a positive whole number")
			return
		case !cfg.HasSeries(l.Series):
			unprocessable(w, r, "unknown series")
			return
		case seen[l.Series]:
			unprocessable(w, r, "a series may appear only once in an application")
			return
		}
		seen[l.Series] = true
		lines[i] = store.Line{Series: l.Series, Units: units}
		total += units
	}
	if total < cfg.MinUnits {
		unprocessable(w, r, "total units are below the issue's min_units")
		return
	}
	amount := total * cfg.FaceValuePaise // bounded: 50 lines * 1e8 units * 1e9 paise < 2^63
	ri.set("total_units", total)

	appID := issueID + "-" + randHex(12)
	out, err := s.Store.Apply(r.Context(), issueID, clientCode(r), key, appID, lines, total, amount)
	if err != nil {
		s.storeError(w, r, err)
		return
	}
	switch out.Kind {
	case "accepted":
		ri.set("outcome", "accepted")
		ri.set("application_id", out.App.ApplicationID)
		ri.set("sequence_no", out.App.SequenceNo)
		ri.set("category", out.App.Category)
		writeJSON(w, http.StatusCreated, out.App)
	case "replay":
		ri.set("outcome", "idempotent_replay")
		ri.set("application_id", out.App.ApplicationID)
		ri.set("sequence_no", out.App.SequenceNo)
		ri.set("category", out.App.Category)
		w.Header().Set("Idempotent-Replay", "true")
		writeJSON(w, http.StatusOK, out.App)
	case "declined":
		ri.set("outcome", "declined")
		ri.set("reason", out.Reason)
		ri.set("category", out.Category)
		writeDecline(w, r, out.Reason, out.Series)
	case "no_client":
		writeError(w, r, http.StatusUnauthorized, "unauthorized", "token subject is not a known client")
	case "no_issue":
		writeError(w, r, http.StatusNotFound, "not_found", "issue not found")
	default:
		unprocessable(w, r, "unknown series")
	}
}

// ---------- withdraw ----------

func (s *Server) withdraw(w http.ResponseWriter, r *http.Request) {
	ri := info(r)
	appID := r.PathValue("id")
	if !appIDRe.MatchString(appID) {
		writeError(w, r, http.StatusNotFound, "not_found", "application not found")
		return
	}
	ri.set("application_id", appID)
	// An optional Idempotency-Key makes a caller's own retry of a withdrawal
	// return the same success instead of already_withdrawn.
	nonce := "r:" + randHex(8)
	if k := r.Header.Get("Idempotency-Key"); idemKeyRe.MatchString(k) {
		nonce = "k:" + k
	}
	app, reason, err := s.Store.Withdraw(r.Context(), appID, clientCode(r), nonce)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			ri.set("outcome", "withdraw_not_found")
			writeError(w, r, http.StatusNotFound, "not_found", "application not found")
			return
		}
		s.storeError(w, r, err)
		return
	}
	if reason != "" {
		ri.set("outcome", "withdraw_declined")
		ri.set("reason", reason)
		writeDecline(w, r, reason, nil)
		return
	}
	ri.set("outcome", "withdrawn")
	ri.set("issue_id", app.IssueID)
	ri.set("total_units", app.TotalUnits)
	writeJSON(w, http.StatusOK, app)
}
