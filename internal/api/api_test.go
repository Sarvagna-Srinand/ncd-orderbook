package api

// Integration tests: the real HTTP handler against a real Redis.
// Set REDIS_TEST_URL, or have `redis-server` on PATH (one is started on a
// spare port). Without either, these tests are skipped.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"ncd-orderbook/internal/auth"
	"ncd-orderbook/internal/resp"
	"ncd-orderbook/internal/store"
)

var (
	redisURL string
	logBuf   = &syncBuffer{}
	runID    = randHex(3)
	counter  atomic.Int64
)

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}
func (s *syncBuffer) String() string { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func TestMain(m *testing.M) {
	redisURL = os.Getenv("REDIS_TEST_URL")
	var cmd *exec.Cmd
	var dir string
	if redisURL == "" {
		if bin, err := exec.LookPath("redis-server"); err == nil {
			l, _ := net.Listen("tcp", "127.0.0.1:0")
			port := l.Addr().(*net.TCPAddr).Port
			l.Close()
			dir, _ = os.MkdirTemp("", "ncd-redis")
			cmd = exec.Command(bin, "--port", fmt.Sprint(port), "--save", "", "--appendonly", "no", "--dir", dir, "--bind", "127.0.0.1")
			if cmd.Start() == nil {
				redisURL = fmt.Sprintf("redis://127.0.0.1:%d", port)
				for i := 0; i < 50; i++ {
					if c, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port)); err == nil {
						c.Close()
						break
					}
					time.Sleep(50 * time.Millisecond)
				}
			}
		}
	}
	code := m.Run()
	if cmd != nil && cmd.Process != nil {
		cmd.Process.Kill()
		cmd.Wait()
	}
	if dir != "" {
		os.RemoveAll(dir)
	}
	os.Exit(code)
}

type env struct {
	t    *testing.T
	url  string
	pool *resp.Pool
	hc   *http.Client
}

const adminKey = "test-admin-key"

func newEnvURL(t *testing.T, rurl string) *env { return newEnvURLs(t, rurl, rurl) }

// newEnvURLs lets a test put the script pool and the aux pool on different addresses.
func newEnvURLs(t *testing.T, scriptURL, auxURL string) *env {
	t.Helper()
	mk := func(u string) *resp.Pool {
		opts, err := resp.ParseURL(u)
		if err != nil {
			t.Fatal(err)
		}
		opts.DialTimeout, opts.IOTimeout = time.Second, 2*time.Second
		return resp.NewPool(opts)
	}
	pool, aux := mk(scriptURL), mk(auxURL)
	srv := &Server{Store: store.New(pool, aux, []byte("test-pan-hash-key")), Pool: pool, AdminKey: adminKey, Instance: "test",
		Signer: auth.NewSigner("test-secret-0123456789", time.Hour),
		Log:    slog.New(slog.NewJSONHandler(logBuf, nil))}
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(func() { ts.Close(); pool.Close(); aux.Close() })
	tr := &http.Transport{MaxIdleConns: 2000, MaxIdleConnsPerHost: 2000}
	return &env{t: t, url: ts.URL, pool: pool, hc: &http.Client{Transport: tr, Timeout: 30 * time.Second}}
}

func newEnv(t *testing.T) *env {
	t.Helper()
	if redisURL == "" {
		if os.Getenv("CI") != "" || os.Getenv("REQUIRE_REDIS") != "" {
			t.Fatal("no Redis available, and CI or REQUIRE_REDIS is set: refusing to skip")
		}
		t.Skip("no Redis available: set REDIS_TEST_URL or install redis-server")
	}
	return newEnvURL(t, redisURL)
}

type result struct {
	status int
	body   map[string]any
	header http.Header
}

func (r result) reason() string { s, _ := r.body["reason"].(string); return s }
func (r result) num(k string) int64 {
	f, _ := r.body[k].(float64)
	return int64(f)
}

func (e *env) call(method, path string, headers map[string]string, body any) result {
	var rd io.Reader
	if s, ok := body.(string); ok {
		rd = strings.NewReader(s)
	} else if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, e.url+path, rd)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	res, err := e.hc.Do(req)
	if err != nil {
		e.t.Errorf("transport error: %v", err)
		return result{}
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	out := result{status: res.StatusCode, header: res.Header}
	json.Unmarshal(raw, &out.body)
	return out
}

var adminHdr = map[string]string{"X-Admin-Key": adminKey}

// pan makes a syntactically valid PAN unique to (run, n).
func pan(n int64) string {
	letters := func(v int64, k int) string {
		b := make([]byte, k)
		for i := k - 1; i >= 0; i-- {
			b[i] = byte('A' + v%26)
			v /= 26
		}
		return string(b)
	}
	return letters(n/10000, 5) + fmt.Sprintf("%04d", n%10000) + "T"
}

// client creates a client (optionally sharing a PAN) and returns its code and token.
func (e *env) client(category, sharedPAN string) (code, token string) {
	n := counter.Add(1)
	code = fmt.Sprintf("T%s-%d", runID, n)
	p := sharedPAN
	if p == "" {
		p = pan(time.Now().UnixNano()%100000000*1000 + n)
	}
	if r := e.call("POST", "/clients", adminHdr, map[string]string{"client_code": code, "pan": p, "category": category}); r.status != 201 {
		e.t.Fatalf("create client: %d %v", r.status, r.body)
	}
	r := e.call("POST", "/auth/token", adminHdr, map[string]string{"client_code": code})
	if r.status != 200 {
		e.t.Fatalf("token: %d", r.status)
	}
	return code, r.body["token"].(string)
}

func (e *env) issue(quotaIV, capS1, capS2, capS3 int64) string {
	r := e.call("POST", "/issues", adminHdr, map[string]any{
		"name": "TEST-NCD", "face_value_paise": 100000, "min_units": 10,
		"series": []map[string]any{
			{"code": "S1", "tenor_months": 24, "coupon_bps": 910, "frequency": "annual", "cap_units": capS1},
			{"code": "S2", "tenor_months": 36, "coupon_bps": 935, "frequency": "monthly", "cap_units": capS2},
			{"code": "S3", "tenor_months": 60, "coupon_bps": 975, "frequency": "annual", "cap_units": capS3}},
		"categories": []map[string]any{
			{"code": "I", "quota_units": 5000}, {"code": "II", "quota_units": 5000}, {"code": "III", "quota_units": 20000},
			{"code": "IV", "quota_units": quotaIV, "per_pan_limit_paise": 100000000}},
	})
	if r.status != 201 || r.body["status"] != "open" {
		e.t.Fatalf("create issue: %d %v", r.status, r.body)
	}
	return r.body["id"].(string)
}

type line struct {
	Series string `json:"series"`
	Units  int64  `json:"units"`
}

func (e *env) apply(issue, token, key string, lines ...line) result {
	return e.call("POST", "/issues/"+issue+"/applications",
		map[string]string{"Authorization": "Bearer " + token, "Idempotency-Key": key}, map[string]any{"lines": lines})
}

func (e *env) withdraw(appID, token string) result {
	return e.call("POST", "/applications/"+appID+"/withdraw", map[string]string{"Authorization": "Bearer " + token}, nil)
}

type catState struct{ quota, accepted, available int64 }

// state returns category and series states and checks the reconciliation invariant.
func (e *env) state(issue string) (cats, series map[string]catState, raw result) {
	raw = e.call("GET", "/issues/"+issue, nil, nil)
	cats, series = map[string]catState{}, map[string]catState{}
	var sumCat, sumSer int64
	for _, c := range raw.body["categories"].([]any) {
		m := c.(map[string]any)
		s := catState{int64(m["quota_units"].(float64)), int64(m["accepted_units"].(float64)), int64(m["available_units"].(float64))}
		if s.available+s.accepted != s.quota || s.available < 0 || s.accepted < 0 {
			e.t.Errorf("category %v breaks the invariant: %+v", m["code"], s)
		}
		cats[m["code"].(string)] = s
		sumCat += s.accepted
	}
	for _, c := range raw.body["series"].([]any) {
		m := c.(map[string]any)
		s := catState{int64(m["cap_units"].(float64)), int64(m["accepted_units"].(float64)), int64(m["available_units"].(float64))}
		if s.available+s.accepted != s.quota || s.available < 0 {
			e.t.Errorf("series %v breaks the invariant: %+v", m["code"], s)
		}
		series[m["code"].(string)] = s
		sumSer += s.accepted
	}
	if sumCat != sumSer {
		e.t.Errorf("sum of accepted lines by series (%d) != accepted units by category (%d)", sumSer, sumCat)
	}
	return
}

func parallel(n int, fn func(i int)) {
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; fn(i) }()
	}
	close(start)
	wg.Wait()
}

// Criteria 1, 2, 3, 9: a stampede on one small category quota.
func TestStampedeNeverOverAllots(t *testing.T) {
	e := newEnv(t)
	const quota, n = 1000, 600
	iss := e.issue(quota, 15000, 20000, 25000)
	tokens := make([]string, n)
	parallel(n, func(i int) { _, tokens[i] = e.client("IV", "") })

	stop := make(chan struct{})
	var polls atomic.Int64
	var pollWG sync.WaitGroup
	pollWG.Add(1)
	go func() {
		defer pollWG.Done()
		for {
			select {
			case <-stop:
				return
			default:
				e.state(iss)
				polls.Add(1)
			}
		}
	}()

	res := make([]result, n)
	units := make([]int64, n)
	parallel(n, func(i int) {
		units[i] = int64(10 + i%41)
		res[i] = e.apply(iss, tokens[i], "k", line{"S2", units[i]})
	})
	close(stop)
	pollWG.Wait()

	var accepted int64
	smallestDeclined := int64(1 << 62)
	seqs := map[int64]bool{}
	type ord struct {
		seq int64
		at  string
	}
	var order []ord
	for i, r := range res {
		switch {
		case r.status == 201:
			accepted += units[i]
			if seqs[r.num("sequence_no")] {
				t.Errorf("duplicate sequence number %d", r.num("sequence_no"))
			}
			seqs[r.num("sequence_no")] = true
			order = append(order, ord{r.num("sequence_no"), r.body["created_at"].(string)})
		case r.status == 409 && r.reason() == "category_exhausted":
			smallestDeclined = min(smallestDeclined, units[i])
		default:
			t.Errorf("unexpected response %d %v", r.status, r.body)
		}
	}
	cats, _, _ := e.state(iss)
	iv := cats["IV"]
	if accepted > quota || iv.accepted != accepted {
		t.Fatalf("over-allotment or mismatch: client saw %d accepted units, server says %d, quota %d", accepted, iv.accepted, quota)
	}
	if iv.available >= smallestDeclined {
		t.Errorf("lost capacity: %d units left but a request for %d was declined", iv.available, smallestDeclined)
	}
	sort.Slice(order, func(i, j int) bool { return order[i].seq < order[j].seq })
	for i := 1; i < len(order); i++ {
		if order[i].at < order[i-1].at {
			t.Errorf("sequence %d committed before sequence %d", order[i].seq, order[i-1].seq)
		}
	}
	if polls.Load() == 0 {
		t.Error("poller never ran")
	}
	t.Logf("accepted %d/%d units in %d applications, %d left, %d polls", accepted, quota, len(order), iv.available, polls.Load())
}

// Criterion 4.
func TestIdempotentRetriesMoveNothing(t *testing.T) {
	e := newEnv(t)
	iss := e.issue(20000, 15000, 20000, 25000)
	_, tok := e.client("IV", "")
	res := make([]result, 50)
	parallel(50, func(i int) { res[i] = e.apply(iss, tok, "same-key", line{"S1", 20}, line{"S2", 30}) })
	created, replays := 0, 0
	ids := map[string]bool{}
	for _, r := range res {
		switch {
		case r.status == 201:
			created++
		case r.status == 200 && r.header.Get("Idempotent-Replay") == "true":
			replays++
		default:
			t.Errorf("unexpected %d %v", r.status, r.body)
		}
		ids[fmt.Sprint(r.body["application_id"])] = true
	}
	if created != 1 || replays != 49 || len(ids) != 1 {
		t.Fatalf("want 1 created + 49 replays of one application, got %d created, %d replays, %d ids", created, replays, len(ids))
	}
	if cats, _, _ := e.state(iss); cats["IV"].accepted != 50 {
		t.Errorf("accepted units = %d, want 50", cats["IV"].accepted)
	}
	// Same lines in another order are the same request.
	if r := e.apply(iss, tok, "same-key", line{"S2", 30}, line{"S1", 20}); r.status != 200 {
		t.Errorf("reordered lines: got %d, want replay 200", r.status)
	}
	if r := e.apply(iss, tok, "same-key", line{"S1", 21}, line{"S2", 30}); r.status != 409 || r.reason() != "idempotency_conflict" {
		t.Errorf("different body: got %d %s", r.status, r.reason())
	}
	// The key is scoped to the client code: another client may reuse it.
	_, tok2 := e.client("IV", "")
	if r := e.apply(iss, tok2, "same-key", line{"S1", 10}); r.status != 201 {
		t.Errorf("other client, same key: got %d", r.status)
	}
}

// Criterion 5.
func TestPanLimitAcrossClientCodes(t *testing.T) {
	e := newEnv(t)
	iss := e.issue(20000, 15000, 20000, 25000)
	shared := pan(time.Now().UnixNano() % 100000000000)
	_, tokA := e.client("IV", shared)
	_, tokB := e.client("IV", strings.ToLower(shared)) // case must not split the limit
	res := make([]result, 40)
	parallel(40, func(i int) {
		tok := tokA
		if i%2 == 1 {
			tok = tokB
		}
		res[i] = e.apply(iss, tok, fmt.Sprint("k", i), line{"S3", 100}) // Rs 1 lakh each
	})
	ok := 0
	for _, r := range res {
		switch {
		case r.status == 201:
			ok++
		case r.status == 409 && r.reason() == "pan_limit_exceeded":
		default:
			t.Errorf("unexpected %d %v", r.status, r.body)
		}
	}
	if ok != 10 {
		t.Fatalf("accepted %d applications of Rs 1 lakh for one PAN, want exactly 10 (Rs 10 lakh)", ok)
	}
	// A single application above the limit is declined on its own.
	_, tokC := e.client("IV", "")
	if r := e.apply(iss, tokC, "big", line{"S3", 1001}); r.status != 409 || r.reason() != "pan_limit_exceeded" {
		t.Errorf("Rs 10.01 lakh application: got %d %s", r.status, r.reason())
	}
	// Categories without a limit are not capped per PAN.
	_, tokH := e.client("III", "")
	if r := e.apply(iss, tokH, "hni", line{"S3", 5000}); r.status != 201 {
		t.Errorf("category III application: got %d %v", r.status, r.body)
	}
}

// Criterion 6.
func TestIdentityComesFromToken(t *testing.T) {
	e := newEnv(t)
	iss := e.issue(20000, 15000, 20000, 25000)
	codeA, tokA := e.client("IV", "")
	codeB, tokB := e.client("III", "")
	r := e.call("POST", "/issues/"+iss+"/applications",
		map[string]string{"Authorization": "Bearer " + tokA, "Idempotency-Key": "spoof"},
		map[string]any{"client_code": codeB, "pan": "ZZZZZ9999Z", "category": "III", "lines": []line{{"S1", 10}}})
	if r.status != 201 || r.body["client_code"] != codeA || r.body["category"] != "IV" {
		t.Fatalf("spoofed body changed identity: %d %v", r.status, r.body)
	}
	appID := r.body["application_id"].(string)
	before, _, _ := e.state(iss)
	if w := e.withdraw(appID, tokB); w.status != 404 {
		t.Errorf("foreign withdraw: got %d, want 404", w.status)
	}
	if w := e.withdraw(iss+"-000000000000000000000000", tokA); w.status != 404 {
		t.Errorf("unknown application: got %d, want 404", w.status)
	}
	if after, _, _ := e.state(iss); after["IV"] != before["IV"] {
		t.Errorf("foreign withdraw changed state: %+v -> %+v", before["IV"], after["IV"])
	}
	for name, hdr := range map[string]map[string]string{
		"no token":      {"Idempotency-Key": "x"},
		"garbage token": {"Idempotency-Key": "x", "Authorization": "Bearer abc.def.ghi"},
		"admin key":     {"Idempotency-Key": "x", "Authorization": "Bearer " + adminKey},
	} {
		if r := e.call("POST", "/issues/"+iss+"/applications", hdr, `{"lines":[{"series":"S1","units":10}]}`); r.status != 401 {
			t.Errorf("%s: got %d, want 401", name, r.status)
		}
	}
	if r := e.call("POST", "/clients", nil, `{}`); r.status != 401 {
		t.Errorf("admin endpoint without key: got %d", r.status)
	}
}

// Criterion 7.
func TestWithdrawIsExactlyOnce(t *testing.T) {
	e := newEnv(t)
	iss := e.issue(1000, 15000, 20000, 25000)
	_, tok := e.client("IV", "")
	a := e.apply(iss, tok, "w", line{"S1", 400}, line{"S2", 600}) // the whole quota and the whole PAN limit
	if a.status != 201 {
		t.Fatalf("apply: %d %v", a.status, a.body)
	}
	appID := a.body["application_id"].(string)
	res := make([]result, 10)
	parallel(10, func(i int) { res[i] = e.withdraw(appID, tok) })
	ok := 0
	for _, r := range res {
		switch {
		case r.status == 200 && r.body["status"] == "withdrawn":
			ok++
		case r.status == 409 && r.reason() == "already_withdrawn":
		default:
			t.Errorf("unexpected %d %v", r.status, r.body)
		}
	}
	cats, series, _ := e.state(iss)
	if ok != 1 || cats["IV"].available != 1000 || series["S1"].accepted != 0 || series["S2"].accepted != 0 {
		t.Fatalf("want one success and all units back; got %d successes, IV %+v", ok, cats["IV"])
	}
	// Units and the PAN limit are both released: the same investor can take it all again.
	if r := e.apply(iss, tok, "w2", line{"S1", 1000}); r.status != 201 {
		t.Errorf("re-apply after withdraw: %d %v", r.status, r.body)
	}
	// A retry of the original key still returns the original application, not a new one.
	if r := e.apply(iss, tok, "w", line{"S1", 400}, line{"S2", 600}); r.status != 200 || r.body["application_id"] != appID {
		t.Errorf("replay after withdraw: %d %v", r.status, r.body)
	}
}

// Criterion 8.
func TestCloseIsAHardLine(t *testing.T) {
	e := newEnv(t)
	const n = 400
	iss := e.issue(20000, 15000, 20000, 25000)
	tokens := make([]string, n)
	parallel(n, func(i int) { _, tokens[i] = e.client("IV", "") })
	res := make([]result, n)
	var closeRes result
	var wg sync.WaitGroup
	var answered atomic.Int64
	parallel(n, func(i int) {
		time.Sleep(time.Duration(i%40) * time.Millisecond) // spread the burst over ~40ms
		res[i] = e.apply(iss, tokens[i], "c", line{"S2", 10})
		if answered.Add(1) == n/4 { // close while three quarters are still to come
			wg.Add(1)
			go func() {
				defer wg.Done()
				closeRes = e.call("POST", "/issues/"+iss+"/close", adminHdr, nil)
			}()
		}
	})
	wg.Wait()
	if closeRes.status != 200 || closeRes.body["status"] != "closed" {
		t.Fatalf("close: %d %v", closeRes.status, closeRes.body)
	}
	lastSeq, closedAt := closeRes.num("last_sequence_no"), closeRes.body["closed_at"].(string)
	accepted, closed := 0, 0
	var anyApp, anyTok string
	for i, r := range res {
		switch {
		case r.status == 201:
			accepted++
			anyApp, anyTok = r.body["application_id"].(string), tokens[i]
			if r.num("sequence_no") > lastSeq || r.body["created_at"].(string) > closedAt {
				t.Errorf("application committed after close: seq %d at %v (close seq %d at %s)", r.num("sequence_no"), r.body["created_at"], lastSeq, closedAt)
			}
		case r.status == 409 && r.reason() == "issue_closed":
			closed++
		default:
			t.Errorf("unexpected %d %v", r.status, r.body)
		}
	}
	if accepted == 0 || closed == 0 {
		t.Errorf("close did not land mid-burst, so this test proved nothing (accepted %d, closed %d)", accepted, closed)
	}
	cats, _, st := e.state(iss)
	if st.num("last_sequence_no") != lastSeq || cats["IV"].accepted != int64(accepted)*10 {
		t.Errorf("state moved after close: seq %d->%d, accepted units %d for %d applications", lastSeq, st.num("last_sequence_no"), cats["IV"].accepted, accepted)
	}
	if anyApp != "" {
		if w := e.withdraw(anyApp, anyTok); w.status != 409 || w.reason() != "issue_closed" {
			t.Errorf("withdraw after close: %d %s", w.status, w.reason())
		}
	}
	if again := e.call("POST", "/issues/"+iss+"/close", adminHdr, nil); again.status != 200 || again.body["closed_at"] != closedAt {
		t.Errorf("second close changed closed_at: %v", again.body)
	}
	if a := e.call("GET", "/issues/"+iss+"/audit", adminHdr, nil); a.body["reconciled"] != true || a.body["sequence_unique_and_increasing"] != true {
		t.Errorf("audit after close: %v", a.body)
	}
}

// Criterion 10.
func TestMultiSeriesOppositeOrders(t *testing.T) {
	e := newEnv(t)
	const n = 400
	iss := e.issue(20000, 500, 20000, 25000) // S1 sells out long before the category does
	tokens := make([]string, n)
	parallel(n, func(i int) { _, tokens[i] = e.client("IV", "") })
	res := make([]result, n)
	parallel(n, func(i int) {
		if i%2 == 0 {
			res[i] = e.apply(iss, tokens[i], "m", line{"S1", 5}, line{"S2", 5}, line{"S3", 5})
		} else {
			res[i] = e.apply(iss, tokens[i], "m", line{"S3", 5}, line{"S2", 5}, line{"S1", 5})
		}
	})
	accepted := int64(0)
	for _, r := range res {
		switch {
		case r.status == 201:
			accepted++
			if len(r.body["lines"].([]any)) != 3 || r.num("total_units") != 15 {
				t.Errorf("half-applied application: %v", r.body)
			}
		case r.status == 409 && r.reason() == "series_exhausted":
			if s, _ := r.body["series"].([]any); len(s) != 1 || s[0] != "S1" {
				t.Errorf("series_exhausted should name S1: %v", r.body)
			}
		default:
			t.Errorf("unexpected %d %v", r.status, r.body)
		}
	}
	cats, series, _ := e.state(iss)
	if accepted != 100 || series["S1"].accepted != 500 || series["S2"].accepted != 500 || series["S3"].accepted != 500 || cats["IV"].accepted != 1500 {
		t.Fatalf("want exactly 100 accepted (S1 cap 500 / 5): got %d, series %+v, IV %+v", accepted, series, cats["IV"])
	}
}

func TestValidationAndStatusCodes(t *testing.T) {
	e := newEnv(t)
	iss := e.issue(20000, 15000, 20000, 25000)
	_, tok := e.client("IV", "")
	path := "/issues/" + iss + "/applications"
	auth := map[string]string{"Authorization": "Bearer " + tok, "Idempotency-Key": "v"}
	for body, want := range map[string]int{
		`{"lines":[{"series":"S1","units":9}]}`:                             422, // below min_units
		`{"lines":[{"series":"S9","units":50}]}`:                            422, // unknown series
		`{"lines":[{"series":"S1","units":-5},{"series":"S2","units":50}]}`: 422,
		`{"lines":[{"series":"S1","units":0},{"series":"S2","units":50}]}`:  422,
		`{"lines":[{"series":"S1","units":10.5}]}`:                          422,
		`{"lines":[{"series":"S1","units":1e2}]}`:                           422,
		`{"lines":[{"series":"S1","units":99999999999999999999}]}`:          422,
		`{"lines":[{"series":"S1","units":10},{"series":"S1","units":10}]}`: 422, // same series twice
		`{"lines":[]}`:        422,
		`{}`:                  422,
		`{"lines":"S1"}`:      422,
		`{"lines":[{"series"`: 400,
	} {
		if r := e.call("POST", path, auth, body); r.status != want {
			t.Errorf("%s: got %d, want %d", body, r.status, want)
		}
	}
	if r := e.call("POST", path, map[string]string{"Authorization": "Bearer " + tok}, `{"lines":[{"series":"S1","units":10}]}`); r.status != 422 {
		t.Errorf("missing Idempotency-Key: got %d", r.status)
	}
	if r := e.call("POST", "/issues/i0000000000/applications", auth, `{"lines":[{"series":"S1","units":10}]}`); r.status != 404 {
		t.Errorf("unknown issue: got %d", r.status)
	}
	if r := e.call("GET", "/issues/nope", nil, nil); r.status != 404 {
		t.Errorf("bad issue id: got %d", r.status)
	}
	if cats, _, _ := e.state(iss); cats["IV"].accepted != 0 {
		t.Errorf("rejected requests moved units: %+v", cats["IV"])
	}
	// A client whose category the issue does not define gets a clean decline.
	r := e.call("POST", "/issues", adminHdr, `{"name":"only-I","face_value_paise":100000,"min_units":10,
		"series":[{"code":"S1","tenor_months":24,"coupon_bps":910,"frequency":"annual","cap_units":100}],
		"categories":[{"code":"I","quota_units":100}]}`)
	if d := e.apply(r.body["id"].(string), tok, "x", line{"S1", 10}); d.status != 409 || d.reason() != "category_exhausted" {
		t.Errorf("undefined category: got %d %s", d.status, d.reason())
	}
	// Client master is immutable.
	e.call("POST", "/clients", adminHdr, `{"client_code":"IMM-`+runID+`","pan":"ABCDE1234F","category":"IV"}`)
	if r := e.call("POST", "/clients", adminHdr, `{"client_code":"IMM-`+runID+`","pan":"ABCDE1234F","category":"IV"}`); r.status != 200 {
		t.Errorf("identical re-create: got %d, want 200", r.status)
	}
	if r := e.call("POST", "/clients", adminHdr, `{"client_code":"IMM-`+runID+`","pan":"ABCDE1234F","category":"III"}`); r.status != 409 {
		t.Errorf("conflicting re-create: got %d, want 409", r.status)
	}
	if r := e.call("POST", "/clients", adminHdr, `{"client_code":"X","pan":"not-a-pan","category":"IV"}`); r.status != 422 {
		t.Errorf("bad pan: got %d", r.status)
	}
}

func TestMetricsReconcileWithIssueState(t *testing.T) {
	e := newEnv(t)
	iss := e.issue(100, 15000, 20000, 25000)
	_, tok := e.client("IV", "")
	a := e.apply(iss, tok, "m1", line{"S1", 60})
	e.apply(iss, tok, "m1", line{"S1", 60}) // replay
	e.apply(iss, tok, "m1", line{"S1", 61}) // conflict
	e.apply(iss, tok, "m2", line{"S1", 50}) // category_exhausted
	e.apply(iss, tok, "m3", line{"S2", 40}) // accepted
	e.withdraw(a.body["application_id"].(string), tok)
	res, err := e.hc.Get(e.url + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(res.Body)
	res.Body.Close()
	text := string(raw)
	for _, want := range []string{
		`ncd_applications_accepted_total{issue="` + iss + `",category="IV"} 2`,
		`ncd_applications_declined_total{issue="` + iss + `",reason="idempotent_replay"} 1`,
		`ncd_applications_declined_total{issue="` + iss + `",reason="idempotency_conflict"} 1`,
		`ncd_applications_declined_total{issue="` + iss + `",reason="category_exhausted"} 1`,
		`ncd_withdrawals_total{issue="` + iss + `"} 1`,
		`ncd_units_available{issue="` + iss + `",category="IV"} 60`,
		`ncd_series_units_available{issue="` + iss + `",series="S2"} 19960`,
		`ncd_series_units_available{issue="` + iss + `",series="S1"} 15000`,
		`ncd_datastore_up 1`,
		`ncd_http_request_duration_seconds_bucket{route="POST /issues/{id}/applications",status="201"`,
	} {
		if !strings.HasSuffix(want, `"201"`) {
			want += "\n" // whole line, so "} 2" cannot match "} 20"
		}
		if !strings.Contains(text, want) {
			t.Errorf("metrics missing %q", want)
		}
	}
	if cats, _, _ := e.state(iss); cats["IV"].available != 60 {
		t.Errorf("issue state disagrees with metrics: %+v", cats["IV"])
	}
}

func TestRequestIDAndLogsNeverLeak(t *testing.T) {
	e := newEnv(t)
	iss := e.issue(20000, 15000, 20000, 25000)
	secretPAN := "QWERT9876Y"
	_, tok := e.client("IV", secretPAN)
	r := e.call("POST", "/issues/"+iss+"/applications",
		map[string]string{"Authorization": "Bearer " + tok, "Idempotency-Key": "log", "X-Request-Id": "my-req-1"},
		`{"pan":"`+secretPAN+`","lines":[{"series":"S1","units":10}]}`)
	if r.header.Get("X-Request-Id") != "my-req-1" || r.body["pan_masked"] != "QWEXXXX76Y" {
		t.Errorf("request id or mask wrong: %v %v", r.header.Get("X-Request-Id"), r.body["pan_masked"])
	}
	if e.call("GET", "/nope", nil, nil).header.Get("X-Request-Id") == "" {
		t.Error("404 has no X-Request-Id")
	}
	logs := logBuf.String()
	if strings.Contains(logs, secretPAN) || strings.Contains(logs, tok) || strings.Contains(logs, adminKey) {
		t.Fatal("logs contain a PAN, a bearer token or the admin key")
	}
	if !strings.Contains(logs, `"request_id":"my-req-1"`) || !strings.Contains(logs, `"outcome":"accepted"`) {
		t.Error("application outcome was not logged with its request id")
	}
}

// A Redis restart empties the script cache; the next request must still work.
func TestSurvivesScriptCacheFlush(t *testing.T) {
	e := newEnv(t)
	iss := e.issue(20000, 15000, 20000, 25000)
	_, tok := e.client("IV", "")
	if _, err := e.pool.Do(context.Background(), "SCRIPT", "FLUSH"); err != nil {
		t.Fatal(err)
	}
	if r := e.apply(iss, tok, "flush", line{"S1", 10}); r.status != 201 {
		t.Fatalf("apply after SCRIPT FLUSH: %d %v", r.status, r.body)
	}
}

// After Redis restarts, every pooled connection is dead. The first request
// must recover on a fresh connection instead of failing once per dead one.
func TestRecoversWhenPooledConnectionsDie(t *testing.T) {
	e := newEnv(t)
	iss := e.issue(20000, 15000, 20000, 25000)
	toks := make([]string, 30)
	parallel(30, func(i int) { _, toks[i] = e.client("IV", "") })
	parallel(30, func(i int) { e.apply(iss, toks[i], "warm", line{"S1", 10}) }) // fill the pools
	if _, err := e.pool.Do(context.Background(), "CLIENT", "KILL", "TYPE", "normal", "SKIPME", "yes"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 30; i++ {
		if r := e.apply(iss, toks[i], "after-kill", line{"S1", 10}); r.status != 201 {
			t.Fatalf("request %d after connections were killed: %d %v", i, r.status, r.body)
		}
	}
	if r := e.call("GET", "/readyz", nil, nil); r.status != 200 {
		t.Errorf("readyz after connections were killed: %d", r.status)
	}
}

// lossyProxy forwards to Redis but, when armed, swallows one reply and cuts the
// connection: the command ran, the service never heard back.
func lossyProxy(t *testing.T, target string) (addr string, arm func()) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	var drop atomic.Int32
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			up, err := net.Dial("tcp", target)
			if err != nil {
				c.Close()
				continue
			}
			go func() { io.Copy(up, c); up.Close() }()
			go func() {
				defer c.Close()
				defer up.Close()
				buf := make([]byte, 64<<10)
				for {
					n, err := up.Read(buf)
					if err != nil {
						return
					}
					if drop.CompareAndSwap(1, 0) {
						return // reply lost
					}
					if _, err := c.Write(buf[:n]); err != nil {
						return
					}
				}
			}()
		}
	}()
	return l.Addr().String(), func() { drop.Store(1) }
}

// Every script must be safe to send twice: if Redis ran it but the reply was
// lost, the automatic retry must give the same answer and count nothing twice.
func TestLostRepliesNeverDoubleApply(t *testing.T) {
	if redisURL == "" {
		newEnv(t) // skips or fails, as configured
	}
	proxy, arm := lossyProxy(t, strings.TrimPrefix(redisURL, "redis://"))
	e := newEnvURLs(t, "redis://"+proxy, redisURL)
	iss := e.issue(20000, 15000, 20000, 25000)
	_, tok := e.client("IV", "")
	metric := func(name string) string {
		res, err := e.hc.Get(e.url + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		raw, _ := io.ReadAll(res.Body)
		for _, ln := range strings.Split(string(raw), "\n") {
			if strings.HasPrefix(ln, name) && strings.Contains(ln, iss) {
				return ln[strings.LastIndexByte(ln, ' ')+1:]
			}
		}
		return "missing"
	}

	arm()
	a := e.apply(iss, tok, "lost", line{"S1", 600})
	if a.status != 201 || a.num("sequence_no") != 1 {
		t.Fatalf("apply with a lost reply: %d %v", a.status, a.body)
	}
	if cats, _, st := e.state(iss); cats["IV"].accepted != 600 || st.num("last_sequence_no") != 1 {
		t.Fatalf("apply with a lost reply was applied twice or not at all: %+v", cats["IV"])
	}
	arm()
	if r := e.apply(iss, tok, "lost", line{"S1", 600}); r.status != 200 || r.body["application_id"] != a.body["application_id"] {
		t.Errorf("replay with a lost reply: %d %v", r.status, r.body)
	}
	arm()
	if r := e.apply(iss, tok, "over", line{"S1", 500}); r.status != 409 || r.reason() != "pan_limit_exceeded" {
		t.Errorf("decline with a lost reply: %d %v", r.status, r.body)
	}
	arm()
	if w := e.withdraw(a.body["application_id"].(string), tok); w.status != 200 || w.body["status"] != "withdrawn" {
		t.Errorf("withdraw with a lost reply: %d %v", w.status, w.body)
	}
	if cats, _, _ := e.state(iss); cats["IV"].accepted != 0 {
		t.Errorf("withdraw with a lost reply left %d units accepted", cats["IV"].accepted)
	}
	for name, want := range map[string]string{
		`ncd_applications_accepted_total{issue="` + iss + `",category="IV"`:               "1",
		`ncd_applications_declined_total{issue="` + iss + `",reason="idempotent_replay"`:  "1",
		`ncd_applications_declined_total{issue="` + iss + `",reason="pan_limit_exceeded"`: "1",
		`ncd_withdrawals_total`: "1",
	} {
		if got := metric(name); got != want {
			t.Errorf("%s = %s after lost replies, want %s", name, got, want)
		}
	}
	// A caller's own retry of a withdrawal with an Idempotency-Key gets the same success.
	b := e.apply(iss, tok, "wd-key", line{"S1", 10})
	hdr := map[string]string{"Authorization": "Bearer " + tok, "Idempotency-Key": "wd-1"}
	for i := 0; i < 2; i++ {
		if w := e.call("POST", "/applications/"+b.body["application_id"].(string)+"/withdraw", hdr, nil); w.status != 200 {
			t.Errorf("keyed withdraw attempt %d: %d %v", i+1, w.status, w.body)
		}
	}
	if got := metric(`ncd_withdrawals_total`); got != "2" {
		t.Errorf("withdrawals = %s, want 2", got)
	}
}

// With the datastore gone the service fails closed: not ready, nothing accepted.
func TestFailsClosedWithoutDatastore(t *testing.T) {
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	dead := l.Addr().String()
	l.Close()
	e := newEnvURL(t, "redis://"+dead)
	if r := e.call("GET", "/healthz", nil, nil); r.status != 200 {
		t.Errorf("healthz: %d", r.status)
	}
	if r := e.call("GET", "/readyz", nil, nil); r.status != 503 {
		t.Errorf("readyz: got %d, want 503", r.status)
	}
	if r := e.call("POST", "/clients", adminHdr, `{"client_code":"A1","pan":"ABCDE1234F","category":"IV"}`); r.status != 503 {
		t.Errorf("write without datastore: got %d, want 503", r.status)
	}
	res, _ := e.hc.Get(e.url + "/metrics")
	raw, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != 200 || !strings.Contains(string(raw), "ncd_datastore_up 0") {
		t.Errorf("metrics without datastore: %d", res.StatusCode)
	}
}
