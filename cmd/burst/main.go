// burst reproduces opening-minute demand against a running service and checks
// the result. It only uses the public HTTP API.
//
//	ADMIN_KEY=... go run ./cmd/burst https://your-service.example.com
//
// Stages: (1) seed clients and tokens, (2) targeted probes on a fresh issue,
// (3) a Category IV stampede that sells the category out, with same-key
// retries, opposite-order multi-series lines and withdrawals, (4) a second
// stampede on a second issue that is closed mid-burst. It prints the outcome
// distribution, latency, reconciliation, and exits 1 if any check fails.
package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	nClients    = flag.Int("clients", 20000, "Category IV investors in each stampede")
	concurrency = flag.Int("c", 5000, "maximum requests in flight at once")
	quotaIV     = flag.Int64("quota", 0, "Category IV quota (units) of the sell-out issue; 0 = one unit per investor, minimum 2000")
	seedConc    = flag.Int("seed-c", 200, "concurrency while seeding clients and tokens")
	closeAt     = flag.Float64("close-at", 0.3, "close the second issue once this fraction of its applications is answered")
	adminKey    = os.Getenv("ADMIN_KEY")
	base        string
	hc          *http.Client
	failed      atomic.Bool
)

type resp struct {
	reqID  string
	status int
	body   map[string]any
	replay bool
	dur    time.Duration
	err    error
}

func (r resp) str(k string) string { s, _ := r.body[k].(string); return s }
func (r resp) num(k string) int64  { f, _ := r.body[k].(float64); return int64(f) }

func call(method, path string, hdr map[string]string, body any) resp {
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, base+path, rd)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	start := time.Now()
	res, err := hc.Do(req)
	if err != nil {
		return resp{err: err, dur: time.Since(start)}
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	out := resp{status: res.StatusCode, dur: time.Since(start), replay: res.Header.Get("Idempotent-Replay") == "true",
		reqID: res.Header.Get("X-Request-Id")}
	json.Unmarshal(raw, &out.body)
	return out
}

func admin() map[string]string { return map[string]string{"X-Admin-Key": adminKey} }

type line struct {
	Series string `json:"series"`
	Units  int64  `json:"units"`
}

type investor struct{ code, token string }

func apply(issue string, inv investor, key string, lines []line) resp {
	return call("POST", "/issues/"+issue+"/applications",
		map[string]string{"Authorization": "Bearer " + inv.token, "Idempotency-Key": key},
		map[string]any{"lines": lines})
}

func withdraw(appID string, inv investor) resp {
	return call("POST", "/applications/"+appID+"/withdraw", map[string]string{"Authorization": "Bearer " + inv.token}, nil)
}

// fanOut runs fn(0..n-1) with at most limit in flight.
func fanOut(n, limit int, fn func(i int)) {
	sem := make(chan struct{}, limit)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			fn(i)
			<-sem
		}()
	}
	wg.Wait()
}

func check(ok bool, format string, args ...any) {
	mark := "PASS"
	if !ok {
		mark = "FAIL"
		failed.Store(true)
	}
	fmt.Printf("  [%s] %s\n", mark, fmt.Sprintf(format, args...))
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "burst: "+format+"\n", args...)
	os.Exit(2)
}

// ---------- tally of everything this tool observed for one issue ----------

type tally struct {
	mu          sync.Mutex
	created     int64            // HTTP 201
	replays     int64            // HTTP 200 + Idempotent-Replay
	declined    map[string]int64 // HTTP 409 by reason
	other       map[int]int64    // any other status
	transport   int64
	firstErr    string
	withdrawals int64
	units       int64 // units in accepted applications, net of withdrawals
	series      map[string]int64
	seqs        map[int64]string // sequence_no -> created_at
	dupSeq      bool
	lat         []time.Duration
}

func newTally() *tally {
	return &tally{declined: map[string]int64{}, other: map[int]int64{}, series: map[string]int64{},
		seqs: map[int64]string{}}
}

func total(lines []line) (n int64) {
	for _, l := range lines {
		n += l.Units
	}
	return
}

func (t *tally) add(r resp, lines []line) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lat = append(t.lat, r.dur)
	switch {
	case r.err != nil:
		t.transport++
		if t.firstErr == "" {
			t.firstErr = r.err.Error()
		}
	case r.status == 201:
		t.created++
		t.units += total(lines)
		for _, l := range lines {
			t.series[l.Series] += l.Units
		}
		seq := r.num("sequence_no")
		if _, dup := t.seqs[seq]; dup {
			t.dupSeq = true
		}
		t.seqs[seq] = r.str("created_at")
	case r.status == 200 && r.replay:
		t.replays++
	case r.status == 409:
		t.declined[r.str("reason")]++
	default:
		t.other[r.status]++
	}
}

func (t *tally) addWithdraw(r resp, lines []line) {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch {
	case r.err != nil:
		t.transport++
		if t.firstErr == "" {
			t.firstErr = r.err.Error()
		}
	case r.status == 200:
		t.withdrawals++
		t.units -= total(lines)
		for _, l := range lines {
			t.series[l.Series] -= l.Units
		}
	case r.status != 409:
		t.other[r.status]++
	}
}

func (t *tally) serverErrors() (n int64) {
	for s, c := range t.other {
		if s >= 500 {
			n += c
		}
	}
	return
}

func pct(d []time.Duration, p float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	return d[min(len(d)-1, int(float64(len(d))*p))]
}

func (t *tally) print(title string, wall time.Duration) {
	fmt.Printf("\n%s\n", title)
	n := int64(len(t.lat))
	fmt.Printf("  requests %d in %.2fs (%.0f/s)   p50 %s   p99 %s   max %s\n", n, wall.Seconds(),
		float64(n)/wall.Seconds(), pct(t.lat, 0.50).Round(100*time.Microsecond),
		pct(t.lat, 0.99).Round(100*time.Microsecond), pct(t.lat, 1).Round(100*time.Microsecond))
	fmt.Printf("  accepted (201)            %7d\n", t.created)
	fmt.Printf("  idempotent replay (200)   %7d\n", t.replays)
	reasons := make([]string, 0, len(t.declined))
	for r := range t.declined {
		reasons = append(reasons, r)
	}
	sort.Strings(reasons)
	for _, r := range reasons {
		fmt.Printf("  declined %-16s %7d\n", r, t.declined[r])
	}
	for s, c := range t.other {
		fmt.Printf("  HTTP %d                  %7d\n", s, c)
	}
	fmt.Printf("  5xx                       %7d\n", t.serverErrors())
	fmt.Printf("  transport errors          %7d\n", t.transport)
	if t.firstErr != "" {
		fmt.Printf("    first: %s\n", t.firstErr)
		if strings.Contains(t.firstErr, "too many open files") {
			fmt.Println("    hint: this machine's open-file limit is below -c; lower -c or raise `ulimit -n`")
		}
	}
	fmt.Printf("  withdrawals (200)         %7d\n", t.withdrawals)
}

// ---------- issue state, polling, metrics ----------

type unitState struct{ limit, accepted, available int64 }

type issueState struct {
	status     string
	lastSeq    int64
	closedAt   string
	cats, sers map[string]unitState
	consistent bool
}

func getIssue(id string) (issueState, bool) {
	r := call("GET", "/issues/"+id, nil, nil)
	if r.err != nil || r.status != 200 {
		return issueState{}, false
	}
	st := issueState{status: r.str("status"), lastSeq: r.num("last_sequence_no"), closedAt: r.str("closed_at"),
		cats: map[string]unitState{}, sers: map[string]unitState{}, consistent: true}
	var sumC, sumS int64
	read := func(list any, limitKey string, into map[string]unitState, sum *int64) {
		arr, _ := list.([]any)
		for _, x := range arr {
			m, _ := x.(map[string]any)
			f := func(k string) int64 { v, _ := m[k].(float64); return int64(v) }
			u := unitState{f(limitKey), f("accepted_units"), f("available_units")}
			if u.available+u.accepted != u.limit || u.available < 0 || u.accepted < 0 {
				st.consistent = false
			}
			code, _ := m["code"].(string)
			into[code] = u
			*sum += u.accepted
		}
	}
	read(r.body["categories"], "quota_units", st.cats, &sumC)
	read(r.body["series"], "cap_units", st.sers, &sumS)
	if sumC != sumS {
		st.consistent = false
	}
	return st, true
}

// poll checks the reconciliation invariant continuously while a burst runs.
// A poll that fails or cannot be read counts as a violation too.
func poll(issue string, stop <-chan struct{}, polls, violations *atomic.Int64) {
	for w := 0; w < 4; w++ {
		go func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				st, ok := getIssue(issue)
				polls.Add(1)
				if !ok || !st.consistent {
					violations.Add(1)
				}
				time.Sleep(5 * time.Millisecond)
			}
		}()
	}
}

var metricRe = regexp.MustCompile(`^(ncd_[a-z_]+)\{([^}]*)\} (-?\d+)$`)

// scrape returns the ncd_* samples of one issue, keyed like `name{k="v"}` minus the issue label.
func scrape(issue string) map[string]int64 {
	out := map[string]int64{}
	res, err := hc.Get(base + "/metrics")
	if err != nil {
		return out
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	needle := `issue="` + issue + `"`
	for _, ln := range strings.Split(string(raw), "\n") {
		m := metricRe.FindStringSubmatch(ln)
		if m == nil || !strings.Contains(m[2], needle) {
			continue
		}
		labels := strings.Trim(strings.Replace(m[2], needle, "", 1), ",")
		v, _ := strconv.ParseInt(m[3], 10, 64)
		out[m[1]+"{"+labels+"}"] = v
	}
	return out
}

func createIssue(name string, quota, capS1, capS2, capS3 int64) string {
	r := call("POST", "/issues", admin(), map[string]any{
		"name": name, "face_value_paise": 100000, "min_units": 10,
		"series": []map[string]any{
			{"code": "S1", "tenor_months": 24, "coupon_bps": 910, "frequency": "annual", "cap_units": capS1},
			{"code": "S2", "tenor_months": 36, "coupon_bps": 935, "frequency": "monthly", "cap_units": capS2},
			{"code": "S3", "tenor_months": 60, "coupon_bps": 975, "frequency": "annual", "cap_units": capS3}},
		"categories": []map[string]any{
			{"code": "I", "quota_units": 5000}, {"code": "II", "quota_units": 5000}, {"code": "III", "quota_units": 20000},
			{"code": "IV", "quota_units": quota, "per_pan_limit_paise": 100000000}},
	})
	if r.status != 201 {
		fatal("could not create issue: HTTP %d %v %v", r.status, r.body, r.err)
	}
	return r.str("id")
}

// reconcile compares what this tool saw with GET /issues/{id}, /audit and /metrics.
func reconcile(issue string, t *tally, polls, violations int64) issueState {
	st, ok := getIssue(issue)
	if !ok {
		check(false, "GET /issues/%s failed", issue)
		return st
	}
	fmt.Printf("\n  %-10s %10s %10s %10s\n", "", "limit", "accepted", "available")
	for _, c := range []string{"I", "II", "III", "IV"} {
		u := st.cats[c]
		fmt.Printf("  category %-3s %8d %10d %10d\n", c, u.limit, u.accepted, u.available)
	}
	for _, s := range []string{"S1", "S2", "S3"} {
		u := st.sers[s]
		fmt.Printf("  series %-5s %8d %10d %10d\n", s, u.limit, u.accepted, u.available)
	}
	fmt.Println()
	iv := st.cats["IV"]
	check(t.serverErrors() == 0 && t.transport == 0, "zero 5xx and zero transport errors (%d, %d)", t.serverErrors(), t.transport)
	check(iv.accepted <= iv.limit, "no over-allotment: Category IV accepted %d <= quota %d", iv.accepted, iv.limit)
	check(st.consistent, "available + accepted == quota for every category and series; series total == category total")
	check(violations == 0 && polls > 0, "invariant held on every one of %d polls during the burst", polls)
	check(t.units == iv.accepted, "units this tool saw accepted (net of withdrawals) %d == server accepted_units %d", t.units, iv.accepted)
	serOK := true
	for s, u := range t.series {
		serOK = serOK && st.sers[s].accepted == u
	}
	check(serOK, "per-series units this tool saw accepted == server per-series accepted_units")
	check(!t.dupSeq, "sequence numbers are unique (%d issued, last %d)", len(t.seqs), st.lastSeq)
	seqs := make([]int64, 0, len(t.seqs))
	for s := range t.seqs {
		seqs = append(seqs, s)
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	ordered := true
	for i := 1; i < len(seqs); i++ {
		ordered = ordered && t.seqs[seqs[i]] >= t.seqs[seqs[i-1]]
	}
	check(ordered, "sequence order matches commit-time order (first come, first served)")

	a := call("GET", "/issues/"+issue+"/audit", admin(), nil)
	check(a.status == 200 && a.body["reconciled"] == true, "audit: units summed from application records == counters")

	m := scrape(issue)
	_, present := m[`ncd_applications_accepted_total{category="IV"}`]
	mOK := present && len(m) >= 20 && m[`ncd_applications_accepted_total{category="IV"}`] == t.created &&
		m[`ncd_applications_declined_total{reason="idempotent_replay"}`] == t.replays &&
		m[`ncd_withdrawals_total{}`] == t.withdrawals &&
		m[`ncd_units_available{category="IV"}`] == iv.available
	for _, reason := range []string{"category_exhausted", "pan_limit_exceeded", "idempotency_conflict", "issue_closed", "series_exhausted"} {
		mOK = mOK && m[`ncd_applications_declined_total{reason="`+reason+`"}`] == t.declined[reason]
	}
	for _, s := range []string{"S1", "S2", "S3"} {
		mOK = mOK && m[`ncd_series_units_available{series="`+s+`"}`] == st.sers[s].available
	}
	check(mOK, "/metrics counters and gauges == what this tool observed and GET /issues/{id}")
	return st
}

func main() {
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: ADMIN_KEY=<key> burst [flags] <BASE_URL>")
		flag.PrintDefaults()
	}
	flag.Parse()
	base = strings.TrimRight(flag.Arg(0), "/")
	if base == "" || adminKey == "" {
		flag.Usage()
		os.Exit(2)
	}
	hc = &http.Client{Timeout: 120 * time.Second, Transport: &http.Transport{
		MaxIdleConns: *concurrency, MaxIdleConnsPerHost: *concurrency, MaxConnsPerHost: *concurrency,
		IdleConnTimeout: 90 * time.Second}}
	if r := call("GET", "/readyz", nil, nil); r.status != 200 {
		fatal("%s/readyz is not ready: HTTP %d %v", base, r.status, r.err)
	}
	rb := make([]byte, 3)
	rand.Read(rb)
	run := hex.EncodeToString(rb)
	digits := fmt.Sprintf("%04d", (int(rb[0])<<8|int(rb[1]))%10000)
	last := string(rune('A' + int(rb[2])%26))
	panFor := func(n int) string { // unique per (run, n), valid PAN shape
		b := make([]byte, 5)
		for i := 4; i >= 0; i-- {
			b[i] = byte('A' + n%26)
			n /= 26
		}
		return string(b) + digits + last
	}

	// ---- 1. seed ----
	n := *nClients
	extra := 8 // probe clients
	fmt.Printf("Target %s, run %s\nSeeding %d clients and tokens ...\n", base, run, n+extra)
	invs := make([]investor, n+extra)
	var seedFail atomic.Int64
	seedStart := time.Now()
	fanOut(n+extra, *seedConc, func(i int) {
		code := fmt.Sprintf("B%s-%d", run, i)
		p := panFor(i)
		if i == n+1 {
			p = panFor(n) // probe clients n and n+1 share one PAN
		}
		c := call("POST", "/clients", admin(), map[string]string{"client_code": code, "pan": p, "category": "IV"})
		tk := call("POST", "/auth/token", admin(), map[string]string{"client_code": code})
		if c.status != 201 || tk.status != 200 {
			seedFail.Add(1)
			return
		}
		invs[i] = investor{code, tk.str("token")}
	})
	if seedFail.Load() > 0 {
		fatal("seeding failed for %d clients", seedFail.Load())
	}
	fmt.Printf("  done in %.1fs\n", time.Since(seedStart).Seconds())

	// ---- 2. probes on issue 1, before the stampede ----
	if *quotaIV == 0 {
		*quotaIV = int64(max(2000, n)) // demand is roughly 35 units per investor, so this sells out
	}
	capS1 := *quotaIV / 8 // small enough that S1 sells out before the category does
	issue1 := createIssue("BURST-"+run+"-SELLOUT", *quotaIV, capS1, *quotaIV, *quotaIV)
	t1 := newTally()
	fmt.Printf("\nProbes on issue %s (Category IV quota %d units, S1 cap %d)\n", issue1, *quotaIV, capS1)
	pShared1, pShared2, pIdem, pWd, pOther := invs[n], invs[n+1], invs[n+2], invs[n+3], invs[n+4]

	// identity: a body naming someone else acts only as the token's client
	spoof := call("POST", "/issues/"+issue1+"/applications",
		map[string]string{"Authorization": "Bearer " + pOther.token, "Idempotency-Key": "spoof"},
		map[string]any{"client_code": pIdem.code, "pan": "ZZZZZ9999Z", "category": "I", "lines": []line{{"S2", 10}}})
	t1.add(spoof, []line{{"S2", 10}})
	check(spoof.reqID != "", "responses carry an X-Request-Id header")
	check(spoof.status == 201 && spoof.str("client_code") == pOther.code && spoof.str("category") == "IV",
		"identity is token-derived: spoofed client_code/pan/category in the body were ignored")

	// 50 parallel requests with one key
	idemLines := []line{{"S2", 20}, {"S3", 10}}
	idem := make([]resp, 50)
	fanOut(50, 50, func(i int) { idem[i] = apply(issue1, pIdem, "retry-key", idemLines) })
	created, replays := 0, 0
	ids := map[string]bool{}
	for _, r := range idem {
		t1.add(r, idemLines)
		if r.status == 201 {
			created++
		} else if r.status == 200 && r.replay {
			replays++
		}
		ids[r.str("application_id")] = true
	}
	check(created == 1 && replays == 49 && len(ids) == 1, "50 parallel requests with one key: %d created, %d replays, %d application", created, replays, len(ids))
	conflict := apply(issue1, pIdem, "retry-key", []line{{"S2", 21}})
	t1.add(conflict, []line{{"S2", 21}})
	check(conflict.status == 409 && conflict.str("reason") == "idempotency_conflict", "same key, different body: 409 idempotency_conflict")

	// one PAN, two client codes, 20 parallel Rs 1 lakh applications from each
	lakh := []line{{"S3", 100}}
	shared := make([]resp, 40)
	fanOut(40, 40, func(i int) {
		inv := pShared1
		if i%2 == 1 {
			inv = pShared2
		}
		shared[i] = apply(issue1, inv, "pan-"+strconv.Itoa(i), lakh)
	})
	okPan, overPan := 0, 0
	for _, r := range shared {
		t1.add(r, lakh)
		if r.status == 201 {
			okPan++
		} else if r.str("reason") == "pan_limit_exceeded" {
			overPan++
		}
	}
	check(okPan == 10 && overPan == 30, "shared PAN: %d of 40 Rs 1 lakh applications accepted (limit Rs 10 lakh), %d pan_limit_exceeded", okPan, overPan)

	// withdraw: foreign caller gets 404, 10 parallel owners get exactly one success
	wdLines := []line{{"S2", 50}}
	wdApp := apply(issue1, pWd, "wd", wdLines)
	t1.add(wdApp, wdLines)
	foreign := withdraw(wdApp.str("application_id"), pOther)
	wds := make([]resp, 10)
	fanOut(10, 10, func(i int) { wds[i] = withdraw(wdApp.str("application_id"), pWd) })
	okWd := 0
	for _, r := range wds {
		if r.status == 200 {
			okWd++
			t1.addWithdraw(r, wdLines)
		}
	}
	check(foreign.status == 404, "withdrawing someone else's application: 404")
	check(okWd == 1, "10 parallel withdraws of one application: %d success", okWd)

	bad := 0
	for _, body := range []any{
		map[string]any{"lines": []line{{"S2", 5}}}, map[string]any{"lines": []line{{"S9", 50}}},
		map[string]any{"lines": []line{{"S2", -5}}}, map[string]any{"lines": []line{{"S2", 10}, {"S2", 10}}}} {
		if r := call("POST", "/issues/"+issue1+"/applications", map[string]string{"Authorization": "Bearer " + pOther.token, "Idempotency-Key": "bad"}, body); r.status == 422 {
			bad++
		}
	}
	noTok := call("POST", "/issues/"+issue1+"/applications", map[string]string{"Idempotency-Key": "x"}, map[string]any{"lines": lakh})
	check(bad == 4 && noTok.status == 401, "malformed input is 422 (%d/4), missing token is 401", bad)

	// ---- 3. stampede that sells Category IV out ----
	fmt.Printf("\nStampede 1: %d investors on issue %s, up to %d requests in flight ...\n", n, issue1, *concurrency)
	plan := func(i int) []line {
		u := int64(5 + (i*7919)%16) // 5..20
		switch i % 10 {
		case 0, 1, 2:
			return []line{{"S2", 10 + int64(i*31%51)}}
		case 3:
			return []line{{"S3", 10 + int64(i*17%51)}}
		case 4, 5, 6:
			return []line{{"S1", u}, {"S2", u}, {"S3", u}}
		default: // same rows, opposite order
			return []line{{"S3", u}, {"S2", u}, {"S1", u}}
		}
	}
	stop := make(chan struct{})
	var polls, violations atomic.Int64
	poll(issue1, stop, &polls, &violations)
	start := time.Now()
	// One job per HTTP request, so -c really is the cap on requests in flight.
	// Every tenth investor is impatient and sends the same request three times.
	var jobs []int
	for i := 0; i < n; i++ {
		jobs = append(jobs, i)
		if i%10 == 0 {
			jobs = append(jobs, i, i)
		}
	}
	fanOut(len(jobs), *concurrency, func(j int) {
		i := jobs[j]
		lines := plan(i)
		r := apply(issue1, invs[i], "s1-"+strconv.Itoa(i), lines)
		t1.add(r, lines)
		if r.status == 201 && i%20 == 5 {
			t1.addWithdraw(withdraw(r.str("application_id"), invs[i]), lines)
		}
	})
	wall := time.Since(start)
	close(stop)

	// Withdrawals during the stampede hand units back after later applicants were
	// already declined. Prove those units are really sellable again: one more
	// investor asks for exactly what is left.
	sweepOK, swept := true, int64(0)
	if pre, ok := getIssue(issue1); ok && pre.cats["IV"].available >= 10 {
		swept = min(pre.cats["IV"].available, 1000)
		lines := []line{{"S2", swept}}
		r := apply(issue1, invs[n+5], "sweep", lines)
		t1.add(r, lines)
		sweepOK = r.status == 201
	}
	t1.print("Stampede 1 outcome (including probes)", wall)
	st1 := reconcile(issue1, t1, polls.Load(), violations.Load())
	iv := st1.cats["IV"]
	if t1.declined["category_exhausted"] == 0 {
		// Not a service fault: this run did not create enough demand.
		check(false, "Category IV did not sell out (%d units left): raise -clients or lower -quota", iv.available)
	} else {
		check(sweepOK && iv.available < 10,
			"no lost capacity: %d units handed back by withdrawals were sold again; %d left, below min_units 10", swept, iv.available)
		if t1.declined["series_exhausted"] > 0 {
			check(st1.sers["S1"].accepted <= st1.sers["S1"].limit, "S1 sold out under its cap while Category IV still had room (%d series_exhausted)", t1.declined["series_exhausted"])
		} else {
			fmt.Println("  [NOTE] S1 did not reach its cap in this run; use more -clients to exercise series_exhausted")
		}
	}

	// ---- 4. stampede on a second issue, closed mid-burst ----
	issue2 := createIssue("BURST-"+run+"-CLOSE", 5_000_000, 5_000_000, 5_000_000, 5_000_000)
	fmt.Printf("\nStampede 2: %d investors on issue %s, close fired once %.0f%% of applications are answered ...\n", n, issue2, *closeAt*100)
	t2 := newTally()
	stop2 := make(chan struct{})
	var polls2, violations2, answered atomic.Int64
	var lastApp2 atomic.Value
	var closeResp resp
	var closeOnce sync.Once
	var closeWG sync.WaitGroup
	poll(issue2, stop2, &polls2, &violations2)
	start = time.Now()
	fanOut(n, *concurrency, func(i int) {
		lines := plan(i)
		r := apply(issue2, invs[i], "s2-"+strconv.Itoa(i), lines)
		t2.add(r, lines)
		if r.status == 201 {
			lastApp2.Store([2]string{r.str("application_id"), strconv.Itoa(i)})
		}
		// Close is fired once this fraction of applications has been answered,
		// so it races everything still in flight or queued behind it.
		if float64(answered.Add(1)) >= *closeAt*float64(n) {
			closeOnce.Do(func() {
				closeWG.Add(1)
				go func() {
					defer closeWG.Done()
					closeResp = call("POST", "/issues/"+issue2+"/close", admin(), nil)
				}()
			})
		}
	})
	closeWG.Wait()
	wall = time.Since(start)
	close(stop2)
	t2.print("Stampede 2 outcome", wall)
	reconcile(issue2, t2, polls2.Load(), violations2.Load())
	closeSeq, closedAt := closeResp.num("last_sequence_no"), closeResp.str("closed_at")
	late := 0
	for seq, at := range t2.seqs {
		if seq > closeSeq || at > closedAt {
			late++
		}
	}
	check(closeResp.status == 200 && t2.created > 0 && t2.declined["issue_closed"] > 0,
		"close landed mid-burst: %d accepted before it, %d declined issue_closed after it (%.0f%% declined)",
		t2.created, t2.declined["issue_closed"], 100*float64(t2.declined["issue_closed"])/float64(max(1, n)))
	check(late == 0, "close is a hard line: no application committed and no sequence_no issued after close (last %d)", closeSeq)
	after := apply(issue2, invs[0], "after-close", []line{{"S2", 10}})
	check(after.status == 409 && after.str("reason") == "issue_closed", "apply after close: 409 issue_closed")
	if la, ok := lastApp2.Load().([2]string); ok {
		idx, _ := strconv.Atoi(la[1])
		wd := withdraw(la[0], invs[idx])
		check(wd.status == 409 && wd.str("reason") == "issue_closed", "withdraw after close: 409 issue_closed")
	}

	if failed.Load() {
		fmt.Println("\nRESULT: FAIL")
		os.Exit(1)
	}
	fmt.Println("\nRESULT: PASS")
}
