package api

import (
	"context"
	"net/http"
	"time"

	"ncd-orderbook/internal/metrics"
)

// healthz is liveness: the process is up. It never touches Redis, so a Redis
// outage does not make the platform restart a healthy process.
func (s *Server) healthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// readyz is readiness: Redis accepts a write right now. Not cached, 1s deadline.
func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	if err := s.Store.Ready(ctx); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unavailable", "datastore": "down"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready", "datastore": "up"})
}

var declineReasons = []string{"category_exhausted", "pan_limit_exceeded", "idempotency_conflict",
	"issue_closed", "series_exhausted", "idempotent_replay"}

// metrics: every ncd_* business series is read from Redis at scrape time, one
// HGETALL per issue, so each issue's numbers are a single consistent snapshot
// and are identical on every instance and after any restart.
func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")

	issues, err := s.Store.RecentIssues(ctx, 100)
	up := &metrics.Family{Name: "ncd_datastore_up", Help: "1 if Redis answered this scrape.", Type: "gauge"}
	if err != nil {
		up.Add(0)
	} else {
		up.Add(1)
	}
	up.Write(w)

	if err == nil {
		const global = " Global value stored in Redis: identical on every instance, aggregate with max, not sum."
		acc := &metrics.Family{Name: "ncd_applications_accepted_total", Type: "counter", Help: "Applications accepted (HTTP 201)." + global}
		dec := &metrics.Family{Name: "ncd_applications_declined_total", Type: "counter", Help: "Applications declined by reason (HTTP 409), plus idempotent_replay (HTTP 200)." + global}
		wd := &metrics.Family{Name: "ncd_withdrawals_total", Type: "counter", Help: "Successful withdrawals." + global}
		avail := &metrics.Family{Name: "ncd_units_available", Type: "gauge", Help: "Category units still available (quota - accepted)." + global}
		accU := &metrics.Family{Name: "ncd_units_accepted", Type: "gauge", Help: "Category units in accepted applications." + global}
		quota := &metrics.Family{Name: "ncd_units_quota", Type: "gauge", Help: "Category quota in units." + global}
		sAvail := &metrics.Family{Name: "ncd_series_units_available", Type: "gauge", Help: "Series units still available (cap - accepted)." + global}
		open := &metrics.Family{Name: "ncd_issue_open", Type: "gauge", Help: "1 while the issue is open."}
		seq := &metrics.Family{Name: "ncd_last_sequence_no", Type: "gauge", Help: "Last sequence number issued."}
		for _, is := range issues {
			for _, c := range is.Categories {
				acc.Add(is.AcceptedApps[c.Code], "issue", is.ID, "category", c.Code)
				avail.Add(c.AvailableUnits, "issue", is.ID, "category", c.Code)
				accU.Add(c.AcceptedUnits, "issue", is.ID, "category", c.Code)
				quota.Add(c.QuotaUnits, "issue", is.ID, "category", c.Code)
			}
			for _, reason := range declineReasons {
				dec.Add(is.Declined[reason], "issue", is.ID, "reason", reason)
			}
			for _, se := range is.Series {
				sAvail.Add(se.AvailableUnits, "issue", is.ID, "series", se.Code)
			}
			wd.Add(is.Withdrawals, "issue", is.ID)
			var o int64
			if is.Status == "open" {
				o = 1
			}
			open.Add(o, "issue", is.ID)
			seq.Add(is.LastSequenceNo, "issue", is.ID)
		}
		for _, f := range []*metrics.Family{acc, dec, wd, avail, accU, quota, sAvail, open, seq} {
			f.Write(w)
		}
	}

	inflight := &metrics.Family{Name: "ncd_http_requests_in_flight", Type: "gauge", Help: "Requests being served by this instance."}
	inflight.Add(s.inFlight.Load())
	inflight.Write(w)
	pool := &metrics.Family{Name: "ncd_redis_pool_in_use", Type: "gauge", Help: "Redis connections in use by this instance."}
	pool.Add(s.Pool.InUse())
	pool.Write(w)
	startT := &metrics.Family{Name: "ncd_process_start_time_seconds", Type: "gauge", Help: "Unix time this instance started."}
	startT.Add(s.started.Unix())
	startT.Write(w)
	s.hist.Write(w, "ncd_http_request_duration_seconds")
}
