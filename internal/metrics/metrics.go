// Package metrics keeps the in-process request latency histogram and writes
// Prometheus text format. Business counters are NOT kept here: they live in
// Redis next to the data they describe (see internal/store).
package metrics

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"
)

var buckets = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

type hist struct {
	counts []uint64 // one per bucket, not cumulative
	sum    float64
	total  uint64
}

type Histogram struct {
	mu sync.Mutex
	m  map[[2]string]*hist // {route, status}
}

func NewHistogram() *Histogram { return &Histogram{m: map[[2]string]*hist{}} }

func (h *Histogram) Observe(route, status string, d time.Duration) {
	s := d.Seconds()
	h.mu.Lock()
	k := [2]string{route, status}
	e := h.m[k]
	if e == nil {
		e = &hist{counts: make([]uint64, len(buckets))}
		h.m[k] = e
	}
	for i, b := range buckets {
		if s <= b {
			e.counts[i]++
			break
		}
	}
	e.sum += s
	e.total++
	h.mu.Unlock()
}

func (h *Histogram) Write(w io.Writer, name string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	keys := make([][2]string, 0, len(h.m))
	for k := range h.m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i][0]+keys[i][1] < keys[j][0]+keys[j][1] })
	fmt.Fprintf(w, "# HELP %s HTTP request latency by route and status. Per instance: sum across instances.\n# TYPE %s histogram\n", name, name)
	for _, k := range keys {
		e := h.m[k]
		lbl := fmt.Sprintf(`route=%q,status=%q`, k[0], k[1])
		var cum uint64
		for i, b := range buckets {
			cum += e.counts[i]
			fmt.Fprintf(w, "%s_bucket{%s,le=\"%g\"} %d\n", name, lbl, b, cum)
		}
		fmt.Fprintf(w, "%s_bucket{%s,le=\"+Inf\"} %d\n", name, lbl, e.total)
		fmt.Fprintf(w, "%s_sum{%s} %g\n%s_count{%s} %d\n", name, lbl, e.sum, name, lbl, e.total)
	}
}

// Family collects samples for one metric so HELP/TYPE are written once.
type Family struct {
	Name, Help, Type string
	lines            []string
}

func (f *Family) Add(value int64, labels ...string) {
	var b strings.Builder
	b.WriteString(f.Name)
	if len(labels) > 0 {
		b.WriteByte('{')
		for i := 0; i+1 < len(labels); i += 2 {
			if i > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "%s=%q", labels[i], labels[i+1])
		}
		b.WriteByte('}')
	}
	fmt.Fprintf(&b, " %d", value)
	f.lines = append(f.lines, b.String())
}

func (f *Family) Write(w io.Writer) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", f.Name, f.Help, f.Name, f.Type)
	for _, l := range f.lines {
		fmt.Fprintln(w, l)
	}
}
