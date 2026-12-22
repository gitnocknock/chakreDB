// Package metrics is a small dependency-free metrics registry that renders
// the Prometheus text exposition format.
package metrics

import (
	"fmt"
	"io"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Labels map[string]string

func (l Labels) String() string {
	if len(l) == 0 {
		return ""
	}
	keys := make([]string, 0, len(l))
	for k := range l {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s=%q", k, l[k])
	}
	return "{" + strings.Join(parts, ",") + "}"
}

type Counter struct{ v atomic.Uint64 }

func (c *Counter) Inc()          { c.v.Add(1) }
func (c *Counter) Add(n uint64)  { c.v.Add(n) }
func (c *Counter) Value() uint64 { return c.v.Load() }

// Histogram tracks a distribution with fixed cumulative buckets.
type Histogram struct {
	bounds  []float64
	counts  []atomic.Uint64
	count   atomic.Uint64
	sumBits atomic.Uint64
}

// DefLatencyBuckets covers 0.1ms..10s, in seconds.
var DefLatencyBuckets = []float64{.0001, .00025, .0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}

func newHistogram(bounds []float64) *Histogram {
	return &Histogram{bounds: bounds, counts: make([]atomic.Uint64, len(bounds))}
}

func (h *Histogram) Observe(v float64) {
	for i, b := range h.bounds {
		if v <= b {
			h.counts[i].Add(1)
			break
		}
	}
	h.count.Add(1)
	for {
		old := h.sumBits.Load()
		if h.sumBits.CompareAndSwap(old, math.Float64bits(math.Float64frombits(old)+v)) {
			return
		}
	}
}

func (h *Histogram) ObserveSince(t time.Time) { h.Observe(time.Since(t).Seconds()) }

// Quantile estimates the q-quantile by linear interpolation within buckets.
func (h *Histogram) Quantile(q float64) float64 {
	total := h.count.Load()
	if total == 0 {
		return 0
	}
	rank := q * float64(total)
	var cum uint64
	lower := 0.0
	for i, b := range h.bounds {
		c := h.counts[i].Load()
		if float64(cum+c) >= rank {
			if c == 0 {
				return b
			}
			return lower + (b-lower)*(rank-float64(cum))/float64(c)
		}
		cum += c
		lower = b
	}
	return h.bounds[len(h.bounds)-1]
}

type metric struct {
	name, help, kind string
	labels           Labels
	counter          *Counter
	hist             *Histogram
	gauge            func() float64
}

// Registry holds named metrics.
type Registry struct {
	mu      sync.Mutex
	metrics map[string]*metric
	order   []string
}

func NewRegistry() *Registry { return &Registry{metrics: map[string]*metric{}} }

func (r *Registry) get(name, help, kind string, labels Labels, mk func(*metric)) *metric {
	key := name + labels.String()
	r.mu.Lock()
	defer r.mu.Unlock()
	if m, ok := r.metrics[key]; ok {
		return m
	}
	m := &metric{name: name, help: help, kind: kind, labels: labels}
	mk(m)
	r.metrics[key] = m
	r.order = append(r.order, key)
	return m
}

func (r *Registry) Counter(name, help string, labels Labels) *Counter {
	return r.get(name, help, "counter", labels, func(m *metric) { m.counter = &Counter{} }).counter
}

func (r *Registry) Histogram(name, help string, labels Labels, bounds []float64) *Histogram {
	if bounds == nil {
		bounds = DefLatencyBuckets
	}
	return r.get(name, help, "histogram", labels, func(m *metric) { m.hist = newHistogram(bounds) }).hist
}

// GaugeFunc registers a gauge whose value is computed at scrape time.
// Re-registering the same name and labels replaces the function.
func (r *Registry) GaugeFunc(name, help string, labels Labels, fn func() float64) {
	m := r.get(name, help, "gauge", labels, func(m *metric) {})
	r.mu.Lock()
	m.gauge = fn
	r.mu.Unlock()
}

// WritePrometheus renders all metrics in the text exposition format.
func (r *Registry) WritePrometheus(w io.Writer) {
	r.mu.Lock()
	ms := make([]*metric, 0, len(r.order))
	for _, k := range r.order {
		ms = append(ms, r.metrics[k])
	}
	r.mu.Unlock()
	sort.SliceStable(ms, func(i, j int) bool { return ms[i].name < ms[j].name })
	seen := map[string]bool{}
	for _, m := range ms {
		if !seen[m.name] {
			fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", m.name, m.help, m.name, m.kind)
			seen[m.name] = true
		}
		switch m.kind {
		case "counter":
			fmt.Fprintf(w, "%s%s %d\n", m.name, m.labels, m.counter.Value())
		case "gauge":
			if m.gauge != nil {
				fmt.Fprintf(w, "%s%s %g\n", m.name, m.labels, m.gauge())
			}
		case "histogram":
			var cum uint64
			for i, b := range m.hist.bounds {
				cum += m.hist.counts[i].Load()
				fmt.Fprintf(w, "%s_bucket%s %d\n", m.name, withLabel(m.labels, "le", fmt.Sprint(b)), cum)
			}
			fmt.Fprintf(w, "%s_bucket%s %d\n", m.name, withLabel(m.labels, "le", "+Inf"), m.hist.count.Load())
			fmt.Fprintf(w, "%s_sum%s %g\n", m.name, m.labels, math.Float64frombits(m.hist.sumBits.Load()))
			fmt.Fprintf(w, "%s_count%s %d\n", m.name, m.labels, m.hist.count.Load())
		}
	}
}

func withLabel(l Labels, k, v string) Labels {
	out := Labels{k: v}
	for lk, lv := range l {
		out[lk] = lv
	}
	return out
}
