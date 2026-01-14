package metrics

import (
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Very small Prometheus text exposition helper without external dependencies.
// It supports counters and gauges with label sets.

type Registry struct {
	mu      sync.RWMutex
	metrics []metric
}

type metric interface {
	write(w io.Writer)
}

func NewRegistry() *Registry { return &Registry{} }

func (r *Registry) MustRegister(m metric) {
	r.mu.Lock()
	r.metrics = append(r.metrics, m)
	r.mu.Unlock()
}

func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		r.mu.RLock()
		defer r.mu.RUnlock()
		for _, m := range r.metrics {
			m.write(w)
		}
	})
}

// -------- CounterVec --------

type CounterVec struct {
	Name string
	Help string
	Type string // "counter"

	mu     sync.RWMutex
	values map[string]*uint64 // key = serialized labels
}

func NewCounterVec(name, help string) *CounterVec {
	return &CounterVec{Name: sanitize(name), Help: help, Type: "counter", values: make(map[string]*uint64)}
}

func (c *CounterVec) Inc(labels map[string]string) {
	key := serializeLabels(labels)
	c.mu.RLock()
	ptr := c.values[key]
	c.mu.RUnlock()
	if ptr == nil {
		c.mu.Lock()
		ptr = c.values[key]
		if ptr == nil {
			var v uint64
			ptr = &v
			c.values[key] = ptr
		}
		c.mu.Unlock()
	}
	atomic.AddUint64(ptr, 1)
}

func (c *CounterVec) Add(labels map[string]string, delta uint64) {
	key := serializeLabels(labels)
	c.mu.RLock()
	ptr := c.values[key]
	c.mu.RUnlock()
	if ptr == nil {
		c.mu.Lock()
		ptr = c.values[key]
		if ptr == nil {
			var v uint64
			ptr = &v
			c.values[key] = ptr
		}
		c.mu.Unlock()
	}
	atomic.AddUint64(ptr, delta)
}

func (c *CounterVec) write(w io.Writer) {
	fmt.Fprintf(w, "# HELP %s %s\n", c.Name, escapeHelp(c.Help))
	fmt.Fprintf(w, "# TYPE %s %s\n", c.Name, c.Type)
	c.mu.RLock()
	defer c.mu.RUnlock()
	keys := make([]string, 0, len(c.values))
	for k := range c.values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v := atomic.LoadUint64(c.values[k])
		if k == "" {
			fmt.Fprintf(w, "%s %d\n", c.Name, v)
		} else {
			fmt.Fprintf(w, "%s{%s} %d\n", c.Name, k, v)
		}
	}
}

// -------- GaugeVec --------

type GaugeVec struct {
	Name string
	Help string
	Type string // "gauge"

	mu     sync.RWMutex
	values map[string]*int64
}

func NewGaugeVec(name, help string) *GaugeVec {
	return &GaugeVec{Name: sanitize(name), Help: help, Type: "gauge", values: make(map[string]*int64)}
}

func (g *GaugeVec) Set(labels map[string]string, v int64) {
	key := serializeLabels(labels)
	g.mu.RLock()
	ptr := g.values[key]
	g.mu.RUnlock()
	if ptr == nil {
		g.mu.Lock()
		ptr = g.values[key]
		if ptr == nil {
			var vv int64
			ptr = &vv
			g.values[key] = ptr
		}
		g.mu.Unlock()
	}
	atomic.StoreInt64(ptr, v)
}

func (g *GaugeVec) Inc(labels map[string]string) { g.Add(labels, 1) }
func (g *GaugeVec) Dec(labels map[string]string) { g.Add(labels, -1) }

func (g *GaugeVec) Add(labels map[string]string, delta int64) {
	key := serializeLabels(labels)
	g.mu.RLock()
	ptr := g.values[key]
	g.mu.RUnlock()
	if ptr == nil {
		g.mu.Lock()
		ptr = g.values[key]
		if ptr == nil {
			var vv int64
			ptr = &vv
			g.values[key] = ptr
		}
		g.mu.Unlock()
	}
	atomic.AddInt64(ptr, delta)
}

func (g *GaugeVec) write(w io.Writer) {
	fmt.Fprintf(w, "# HELP %s %s\n", g.Name, escapeHelp(g.Help))
	fmt.Fprintf(w, "# TYPE %s %s\n", g.Name, g.Type)
	g.mu.RLock()
	defer g.mu.RUnlock()
	keys := make([]string, 0, len(g.values))
	for k := range g.values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v := atomic.LoadInt64(g.values[k])
		if k == "" {
			fmt.Fprintf(w, "%s %d\n", g.Name, v)
		} else {
			fmt.Fprintf(w, "%s{%s} %d\n", g.Name, k, v)
		}
	}
}

// -------- Helpers --------

func serializeLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(sanitizeLabelName(k))
		b.WriteString("=\"")
		b.WriteString(escapeLabelValue(labels[k]))
		b.WriteString("\"")
	}
	return b.String()
}

func escapeLabelValue(v string) string {
	v = strings.ReplaceAll(v, "\\", "\\\\")
	v = strings.ReplaceAll(v, "\"", "\\\"")
	v = strings.ReplaceAll(v, "\n", "\\n")
	return v
}

func escapeHelp(v string) string {
	v = strings.ReplaceAll(v, "\\", "\\\\")
	v = strings.ReplaceAll(v, "\n", "\\n")
	return v
}

func sanitize(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "metric"
	}
	// Prometheus metric names: [a-zA-Z_:][a-zA-Z0-9_:]*
	out := make([]rune, 0, len(s))
	for i, r := range s {
		ok := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_' || r == ':' || (i > 0 && r >= '0' && r <= '9')
		if !ok {
			r = '_'
		}
		out = append(out, r)
	}
	return string(out)
}

func sanitizeLabelName(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "label"
	}
	out := make([]rune, 0, len(s))
	for i, r := range s {
		ok := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_' || (i > 0 && r >= '0' && r <= '9')
		if !ok {
			r = '_'
		}
		out = append(out, r)
	}
	return string(out)
}

// Helper to measure duration with defer.
func ObserveDuration(start time.Time, fn func(d time.Duration)) {
	fn(time.Since(start))
}
