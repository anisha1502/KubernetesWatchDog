// Package metrics is a tiny, dependency-free Prometheus exposition layer.
//
// A production build would use github.com/prometheus/client_golang. This
// hand-rolled version implements just enough of the text exposition format
// (counters + gauges with labels) to keep the project buildable with only the
// Go standard library, while emitting metrics a real Prometheus server can
// scrape unchanged.
package metrics

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
)

type metricType string

const (
	counter metricType = "counter"
	gauge   metricType = "gauge"
)

type series struct {
	labels map[string]string
	value  float64
}

type family struct {
	name string
	help string
	typ  metricType
	data map[string]*series // key = canonical label string
}

// Registry holds metric families and renders them in Prometheus text format.
type Registry struct {
	mu       sync.Mutex
	order    []string // family names, in registration order
	families map[string]*family
}

// NewRegistry creates an empty registry.
func NewRegistry() *Registry {
	return &Registry{families: map[string]*family{}}
}

// Register declares a metric family up front (so even zero-valued metrics have
// HELP/TYPE lines). Safe to call repeatedly; later calls are ignored.
func (r *Registry) Register(name string, typ metricType, help string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.families[name]; ok {
		return
	}
	r.families[name] = &family{name: name, help: help, typ: typ, data: map[string]*series{}}
	r.order = append(r.order, name)
}

// Counter and Gauge are exported type aliases for the Register helpers below.
const (
	Counter = counter
	Gauge   = gauge
)

func labelKey(labels map[string]string) string {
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
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(labels[k])
	}
	return b.String()
}

func (r *Registry) get(name string) *family {
	f, ok := r.families[name]
	if !ok {
		// Auto-register as untyped-counter to avoid panics on typos in dev.
		r.families[name] = &family{name: name, typ: counter, data: map[string]*series{}}
		r.order = append(r.order, name)
		f = r.families[name]
	}
	return f
}

// Add increments a counter family by v for the given label set.
func (r *Registry) Add(name string, v float64, labels map[string]string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f := r.get(name)
	k := labelKey(labels)
	s, ok := f.data[k]
	if !ok {
		s = &series{labels: copyLabels(labels)}
		f.data[k] = s
	}
	s.value += v
}

// Inc increments a counter by one.
func (r *Registry) Inc(name string, labels map[string]string) { r.Add(name, 1, labels) }

// Set assigns a gauge value for the given label set.
func (r *Registry) Set(name string, v float64, labels map[string]string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f := r.get(name)
	k := labelKey(labels)
	f.data[k] = &series{labels: copyLabels(labels), value: v}
}

func copyLabels(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// Render writes the registry in Prometheus text exposition format.
func (r *Registry) Render() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var b strings.Builder
	for _, name := range r.order {
		f := r.families[name]
		if f.help != "" {
			fmt.Fprintf(&b, "# HELP %s %s\n", f.name, f.help)
		}
		fmt.Fprintf(&b, "# TYPE %s %s\n", f.name, f.typ)

		// Stable output: sort series by their canonical label key.
		keys := make([]string, 0, len(f.data))
		for k := range f.data {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		if len(keys) == 0 {
			continue
		}
		for _, k := range keys {
			s := f.data[k]
			fmt.Fprintf(&b, "%s%s %s\n", f.name, formatLabels(s.labels), formatValue(s.value))
		}
	}
	return b.String()
}

func formatLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%q", k, escape(labels[k])))
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func escape(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, "\n", `\n`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	return s
}

func formatValue(v float64) string {
	// Integers render without a trailing ".0" for readability.
	if v == float64(int64(v)) {
		return fmt.Sprintf("%d", int64(v))
	}
	return fmt.Sprintf("%g", v)
}

// Handler returns an http.Handler that serves the registry at /metrics.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write([]byte(r.Render()))
	})
}
