// Package metrics exposes lightweight Prometheus text metrics without adding
// a heavy client dependency.
package metrics

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

var (
	mu        sync.Mutex
	counters  = map[string]*counter{}
	gauges    = map[string]*gauge{}
	summaries = map[string]*summary{}
)

type counter struct {
	help  string
	value int64
}

type gauge struct {
	help  string
	value int64
}

type summary struct {
	help  string
	count int64
	sum   float64
}

func CounterAdd(name, help string, n int64) {
	mu.Lock()
	defer mu.Unlock()
	c := counters[name]
	if c == nil {
		c = &counter{help: help}
		counters[name] = c
	}
	c.value += n
}

func GaugeSet(name, help string, v int64) {
	mu.Lock()
	defer mu.Unlock()
	g := gauges[name]
	if g == nil {
		g = &gauge{help: help}
		gauges[name] = g
	}
	g.value = v
}

func Observe(name, help string, seconds float64) {
	mu.Lock()
	defer mu.Unlock()
	s := summaries[name]
	if s == nil {
		s = &summary{help: help}
		summaries[name] = s
	}
	s.count++
	s.sum += seconds
}

func Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		mu.Lock()
		defer mu.Unlock()
		var b strings.Builder
		for _, name := range sortedKeys(counters) {
			c := counters[name]
			fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, c.help, name, name, c.value)
		}
		for _, name := range sortedKeys(gauges) {
			g := gauges[name]
			fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s gauge\n%s %d\n", name, g.help, name, name, g.value)
		}
		for _, name := range sortedKeys(summaries) {
			s := summaries[name]
			fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s summary\n%s_sum %g\n%s_count %d\n",
				name, s.help, name, name, s.sum, name, s.count)
		}
		_, _ = w.Write([]byte(b.String()))
	})
}

func sortedKeys[T any](m map[string]T) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// ObserveSince records a duration observation in seconds since start.
func ObserveSince(name, help string, start time.Time) {
	Observe(name, help, time.Since(start).Seconds())
}
