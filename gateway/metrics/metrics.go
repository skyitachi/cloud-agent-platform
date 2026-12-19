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
		labelMu.Lock()
		renderLabeledGaugesCounters(&b)
		labelMu.Unlock()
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

// ---- labeled counters/gauges/histograms (M2 actor substrate metrics) ----

var (
	DefaultBuckets = []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}

	labelMu       sync.Mutex
	labeledCounts = map[string]map[string]*labeledSeries{}
	labeledGauges = map[string]map[string]*labeledSeries{}
	histograms    = map[string]*histogramFamily{}
)

type labeledSeries struct {
	labels map[string]string
	help   string
	value  int64
}

type histSeries struct {
	labels  map[string]string
	sum     float64
	count   uint64
	buckets []uint64 // cumulative counts aligned with histogramFamily.buckets
}

type histogramFamily struct {
	help    string
	buckets []float64
	series  map[string]*histSeries
}

func labelKey(labels map[string]string) string {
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
		b.WriteString(k)
		b.WriteString(`="`)
		b.WriteString(strings.ReplaceAll(strings.ReplaceAll(labels[k], `\`, `\\`), `"`, `\"`))
		b.WriteByte('"')
	}
	return b.String()
}

func setLabeledCounter(name, help string, labels map[string]string, f func(*labeledSeries)) {
	labelMu.Lock()
	defer labelMu.Unlock()
	byKey := labeledCounts[name]
	if byKey == nil {
		byKey = map[string]*labeledSeries{}
		labeledCounts[name] = byKey
	}
	lk := labelKey(labels)
	s := byKey[lk]
	if s == nil {
		cp := map[string]string{}
		for k, v := range labels {
			cp[k] = v
		}
		s = &labeledSeries{labels: cp, help: help}
		byKey[lk] = s
	}
	if s.help == "" {
		s.help = help
	}
	f(s)
}

func CounterAddLabeled(name, help string, labels map[string]string, n int64) {
	setLabeledCounter(name, help, labels, func(s *labeledSeries) { s.value += n })
}

func GaugeSetLabeled(name, help string, labels map[string]string, v int64) {
	labelMu.Lock()
	defer labelMu.Unlock()
	byKey := labeledGauges[name]
	if byKey == nil {
		byKey = map[string]*labeledSeries{}
		labeledGauges[name] = byKey
	}
	lk := labelKey(labels)
	s := byKey[lk]
	if s == nil {
		cp := map[string]string{}
		for k, v := range labels {
			cp[k] = v
		}
		s = &labeledSeries{labels: cp, help: help}
		byKey[lk] = s
	}
	s.value = v
}

func GaugeAddLabeled(name, help string, labels map[string]string, delta int64) {
	GaugeSetLabeledDelta(name, help, labels, delta)
}

func GaugeSetLabeledDelta(name, help string, labels map[string]string, delta int64) {
	labelMu.Lock()
	defer labelMu.Unlock()
	byKey := labeledGauges[name]
	if byKey == nil {
		byKey = map[string]*labeledSeries{}
		labeledGauges[name] = byKey
	}
	lk := labelKey(labels)
	s := byKey[lk]
	if s == nil {
		cp := map[string]string{}
		for k, v := range labels {
			cp[k] = v
		}
		s = &labeledSeries{labels: cp, help: help}
		byKey[lk] = s
	}
	s.value += delta
}

func HistogramObserve(name, help string, labels map[string]string, value float64) {
	labelMu.Lock()
	defer labelMu.Unlock()
	fam := histograms[name]
	if fam == nil {
		fam = &histogramFamily{help: help, buckets: DefaultBuckets}
		histograms[name] = fam
	}
	lk := labelKey(labels)
	hs := fam.series[lk]
	if hs == nil {
		if fam.series == nil {
			fam.series = map[string]*histSeries{}
		}
		cp := map[string]string{}
		for k, v := range labels {
			cp[k] = v
		}
		hs = &histSeries{labels: cp, buckets: make([]uint64, len(fam.buckets))}
		fam.series[lk] = hs
	}
	hs.count++
	hs.sum += value
	for i, b := range fam.buckets {
		if value <= b {
			hs.buckets[i]++
		}
	}
}

func formatLabelsWith(labels map[string]string, extra string) string {
	lk := labelKey(labels)
	switch {
	case lk == "" && extra == "":
		return ""
	case lk == "":
		return "{" + extra + "}"
	case extra == "":
		return "{" + lk + "}"
	default:
		return "{" + lk + "," + extra + "}"
	}
}

func renderLabeledGaugesCounters(b *strings.Builder) {
	for _, name := range sortedKeys(labeledCounts) {
		byKey := labeledCounts[name]
		help := name
		keys := sortedKeys(byKey)
		for _, k := range keys {
			if byKey[k].help != "" {
				help = byKey[k].help
				break
			}
		}
		fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s counter\n", name, help, name)
		for _, k := range keys {
			s := byKey[k]
			fmt.Fprintf(b, "%s%s %d\n", name, formatLabelsWith(s.labels, ""), s.value)
		}
	}
	for _, name := range sortedKeys(labeledGauges) {
		byKey := labeledGauges[name]
		help := name
		keys := sortedKeys(byKey)
		for _, k := range keys {
			if byKey[k].help != "" {
				help = byKey[k].help
				break
			}
		}
		fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s gauge\n", name, help, name)
		for _, k := range keys {
			s := byKey[k]
			fmt.Fprintf(b, "%s%s %d\n", name, formatLabelsWith(s.labels, ""), s.value)
		}
	}
	for _, name := range sortedKeys(histograms) {
		fam := histograms[name]
		fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s histogram\n", name, fam.help, name)
		keys := sortedKeys(fam.series)
		for _, k := range keys {
			hs := fam.series[k]
			for i, bkt := range fam.buckets {
				le := fmt.Sprintf(`le="%g"`, bkt)
				fmt.Fprintf(b, "%s_bucket%s %d\n", name, formatLabelsWith(hs.labels, le), hs.buckets[i])
			}
			fmt.Fprintf(b, "%s_bucket%s %d\n", name, formatLabelsWith(hs.labels, `le="+Inf"`), hs.count)
			fmt.Fprintf(b, "%s_sum%s %g\n", name, formatLabelsWith(hs.labels, ""), hs.sum)
			fmt.Fprintf(b, "%s_count%s %d\n", name, formatLabelsWith(hs.labels, ""), hs.count)
		}
	}
}
