package lockers

import (
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// GaugeRegistrar is an optional extension of Metrics: sinks that implement it
// receive gauges the host evaluates at scrape time (for example the store's
// SQL statement counter). Gauge functions never issue SQL.
type GaugeRegistrar interface {
	GaugeFunc(name string, fn func() float64)
}

// PrometheusMetrics is a dependency-free Metrics sink that serves the
// Prometheus text exposition format (version 0.0.4) as an http.Handler.
//
// Mapping: Inc(name, labels...) is a counter exported as <name>_total;
// Observe(name, v, labels...) is a summary without quantiles (<name>_count and
// <name>_sum; a name ending in ".duration" or ".time" gets "_seconds", like a
// Micrometer Timer); GaugeFunc registers a gauge read at scrape time. Names are
// sanitized ('.' and other invalid characters become '_'). Labels are
// key, value pairs; an unpaired trailing key gets an empty value. Output is
// sorted, so scrapes are deterministic.
//
// Label values must be bounded enums (kind, result, cause). Lockers never
// passes session, room, locker, event or work identities as label values.
type PrometheusMetrics struct {
	mu       sync.Mutex
	counters map[string]map[string]float64
	sums     map[string]map[string]*summary
	gauges   map[string]func() float64
}

type summary struct{ count, sum float64 }

var (
	_ Metrics        = (*PrometheusMetrics)(nil)
	_ GaugeRegistrar = (*PrometheusMetrics)(nil)
	_ http.Handler   = (*PrometheusMetrics)(nil)
)

// NewPrometheusMetrics returns an empty sink. Use it as both Config.Metrics
// and Config.MetricsHandler.
func NewPrometheusMetrics() *PrometheusMetrics {
	return &PrometheusMetrics{counters: map[string]map[string]float64{}, sums: map[string]map[string]*summary{},
		gauges: map[string]func() float64{}}
}

func (p *PrometheusMetrics) Inc(name string, labels ...string) {
	fam := promName(name)
	if !strings.HasSuffix(fam, "_total") {
		fam += "_total"
	}
	ls := promLabels(labels)
	p.mu.Lock()
	m := p.counters[fam]
	if m == nil {
		m = map[string]float64{}
		p.counters[fam] = m
	}
	m[ls]++
	p.mu.Unlock()
}

func (p *PrometheusMetrics) Observe(name string, value float64, labels ...string) {
	fam := promName(name)
	// Micrometer exports a Timer named "x.duration" or "x.time" in base unit
	// seconds as x_duration_seconds / x_time_seconds. Go reports those
	// observations in seconds, so match the Kotlin family name.
	if (strings.HasSuffix(fam, "_duration") || strings.HasSuffix(fam, "_time")) && !strings.HasSuffix(fam, "_seconds") {
		fam += "_seconds"
	}
	ls := promLabels(labels)
	p.mu.Lock()
	m := p.sums[fam]
	if m == nil {
		m = map[string]*summary{}
		p.sums[fam] = m
	}
	s := m[ls]
	if s == nil {
		s = &summary{}
		m[ls] = s
	}
	s.count++
	s.sum += value
	p.mu.Unlock()
}

// GaugeFunc registers (or replaces) a gauge evaluated at every scrape.
func (p *PrometheusMetrics) GaugeFunc(name string, fn func() float64) {
	p.mu.Lock()
	p.gauges[promName(name)] = fn
	p.mu.Unlock()
}

func (p *PrometheusMetrics) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write([]byte(p.Text()))
}

// Text renders the current exposition.
func (p *PrometheusMetrics) Text() string {
	type gauge struct {
		name string
		fn   func() float64
	}
	p.mu.Lock()
	var b strings.Builder
	for _, fam := range sortedKeys(p.counters) {
		b.WriteString("# TYPE " + fam + " counter\n")
		for _, ls := range sortedKeys(p.counters[fam]) {
			b.WriteString(fam + ls + " " + promFloat(p.counters[fam][ls]) + "\n")
		}
	}
	for _, fam := range sortedKeys(p.sums) {
		b.WriteString("# TYPE " + fam + " summary\n")
		for _, ls := range sortedKeys(p.sums[fam]) {
			s := p.sums[fam][ls]
			b.WriteString(fam + "_sum" + ls + " " + promFloat(s.sum) + "\n")
			b.WriteString(fam + "_count" + ls + " " + promFloat(s.count) + "\n")
		}
	}
	gauges := make([]gauge, 0, len(p.gauges))
	for _, n := range sortedKeys(p.gauges) {
		gauges = append(gauges, gauge{n, p.gauges[n]})
	}
	p.mu.Unlock()
	// Gauges run outside the lock: they may be slow or touch other locks.
	for _, g := range gauges {
		b.WriteString("# TYPE " + g.name + " gauge\n")
		b.WriteString(g.name + " " + promFloat(g.fn()) + "\n")
	}
	return b.String()
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// promName maps a metric name onto [a-zA-Z_:][a-zA-Z0-9_:]*.
func promName(s string) string {
	return sanitize(s, true)
}

func sanitize(s string, colon bool) string {
	if s == "" {
		return "_"
	}
	if s[0] >= '0' && s[0] <= '9' {
		s = "_" + s
	}
	b := []byte(s)
	for i, c := range b {
		ok := c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || (colon && c == ':') || (i > 0 && c >= '0' && c <= '9')
		if !ok {
			b[i] = '_'
		}
	}
	return string(b)
}

// promLabels renders key, value pairs as {k="v",...} sorted by key (the
// empty string for none). Label names are sanitized; values are escaped.
func promLabels(kv []string) string {
	if len(kv) == 0 {
		return ""
	}
	type pair struct{ k, v string }
	ps := make([]pair, 0, (len(kv)+1)/2)
	for i := 0; i < len(kv); i += 2 {
		v := ""
		if i+1 < len(kv) {
			v = kv[i+1]
		}
		ps = append(ps, pair{sanitize(kv[i], false), v})
	}
	sort.SliceStable(ps, func(i, j int) bool { return ps[i].k < ps[j].k })
	var b strings.Builder
	b.WriteByte('{')
	for i, p := range ps {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(p.k)
		b.WriteString(`="`)
		b.WriteString(promEscape(p.v))
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String()
}

func promEscape(s string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(s)
}

func promFloat(v float64) string {
	switch {
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	case math.IsNaN(v):
		return "NaN"
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}

// MetricSQLStatements is the gauge of SQL statements the domain store has
// sent since Open (monotonic). Idle-silence: it must not move while idle.
const MetricSQLStatements = "lockers.store.sql_statements"

// registerGauges hands scrape-time gauges to a Metrics sink that accepts
// them. Gauges read in-memory counters only, never the database.
func (h *Host) registerGauges() {
	gr, ok := h.cfg.Metrics.(GaugeRegistrar)
	if !ok || h.db == nil {
		return
	}
	st := h.db.store()
	gr.GaugeFunc(MetricSQLStatements, func() float64 { return float64(st.Stats().Statements) })
}
