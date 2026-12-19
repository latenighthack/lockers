package main

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Summary is a latency distribution in milliseconds.
type Summary struct {
	Count int     `json:"count"`
	Mean  float64 `json:"mean_ms"`
	P50   float64 `json:"p50_ms"`
	P95   float64 `json:"p95_ms"`
	P99   float64 `json:"p99_ms"`
	Max   float64 `json:"max_ms"`
}

func summarize(ds []time.Duration) Summary {
	if len(ds) == 0 {
		return Summary{}
	}
	s := append([]time.Duration(nil), ds...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	pct := func(p float64) float64 {
		i := int(float64(len(s))*p+0.5) - 1
		if i < 0 {
			i = 0
		}
		if i >= len(s) {
			i = len(s) - 1
		}
		return ms(s[i])
	}
	var sum time.Duration
	for _, d := range s {
		sum += d
	}
	return Summary{Count: len(s), Mean: ms(sum) / float64(len(s)), P50: pct(0.50), P95: pct(0.95), P99: pct(0.99), Max: ms(s[len(s)-1])}
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// collector accumulates named latency samples and counters for one phase.
type collector struct {
	mu  sync.Mutex
	lat map[string][]time.Duration
	cnt map[string]int64
}

func newCollector() *collector {
	return &collector{lat: map[string][]time.Duration{}, cnt: map[string]int64{}}
}

func (c *collector) obs(name string, d time.Duration) {
	c.mu.Lock()
	c.lat[name] = append(c.lat[name], d)
	c.mu.Unlock()
}

func (c *collector) add(name string, n int64) {
	c.mu.Lock()
	c.cnt[name] += n
	c.mu.Unlock()
}

func (c *collector) get(name string) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cnt[name]
}

func (c *collector) summaries() map[string]Summary {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[string]Summary{}
	for k, v := range c.lat {
		out[k] = summarize(v)
	}
	return out
}

func (c *collector) counters() map[string]int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[string]int64{}
	for k, v := range c.cnt {
		out[k] = v
	}
	return out
}

// switchCollector lets long-lived reader goroutines record into whichever
// phase is current (nil = discard, e.g. during warmup).
type switchCollector struct{ p atomic.Pointer[collector] }

func (s *switchCollector) set(c *collector) { s.p.Store(c) }
func (s *switchCollector) obs(name string, d time.Duration) {
	if c := s.p.Load(); c != nil {
		c.obs(name, d)
	}
}
func (s *switchCollector) add(name string, n int64) {
	if c := s.p.Load(); c != nil {
		c.add(name, n)
	}
}
