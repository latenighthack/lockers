package room

import (
	"errors"
	"sync"
	"testing"

	"github.com/latenighthack/lockers/go/internal/store"
)

type countMetrics struct {
	mu sync.Mutex
	n  map[string]int
}

func (c *countMetrics) Inc(name string, labels ...string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := name
	for _, l := range labels {
		k += "|" + l
	}
	c.n[k]++
}
func (c *countMetrics) Observe(string, float64, ...string) {}

func TestStaleOwnershipCounted(t *testing.T) {
	m := &countMetrics{n: map[string]int{}}
	s := New(Config{Metrics: m})
	s.observeOwnership(&store.OwnerError{Err: store.ErrEpochStale})
	s.observeOwnership(&store.OwnerError{Err: store.ErrNotOwner})
	s.observeOwnership(errors.New("other"))
	s.observeOwnership(nil)
	if m.n[MetricStaleOwnership+"|kind|epoch_stale"] != 1 || m.n[MetricStaleOwnership+"|kind|not_owner"] != 1 || len(m.n) != 2 {
		t.Fatalf("%v", m.n)
	}
}
