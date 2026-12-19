package lockers

import (
	"sync"

	"github.com/latenighthack/lockers/go/internal/sched"
)

// wakeFanout is the host's sched.WakeSink: it forwards partition hints and
// recoveries to every domain worker (delivery, push). A worker only acts on
// hints of partitions assigned to it, so fanning out never assigns work.
type wakeFanout struct {
	mu    sync.Mutex
	sinks []sched.WakeSink
}

var _ sched.WakeSink = (*wakeFanout)(nil)

func (f *wakeFanout) add(s sched.WakeSink) {
	f.mu.Lock()
	f.sinks = append(f.sinks, s)
	f.mu.Unlock()
}

func (f *wakeFanout) snapshot() []sched.WakeSink {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]sched.WakeSink(nil), f.sinks...)
}

func (f *wakeFanout) WakeHint(hint string) {
	for _, s := range f.snapshot() {
		s.WakeHint(hint)
	}
}

func (f *wakeFanout) RecoverAll() {
	for _, s := range f.snapshot() {
		s.RecoverAll()
	}
}

// wakePartitions is the store's after-commit hook: the partitions that
// received runnable work in a committed transaction.
func (f *wakeFanout) wakePartitions(parts []string) {
	for _, p := range parts {
		f.WakeHint(sched.Hint(p))
	}
}
