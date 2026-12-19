package lockers

import (
	"context"
	"sync"
	"time"

	"github.com/latenighthack/lockers/go/internal/sched"
)

// scheduler implements WorkScheduler on top of sched.Worker: wake
// generations, coalescing, one-shot due timers, supervised retry. Each
// subscribed partition is a Worker partition whose drain runs the
// subscribers. It never wakes without a reason and holds no timer for a
// partition without a scheduled deadline.
type scheduler struct {
	clock Clock
	w     *sched.Worker

	mu   sync.Mutex
	subs map[string]map[int]func(context.Context)
	next int
	due  map[string]time.Time // earliest Schedule'd deadline per partition
	done bool
}

// schedClock adapts a lockers.Clock to sched.Clock.
type schedClock struct{ c Clock }

func (a schedClock) Now() time.Time                                  { return a.c.Now() }
func (a schedClock) AfterFunc(d time.Duration, f func()) sched.Timer { return a.c.AfterFunc(d, f) }

// absoluteClock is implemented by clocks that arm timers at an absolute time
// (lockerstest.FakeClock), which keeps fake-time tests free of arming races.
type absoluteClock interface {
	AfterFuncAt(due time.Time, f func()) Timer
}

// AfterFuncAt arms at due on clocks that support it, else relative to Now.
func (a schedClock) AfterFuncAt(due time.Time, f func()) sched.Timer {
	if ac, ok := a.c.(absoluteClock); ok {
		return ac.AfterFuncAt(due, f)
	}
	if d := due.Sub(a.c.Now()); d > 0 {
		return a.c.AfterFunc(d, f)
	}
	return a.c.AfterFunc(0, f)
}

func newScheduler(ctx context.Context, clock Clock, metrics Metrics) *scheduler {
	return newSchedulerWith(ctx, clock, metrics, true, "host")
}

// newSchedulerWith builds a scheduler; autoAssign=false runs only partitions
// that were Assign'ed (ownership-assigned partitions).
func newSchedulerWith(ctx context.Context, clock Clock, metrics Metrics, autoAssign bool, name string) *scheduler {
	s := &scheduler{clock: clock, subs: map[string]map[int]func(context.Context){}, due: map[string]time.Time{}}
	s.w = sched.New(sched.Config{Clock: schedClock{clock}, Drainer: s, AutoAssign: autoAssign, Concurrency: 64, Budget: 1,
		OnWake: sched.WakeCounter(metrics, name)})
	s.w.Start(ctx)
	return s
}

// Drain runs the partition's subscribers. A deadline at or before now is
// consumed by this run; a later one stays armed (earliest wins).
func (s *scheduler) Drain(ctx context.Context, name string, _ int) (bool, *time.Time, error) {
	s.mu.Lock()
	now := s.clock.Now()
	var next *time.Time
	if d, ok := s.due[name]; ok {
		if d.After(now) {
			next = &d
		} else {
			delete(s.due, name)
		}
	}
	fns := make([]func(context.Context), 0, len(s.subs[name]))
	for _, fn := range s.subs[name] {
		fns = append(fns, fn)
	}
	s.mu.Unlock()
	for _, fn := range fns {
		fn(ctx)
	}
	return false, next, nil
}

func (s *scheduler) Schedule(name string, due time.Time) {
	s.mu.Lock()
	if s.done {
		s.mu.Unlock()
		return
	}
	// An earlier future deadline wins. One already reached has fired (or is
	// about to); it is replaced so the new deadline survives its drain.
	if cur, ok := s.due[name]; ok && !due.Before(cur) && cur.After(s.clock.Now()) {
		s.mu.Unlock()
		return
	}
	s.due[name] = due
	s.mu.Unlock()
	s.w.Schedule(name, due)
}

func (s *scheduler) Wake(name string) { s.w.Wake(name) }

type afterCommitter interface{ afterCommit(func()) }

func (s *scheduler) WakeAfterCommit(tx Tx, name string) {
	if ac, ok := tx.(afterCommitter); ok {
		ac.afterCommit(func() { s.Wake(name) })
		return
	}
	s.Wake(name)
}

func (s *scheduler) Subscribe(name string, fn func(context.Context)) func() {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.subs[name]
	if m == nil {
		m = map[int]func(context.Context){}
		s.subs[name] = m
	}
	id := s.next
	s.next++
	m[id] = fn
	return func() {
		s.mu.Lock()
		delete(m, id)
		s.mu.Unlock()
	}
}

func (s *scheduler) close() {
	s.mu.Lock()
	s.done = true
	s.mu.Unlock()
	s.w.Stop()
}
