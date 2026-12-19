package lockers

import (
	"context"
	"sync"
	"time"
)

// scheduler implements WorkScheduler: one-shot timers per partition and
// coalesced callbacks. It never wakes without a reason.
type scheduler struct {
	clock Clock
	ctx   context.Context

	mu    sync.Mutex
	parts map[string]*partition
	done  bool
}

type partition struct {
	subs    map[int]func(context.Context)
	nextID  int
	timer   Timer
	due     time.Time
	running bool
	pending bool
}

func newScheduler(ctx context.Context, clock Clock) *scheduler {
	return &scheduler{clock: clock, ctx: ctx, parts: map[string]*partition{}}
}

func (s *scheduler) part(name string) *partition {
	p := s.parts[name]
	if p == nil {
		p = &partition{subs: map[int]func(context.Context){}}
		s.parts[name] = p
	}
	return p
}

func (s *scheduler) Schedule(name string, due time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return
	}
	p := s.part(name)
	if p.timer != nil && !p.due.After(due) {
		return // an earlier deadline is already armed
	}
	if p.timer != nil {
		p.timer.Stop()
	}
	p.due = due
	d := due.Sub(s.clock.Now())
	if d < 0 {
		d = 0
	}
	var t Timer
	t = s.clock.AfterFunc(d, func() {
		s.mu.Lock()
		if p.timer == t {
			p.timer = nil
		}
		s.mu.Unlock()
		s.Wake(name)
	})
	p.timer = t
}

func (s *scheduler) Wake(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return
	}
	p := s.part(name)
	if p.running {
		p.pending = true
		return
	}
	if len(p.subs) == 0 {
		return
	}
	p.running = true
	go s.run(p)
}

func (s *scheduler) run(p *partition) {
	for {
		s.mu.Lock()
		p.pending = false
		fns := make([]func(context.Context), 0, len(p.subs))
		for _, fn := range p.subs {
			fns = append(fns, fn)
		}
		s.mu.Unlock()
		for _, fn := range fns {
			fn(s.ctx)
		}
		s.mu.Lock()
		if !p.pending || s.done {
			p.running = false
			s.mu.Unlock()
			return
		}
		s.mu.Unlock()
	}
}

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
	p := s.part(name)
	id := p.nextID
	p.nextID++
	p.subs[id] = fn
	return func() {
		s.mu.Lock()
		delete(p.subs, id)
		s.mu.Unlock()
	}
}

func (s *scheduler) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.done = true
	for _, p := range s.parts {
		if p.timer != nil {
			p.timer.Stop()
			p.timer = nil
		}
	}
}
