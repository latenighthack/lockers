// Package sched drives durable work with zero periodic discovery.
//
// A Worker owns a set of partitions. Each partition is drained by a Drainer
// in bounded batches until it reports no immediately runnable work, then
// sleeps. A sleeping partition holds at most one one-shot timer, armed for
// the earliest durable due time the Drainer reported (retries, abandoned
// claim expiry, retention expiry) or an explicit Schedule hint. With no
// pending work nothing is armed and nothing runs: no recurring query, no
// fallback poll, no maintenance sweep.
//
// Wake protocol (see docs/go/SCHEDULING.md):
//
//  1. Every wake bumps the partition's wake generation under the worker lock.
//  2. Before a drain the executor records the generation ("register before
//     drain"). A wake that lands at any point after that — during the
//     drain's queries, between the final empty query and the sleep
//     transition — changes the generation.
//  3. The sleep transition rechecks the generation under the same lock that
//     Wake takes. A mismatch re-queues the partition instead of sleeping,
//     so no wake is lost to the query/sleep race.
//  4. Schedule only ever moves a sleeping partition's timer earlier; at the
//     sleep transition the timer is set to exactly min(Drainer nextDue,
//     hints received since the drain started), and disarmed when both are
//     absent.
package sched

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Drainer processes durable work for one partition.
//
// Drain handles at most budget items. It returns more=true when it stopped
// early (the partition is re-queued behind other ready partitions, which is
// the yield between batches). With more=false, nextDue is the earliest
// durable due time of remaining work — retry not_before, abandoned claim
// lease expiry, retention expiry — or nil when the partition is empty. A
// nextDue at or before now means "runnable now" and re-queues the partition.
// Drain must be idempotent with respect to durable state: the supervisor
// re-runs it after failures and on recovery.
type Drainer interface {
	Drain(ctx context.Context, partition string, budget int) (more bool, nextDue *time.Time, err error)
}

// DrainFunc adapts a function to Drainer.
type DrainFunc func(ctx context.Context, partition string, budget int) (bool, *time.Time, error)

func (f DrainFunc) Drain(ctx context.Context, partition string, budget int) (bool, *time.Time, error) {
	return f(ctx, partition, budget)
}

// Router dispatches partitions to drainers by exact name, else Default.
type Router struct {
	Routes  map[string]Drainer
	Default Drainer
}

func (r Router) Drain(ctx context.Context, partition string, budget int) (bool, *time.Time, error) {
	if d, ok := r.Routes[partition]; ok {
		return d.Drain(ctx, partition, budget)
	}
	if r.Default == nil {
		return false, nil, nil
	}
	return r.Default.Drain(ctx, partition, budget)
}

// Hooks are test seams. They run without the worker lock held, on the
// executor goroutine, and may call any Worker method.
type Hooks struct {
	// BeforeDrain runs after the wake generation was captured.
	BeforeDrain func(partition string)
	// BeforeSleep runs after a Drain returned more=false without error,
	// i.e. between the final (empty) query and the sleep transition.
	BeforeSleep func(partition string)
	// Slept runs after the partition went to sleep; armed is the timer due
	// time (nil: no timer).
	Slept func(partition string, armed *time.Time)
}

// Config configures a Worker.
type Config struct {
	Clock   Clock
	Drainer Drainer
	// Budget is passed to every Drain call (default 128).
	Budget int
	// Concurrency bounds concurrently draining partitions (default 4). A
	// partition is never drained concurrently with itself.
	Concurrency int
	// AutoAssign makes Wake/Schedule assign unknown partitions (single
	// process, in-process wakes). Otherwise only Assign'ed partitions run and
	// wakes for others are dropped (they belong to another owner).
	AutoAssign bool
	// BackoffMin/BackoffMax bound supervised retry after a failed drain or a
	// failed worker (defaults 100ms / 30s). These one-shot timers exist only
	// while something is failing.
	BackoffMin, BackoffMax time.Duration
	// OnError observes drain failures (partition "" = worker failure).
	OnError func(partition string, err error)
	// OnWake observes why the worker was woken (see the Wake* cause
	// constants). It is called with the worker lock held, once per wake
	// event (not per partition), so it must be cheap and must not call back
	// into the Worker. Nil = not observed.
	OnWake func(cause string)
	Hooks  Hooks
}

// Wake causes reported to Config.OnWake. They are a bounded set and never
// carry partition names.
const (
	WakeCauseWake     = "wake"     // Wake: a writer committed runnable work
	WakeCauseHint     = "hint"     // WakeHint: a Postgres notification
	WakeCauseTimer    = "timer"    // a due timer fired
	WakeCauseSchedule = "schedule" // Schedule: a deadline was recorded
	WakeCauseRecover  = "recover"  // RecoverAll: startup, listener ready, overflow
	WakeCauseAssign   = "assign"   // Assign: ownership acquired
	WakeCauseBackoff  = "backoff"  // supervised retry or worker restart
)

func (w *Worker) observeWake(cause string) {
	if f := w.cfg.OnWake; f != nil {
		f(cause)
	}
}

// Stats are cumulative counters.
type Stats struct {
	Wakes, Drains, TimerFires, Recoveries, Errors, Restarts, HintsDropped uint64
}

type part struct {
	name     string
	hint     string
	gen      uint64
	queued   bool
	running  bool
	released bool

	timer    Timer
	timerDue time.Time

	retry    Timer
	failures int

	hintMin time.Time
	hasHint bool
	spins   int

	// quiet is closed when the in-flight drain returns (Quiesce waiters).
	quiet chan struct{}
}

// Worker drains a partition set. See the package doc for the protocol.
type Worker struct {
	cfg Config

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu       sync.Mutex
	idle     *sync.Cond
	parts    map[string]*part
	hints    map[string]map[string]*part
	ready    []*part
	active   int // executor goroutines
	busy     int // partitions in Drain
	started  bool
	stopped  bool
	failed   bool
	restart  Timer
	restarts int

	wakes, drains, fires, recoveries, errs, restartsN, dropped atomic.Uint64
}

// New builds a stopped worker; call Start, then RecoverAll once the wake
// transport is registered (SQLite: immediately; Postgres: from the
// listener's ready callback, after LISTEN committed).
func New(cfg Config) *Worker {
	if cfg.Clock == nil {
		cfg.Clock = SystemClock{}
	}
	if cfg.Budget <= 0 {
		cfg.Budget = 128
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 4
	}
	if cfg.BackoffMin <= 0 {
		cfg.BackoffMin = 100 * time.Millisecond
	}
	if cfg.BackoffMax < cfg.BackoffMin {
		cfg.BackoffMax = 30 * time.Second
		if cfg.BackoffMax < cfg.BackoffMin {
			cfg.BackoffMax = cfg.BackoffMin
		}
	}
	w := &Worker{cfg: cfg, parts: map[string]*part{}, hints: map[string]map[string]*part{}}
	w.idle = sync.NewCond(&w.mu)
	return w
}

// Start begins executing queued partitions. Drain receives a context
// derived from ctx and cancelled by Stop.
func (w *Worker) Start(ctx context.Context) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started {
		return
	}
	w.ctx, w.cancel = context.WithCancel(ctx)
	w.started = true
	w.spawnLocked()
}

// Stop disarms every timer, drops queued work (it is durable) and waits for
// in-flight drains to return.
func (w *Worker) Stop() {
	w.mu.Lock()
	if w.stopped {
		w.mu.Unlock()
		w.wg.Wait()
		return
	}
	w.stopped = true
	for _, p := range w.parts {
		w.disarmLocked(p)
		p.queued = false
	}
	w.ready = nil
	if w.restart != nil {
		w.restart.Stop()
		w.restart = nil
	}
	cancel := w.cancel
	w.idle.Broadcast()
	w.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	w.wg.Wait()
}

// Assign adds partitions (ownership acquired) and recovers each from
// durable state.
func (w *Worker) Assign(partitions ...string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(partitions) > 0 {
		w.observeWake(WakeCauseAssign)
	}
	for _, name := range partitions {
		p := w.partLocked(name, true)
		if p != nil {
			w.wakeLocked(p)
		}
	}
}

// Release removes partitions (ownership lost). A drain in flight finishes
// but arms nothing; its timers are disarmed now.
func (w *Worker) Release(partitions ...string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, name := range partitions {
		p := w.parts[name]
		if p == nil {
			continue
		}
		p.released = true
		w.disarmLocked(p)
		if p.queued {
			p.queued = false
			w.removeReadyLocked(p)
		}
		if !p.running {
			w.forgetLocked(p)
		} // else the executor forgets it after the in-flight drain
	}
	w.broadcastIfIdleLocked()
}

// Assigned lists the assigned partitions.
func (w *Worker) Assigned() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]string, 0, len(w.parts))
	for n, p := range w.parts {
		if !p.released {
			out = append(out, n)
		}
	}
	return out
}

// Wake signals that partition may have runnable work. Wakes coalesce: any
// number of wakes during a drain cause exactly one more drain.
func (w *Worker) Wake(partition string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.observeWake(WakeCauseWake)
	if p := w.partLocked(partition, w.cfg.AutoAssign); p != nil {
		w.wakeLocked(p)
	} else {
		w.dropped.Add(1)
	}
}

// WakeHint wakes every assigned partition whose Hint equals hint (the
// opaque payload of a Postgres notification). Unknown hints are dropped:
// they belong to partitions this worker does not own.
func (w *Worker) WakeHint(hint string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.observeWake(WakeCauseHint)
	m := w.hints[hint]
	if len(m) == 0 {
		w.dropped.Add(1)
		return
	}
	for _, p := range m {
		w.wakeLocked(p)
	}
}

// Schedule records that partition has work due at due. A sleeping
// partition's timer only moves earlier; a later due never displaces an
// earlier one. During a drain the hint is kept and folded into the sleep
// transition, so a committed earlier deadline interrupts any wait.
func (w *Worker) Schedule(partition string, due time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	p := w.partLocked(partition, w.cfg.AutoAssign)
	if p == nil {
		w.dropped.Add(1)
		return
	}
	w.observeWake(WakeCauseSchedule)
	if !p.hasHint || due.Before(p.hintMin) {
		p.hintMin, p.hasHint = due, true
	}
	if w.stopped || w.failed {
		return
	}
	if p.timer == nil || due.Before(p.timerDue) {
		w.armLocked(p, due)
	}
}

// RecoverAll wakes every assigned partition so each re-reads durable state.
// Call on startup, on Postgres listener ready/reconnect, on notification
// overflow and on ownership acquisition. It is the only "discovery" there
// is, and it runs only on those events.
func (w *Worker) RecoverAll() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.recoveries.Add(1)
	w.observeWake(WakeCauseRecover)
	if w.failed {
		return // the restart recovers everything
	}
	for _, p := range w.parts {
		w.wakeLocked(p)
	}
}

// Fail tears the worker down to durable state: timers and queued wakes are
// dropped, and after a supervised backoff every assigned partition is
// recovered. Integrations call it when they cannot guarantee a wake will be
// dispatched (e.g. an after-commit hook failed).
func (w *Worker) Fail(err error) {
	w.mu.Lock()
	if w.stopped || w.failed {
		w.mu.Unlock()
		return
	}
	w.failed = true
	w.errs.Add(1)
	for _, p := range w.parts {
		w.disarmLocked(p)
		p.queued = false
		p.failures = 0
	}
	w.ready = nil
	w.restarts++
	d := w.backoff(w.restarts)
	var t Timer
	t = w.cfg.Clock.AfterFunc(d, func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.restart != t || w.stopped {
			return
		}
		w.restart = nil
		w.failed = false
		w.restartsN.Add(1)
		w.fires.Add(1)
		w.observeWake(WakeCauseBackoff)
		for _, p := range w.parts {
			w.wakeLocked(p)
		}
	})
	w.restart = t
	w.broadcastIfIdleLocked()
	w.mu.Unlock()
	if w.cfg.OnError != nil {
		w.cfg.OnError("", err)
	}
}

// Quiesce blocks until partition has no drain in flight, or ctx ends. Call
// it after Release during a graceful handoff. It is event-driven: the
// executor closes the channel it waits on when the drain returns.
func (w *Worker) Quiesce(ctx context.Context, partition string) error {
	w.mu.Lock()
	p := w.parts[partition]
	if p == nil || !p.running {
		w.mu.Unlock()
		return nil
	}
	if p.quiet == nil {
		p.quiet = make(chan struct{})
	}
	ch := p.quiet
	w.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// WaitIdle blocks until no partition is queued or draining. Timers may be
// armed. Intended for tests and orderly shutdown.
func (w *Worker) WaitIdle() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for !w.stopped && (len(w.ready) > 0 || w.busy > 0) {
		w.idle.Wait()
	}
}

// Armed reports each partition's armed due timer (excluding failure
// backoff timers).
func (w *Worker) Armed() map[string]time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := map[string]time.Time{}
	for n, p := range w.parts {
		if p.timer != nil && !p.released {
			out[n] = p.timerDue
		}
	}
	return out
}

// Stats returns the cumulative counters.
func (w *Worker) Stats() Stats {
	return Stats{Wakes: w.wakes.Load(), Drains: w.drains.Load(), TimerFires: w.fires.Load(),
		Recoveries: w.recoveries.Load(), Errors: w.errs.Load(), Restarts: w.restartsN.Load(),
		HintsDropped: w.dropped.Load()}
}

// ---- internals (w.mu held) ----

func (w *Worker) forgetLocked(p *part) {
	if w.parts[p.name] != p {
		return
	}
	delete(w.parts, p.name)
	if m := w.hints[p.hint]; m != nil {
		delete(m, p.name)
		if len(m) == 0 {
			delete(w.hints, p.hint)
		}
	}
}

func (w *Worker) partLocked(name string, create bool) *part {
	if p := w.parts[name]; p != nil {
		if p.released {
			if !create {
				return nil
			}
			p.released = false // re-acquired while the old drain is in flight
		}
		return p
	}
	if !create || w.stopped {
		return nil
	}
	p := &part{name: name, hint: Hint(name)}
	w.parts[name] = p
	m := w.hints[p.hint]
	if m == nil {
		m = map[string]*part{}
		w.hints[p.hint] = m
	}
	m[name] = p
	return p
}

func (w *Worker) wakeLocked(p *part) {
	p.gen++
	w.wakes.Add(1)
	if p.retry != nil {
		return // coalesced into the pending supervised retry
	}
	w.enqueueLocked(p)
}

func (w *Worker) enqueueLocked(p *part) {
	if p.queued || p.running || p.released || w.stopped || w.failed {
		return
	}
	p.queued = true
	w.ready = append(w.ready, p)
	w.spawnLocked()
}

func (w *Worker) spawnLocked() {
	if !w.started || w.stopped {
		return
	}
	for w.active < w.cfg.Concurrency && w.active < len(w.ready)+w.busy {
		w.active++
		w.wg.Add(1)
		go w.exec()
	}
}

func (w *Worker) removeReadyLocked(p *part) {
	for i, q := range w.ready {
		if q == p {
			w.ready = append(w.ready[:i], w.ready[i+1:]...)
			return
		}
	}
}

func (w *Worker) broadcastIfIdleLocked() {
	if len(w.ready) == 0 && w.busy == 0 {
		w.idle.Broadcast()
	}
}

func (w *Worker) disarmLocked(p *part) {
	if p.timer != nil {
		p.timer.Stop()
		p.timer = nil
	}
	if p.retry != nil {
		p.retry.Stop()
		p.retry = nil
	}
}

// armLocked replaces p's due timer with one firing at due. A superseded
// timer's callback is ignored by identity, so replacement never causes a
// spurious wake.
func (w *Worker) armLocked(p *part, due time.Time) {
	if p.timer != nil {
		p.timer.Stop()
	}
	p.timer = nil
	// A target already reached runs now: a past-due timer on a fake clock
	// would otherwise wait for the next Advance.
	if !due.After(w.cfg.Clock.Now()) {
		w.observeWake(WakeCauseTimer)
		w.wakeLocked(p)
		return
	}
	var t Timer
	fire := func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		if p.timer != t {
			return
		}
		p.timer = nil
		w.fires.Add(1)
		w.observeWake(WakeCauseTimer)
		w.wakeLocked(p)
	}
	// Arm at the absolute due time when the clock can, so a concurrent
	// clock advance between reading Now and arming cannot shift it.
	if ac, ok := w.cfg.Clock.(AbsoluteClock); ok {
		t = ac.AfterFuncAt(due, fire)
	} else {
		t = w.cfg.Clock.AfterFunc(due.Sub(w.cfg.Clock.Now()), fire)
	}
	p.timer, p.timerDue = t, due
}

func (w *Worker) armRetryLocked(p *part) {
	d := w.backoff(p.failures)
	var t Timer
	t = w.cfg.Clock.AfterFunc(d, func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		if p.retry != t {
			return
		}
		p.retry = nil
		w.fires.Add(1)
		w.observeWake(WakeCauseBackoff)
		w.enqueueLocked(p)
	})
	p.retry = t
}

func (w *Worker) backoff(n int) time.Duration {
	d := w.cfg.BackoffMin
	for i := 1; i < n && d < w.cfg.BackoffMax; i++ {
		d *= 2
	}
	return min(d, w.cfg.BackoffMax)
}

// ---- executor ----

func (w *Worker) exec() {
	defer w.wg.Done()
	w.mu.Lock()
	for {
		if len(w.ready) == 0 || w.stopped || w.failed {
			w.active--
			w.broadcastIfIdleLocked()
			w.mu.Unlock()
			return
		}
		p := w.ready[0]
		w.ready[0] = nil
		w.ready = w.ready[1:]
		p.queued = false
		p.running = true
		w.busy++
		seen := p.gen // register before drain
		p.hasHint = false
		ctx := w.ctx
		w.mu.Unlock()

		if h := w.cfg.Hooks.BeforeDrain; h != nil {
			h(p.name)
		}
		w.drains.Add(1)
		more, next, err := w.drain(ctx, p.name)
		if err == nil && !more {
			if h := w.cfg.Hooks.BeforeSleep; h != nil {
				h(p.name)
			}
		}

		w.mu.Lock()
		p.running = false
		if p.quiet != nil {
			close(p.quiet)
			p.quiet = nil
		}
		w.busy--
		post := w.settleLocked(p, seen, more, next, err)
		if post != nil {
			w.mu.Unlock()
			post()
			w.mu.Lock()
		}
		w.broadcastIfIdleLocked()
	}
}

func (w *Worker) drain(ctx context.Context, name string) (more bool, next *time.Time, err error) {
	defer func() {
		if r := recover(); r != nil {
			more, next, err = false, nil, fmt.Errorf("sched: drain %q panicked: %v", name, r)
		}
	}()
	return w.cfg.Drainer.Drain(ctx, name, w.cfg.Budget)
}

var errStopped = errors.New("sched: stopped")

// settleLocked is the sleep transition. It returns a callback to run
// without the lock (hooks, error observer).
func (w *Worker) settleLocked(p *part, seen uint64, more bool, next *time.Time, err error) func() {
	if p.released {
		w.forgetLocked(p)
		return nil // the new owner recovers from durable state
	}
	if w.stopped || w.failed {
		return nil // durable state is recovered by restart
	}
	if err != nil {
		if w.ctx.Err() != nil {
			err = errors.Join(errStopped, err)
		}
		w.errs.Add(1)
		p.failures++
		p.spins = 0
		w.armRetryLocked(p)
		if f := w.cfg.OnError; f != nil {
			return func() { f(p.name, err) }
		}
		return nil
	}
	p.failures = 0
	w.restarts = 0
	if more {
		p.spins = 0
		w.enqueueLocked(p) // yield: back of the ready queue
		return nil
	}
	if p.gen != seen {
		w.enqueueLocked(p) // a wake raced the final query: recheck
		return nil
	}
	target := next
	if p.hasHint && (target == nil || p.hintMin.Before(*target)) {
		h := p.hintMin
		target = &h
	}
	p.hasHint = false
	now := w.cfg.Clock.Now()
	if target != nil && !target.After(now) {
		// Work is due now. Re-queue, but never spin: a drainer that keeps
		// reporting past-due work without making progress gets a backoff.
		p.spins++
		if p.spins <= 3 {
			w.enqueueLocked(p)
			return nil
		}
		t := now.Add(w.cfg.BackoffMin)
		target = &t
	} else {
		p.spins = 0
	}
	if target == nil {
		if p.timer != nil {
			p.timer.Stop()
			p.timer = nil
		}
	} else if p.timer == nil || !p.timerDue.Equal(*target) {
		w.armLocked(p, *target)
	}
	if h := w.cfg.Hooks.Slept; h != nil {
		var armed *time.Time
		if p.timer != nil {
			d := p.timerDue
			armed = &d
		}
		name := p.name
		return func() { h(name, armed) }
	}
	return nil
}
