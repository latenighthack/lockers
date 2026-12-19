package sched

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// queue is a fake durable work store: per-partition items with due times.
// Every Drain is one "query" (counted).
type queue struct {
	clock   Clock
	mu      sync.Mutex
	items   map[string][]time.Time // due times, unsorted
	done    map[string]int
	queries atomic.Int64
	log     []string // partition per drain, in order
	// inDrain runs after the drain's query, before it returns.
	inDrain func(partition string)
	fail    func(partition string) error
}

func newQueue(c Clock) *queue {
	return &queue{clock: c, items: map[string][]time.Time{}, done: map[string]int{}}
}

func (q *queue) add(p string, due time.Time) {
	q.mu.Lock()
	q.items[p] = append(q.items[p], due)
	q.mu.Unlock()
}

func (q *queue) doneCount(p string) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.done[p]
}

func (q *queue) remaining(p string) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items[p])
}

func (q *queue) Drain(_ context.Context, p string, budget int) (bool, *time.Time, error) {
	q.queries.Add(1)
	if q.fail != nil {
		if err := q.fail(p); err != nil {
			return false, nil, err
		}
	}
	q.mu.Lock()
	q.log = append(q.log, p)
	now := q.clock.Now()
	var keep []time.Time
	n := 0
	for _, d := range q.items[p] {
		if n < budget && !d.After(now) {
			n++
			q.done[p]++
			continue
		}
		keep = append(keep, d)
	}
	q.items[p] = keep
	more := false
	var next *time.Time
	for _, d := range keep {
		if !d.After(now) {
			more = true
		}
		if next == nil || d.Before(*next) {
			dd := d
			next = &dd
		}
	}
	q.mu.Unlock()
	if q.inDrain != nil {
		q.inDrain(p)
	}
	if more {
		return true, nil, nil
	}
	return false, next, nil
}

func startWorker(t *testing.T, cfg Config) *Worker {
	t.Helper()
	w := New(cfg)
	w.Start(context.Background())
	t.Cleanup(w.Stop)
	return w
}

func assertSilent(t *testing.T, c *FakeClock, w *Worker) {
	t.Helper()
	w.WaitIdle()
	if n := c.Pending(); n != 0 {
		t.Fatalf("pending timers = %d, armed = %v", n, w.Armed())
	}
}

// The core race: a write commits and wakes between the drain's final empty
// query and the sleep transition. Every injection point must lead to one
// more drain that picks the item up, with no timer and no lost wake.
func TestFinalWakeInjectedBeforeSleep(t *testing.T) {
	points := []string{"BeforeDrain", "InDrainAfterQuery", "BeforeSleep", "BeforeSleepAsync", "Slept"}
	for _, point := range points {
		t.Run(point, func(t *testing.T) {
			c := NewFakeClock(t0)
			q := newQueue(c)
			var once atomic.Bool
			var w *Worker
			inject := func(p string) {
				if once.CompareAndSwap(false, true) {
					q.add(p, c.Now()) // commit...
					w.Wake(p)         // ...then wake after commit
				}
			}
			var async sync.WaitGroup
			hooks := Hooks{}
			switch point {
			case "BeforeDrain":
				hooks.BeforeDrain = inject
			case "InDrainAfterQuery":
				q.inDrain = inject
			case "BeforeSleep":
				hooks.BeforeSleep = inject
			case "BeforeSleepAsync":
				// The wake races the sleep transition from another goroutine.
				async.Add(1)
				var spawned atomic.Bool
				hooks.BeforeSleep = func(p string) {
					if spawned.CompareAndSwap(false, true) {
						go func() { defer async.Done(); runtime.Gosched(); inject(p) }()
					}
				}
			case "Slept":
				hooks.Slept = func(p string, _ *time.Time) { inject(p) }
			}
			w = startWorker(t, Config{Clock: c, Drainer: q, AutoAssign: true, Hooks: hooks})
			w.Wake("p")
			async.Wait()
			w.WaitIdle()
			if got := q.doneCount("p"); got != 1 {
				t.Fatalf("lost wake at %s: done=%d remaining=%d", point, got, q.remaining("p"))
			}
			assertSilent(t, c, w)
		})
	}
}

// Many writers commit+wake concurrently while the worker drains, with
// random scheduling noise at every hook. Nothing may be stranded.
func TestConcurrentWakesNeverStrand(t *testing.T) {
	c := NewFakeClock(t0)
	q := newQueue(c)
	jitter := func(string) {
		if rand.IntN(3) == 0 {
			runtime.Gosched()
		}
	}
	q.inDrain = jitter
	w := startWorker(t, Config{Clock: c, Drainer: q, AutoAssign: true, Budget: 3, Concurrency: 3,
		Hooks: Hooks{BeforeDrain: jitter, BeforeSleep: jitter}})
	parts := []string{"a", "b", "c", "d"}
	var wg sync.WaitGroup
	const per = 200
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range per {
				p := parts[(i+j)%len(parts)]
				q.add(p, c.Now())
				w.Wake(p)
				if j%17 == 0 {
					runtime.Gosched()
				}
			}
		}()
	}
	wg.Wait()
	w.WaitIdle()
	total := 0
	for _, p := range parts {
		if r := q.remaining(p); r != 0 {
			t.Fatalf("%s stranded %d items", p, r)
		}
		total += q.doneCount(p)
	}
	if total != 8*per {
		t.Fatalf("done %d", total)
	}
	assertSilent(t, c, w)
}

func TestWakesCoalesceDuringDrain(t *testing.T) {
	c := NewFakeClock(t0)
	q := newQueue(c)
	release := make(chan struct{})
	entered := make(chan struct{})
	var first atomic.Bool
	q.inDrain = func(string) {
		if first.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
	}
	w := startWorker(t, Config{Clock: c, Drainer: q, AutoAssign: true})
	w.Wake("p")
	<-entered
	for range 100 {
		w.Wake("p")
	}
	close(release)
	w.WaitIdle()
	if n := q.queries.Load(); n != 2 {
		t.Fatalf("100 wakes during one drain must coalesce into one more drain, got %d drains", n)
	}
}

func TestEarlierDeadlineInterruptsWait(t *testing.T) {
	c := NewFakeClock(t0)
	q := newQueue(c)
	w := startWorker(t, Config{Clock: c, Drainer: q, AutoAssign: true})
	q.add("p", t0.Add(time.Hour))
	w.Wake("p")
	w.WaitIdle()
	if d, ok := w.Armed()["p"]; !ok || !d.Equal(t0.Add(time.Hour)) {
		t.Fatalf("armed %v", w.Armed())
	}
	// A writer commits work due in 10 minutes and schedules it.
	q.add("p", t0.Add(10*time.Minute))
	w.Schedule("p", t0.Add(10*time.Minute))
	if c.Pending() != 1 {
		t.Fatalf("pending %d: the earlier deadline must replace, not stack", c.Pending())
	}
	c.Advance(10 * time.Minute)
	w.WaitIdle()
	if q.doneCount("p") != 1 {
		t.Fatal("earlier deadline did not interrupt the wait")
	}
	if d := w.Armed()["p"]; !d.Equal(t0.Add(time.Hour)) {
		t.Fatalf("must re-arm for remaining work at 1h, got %v", d)
	}
	// A later hint never displaces the earlier armed one.
	w.Schedule("p", t0.Add(5*time.Hour))
	if d := w.Armed()["p"]; !d.Equal(t0.Add(time.Hour)) {
		t.Fatalf("later hint displaced: %v", d)
	}
	c.Advance(50 * time.Minute)
	w.WaitIdle()
	if q.doneCount("p") != 2 {
		t.Fatal("1h work not run")
	}
	assertSilent(t, c, w)
}

// A deadline committed while a drain is running (after its final query)
// survives the sleep transition.
func TestScheduleDuringDrainSurvivesSleep(t *testing.T) {
	c := NewFakeClock(t0)
	q := newQueue(c)
	var once atomic.Bool
	var w *Worker
	q.inDrain = func(p string) {
		if once.CompareAndSwap(false, true) {
			q.add(p, t0.Add(time.Minute))
			w.Schedule(p, t0.Add(time.Minute))
		}
	}
	w = startWorker(t, Config{Clock: c, Drainer: q, AutoAssign: true})
	w.Wake("p")
	w.WaitIdle()
	if c.Pending() != 1 {
		t.Fatalf("pending %d", c.Pending())
	}
	c.Advance(time.Minute)
	w.WaitIdle()
	if q.doneCount("p") != 1 {
		t.Fatal("deadline lost across sleep transition")
	}
	assertSilent(t, c, w)
}

// Work drained early (woken by a write) must not leave its old timer armed.
func TestNoTimerForEmptyQueue(t *testing.T) {
	c := NewFakeClock(t0)
	q := newQueue(c)
	w := startWorker(t, Config{Clock: c, Drainer: q, AutoAssign: true})
	w.Schedule("p", t0.Add(time.Hour)) // hint for work that ...
	w.WaitIdle()
	if c.Pending() != 1 {
		t.Fatal("hint must arm")
	}
	w.Wake("p") // ... a drain finds already gone
	assertSilent(t, c, w)
	before := c.Fired()
	c.Advance(2 * time.Hour)
	if c.Fired() != before || q.queries.Load() != 1 {
		t.Fatalf("stale timer fired: fired %d→%d queries %d", before, c.Fired(), q.queries.Load())
	}
}

func TestSupervisorRetriesFailedDrain(t *testing.T) {
	c := NewFakeClock(t0)
	q := newQueue(c)
	var fails atomic.Int32
	fails.Store(3)
	q.fail = func(string) error {
		if fails.Add(-1) >= 0 {
			return errors.New("db down")
		}
		return nil
	}
	var observed atomic.Int32
	w := startWorker(t, Config{Clock: c, Drainer: q, AutoAssign: true, BackoffMin: time.Second, BackoffMax: 4 * time.Second,
		OnError: func(string, error) { observed.Add(1) }})
	q.add("p", t0)
	w.Wake("p")
	for i, d := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second} {
		w.WaitIdle()
		if c.Pending() != 1 {
			t.Fatalf("attempt %d: want one backoff timer, got %d", i, c.Pending())
		}
		w.Wake("p") // wakes coalesce into the pending retry
		w.WaitIdle()
		if got := q.queries.Load(); got != int64(i+1) {
			t.Fatalf("wake during backoff drained early: %d", got)
		}
		c.Advance(d)
	}
	w.WaitIdle()
	if q.doneCount("p") != 1 || observed.Load() != 3 || w.Stats().Errors != 3 {
		t.Fatalf("done=%d observed=%d", q.doneCount("p"), observed.Load())
	}
	assertSilent(t, c, w)
}

func TestPanicIsSupervised(t *testing.T) {
	c := NewFakeClock(t0)
	var n atomic.Int32
	w := startWorker(t, Config{Clock: c, AutoAssign: true, BackoffMin: time.Second,
		Drainer: DrainFunc(func(context.Context, string, int) (bool, *time.Time, error) {
			if n.Add(1) == 1 {
				panic("boom")
			}
			return false, nil, nil
		})})
	w.Wake("p")
	w.WaitIdle()
	c.Advance(time.Second)
	w.WaitIdle()
	if n.Load() != 2 {
		t.Fatalf("drains %d", n.Load())
	}
	assertSilent(t, c, w)
}

// Fail drops in-memory state (timers, queued wakes); the supervisor restarts
// and recovers every partition from durable state.
func TestFailRestartsFromDurableState(t *testing.T) {
	c := NewFakeClock(t0)
	q := newQueue(c)
	w := startWorker(t, Config{Clock: c, Drainer: q, AutoAssign: true, BackoffMin: time.Second})
	w.Assign("a", "b")
	w.WaitIdle()
	q.add("b", t0.Add(time.Hour))
	w.Schedule("b", t0.Add(time.Hour))
	w.Fail(errors.New("after-commit dispatch failed"))
	q.add("a", t0) // committed while failed; its wake is lost
	w.Wake("a")
	w.WaitIdle()
	if q.doneCount("a") != 0 {
		t.Fatal("failed worker must not drain")
	}
	if c.Pending() != 1 {
		t.Fatalf("only the restart timer may be armed, got %d", c.Pending())
	}
	c.Advance(time.Second)
	w.WaitIdle()
	if q.doneCount("a") != 1 || w.Stats().Restarts != 1 {
		t.Fatal("restart did not recover a")
	}
	if d := w.Armed()["b"]; !d.Equal(t0.Add(time.Hour)) {
		t.Fatalf("restart did not re-arm b from durable state: %v", w.Armed())
	}
	c.Advance(time.Hour)
	assertSilent(t, c, w)
	if q.doneCount("b") != 1 {
		t.Fatal("b not run")
	}
}

// SQLite: the process dies between commit and wake. Recovery on restart
// comes from durable state, not from a later write.
func TestCrashBetweenCommitAndWakeRecoveredOnRestart(t *testing.T) {
	c := NewFakeClock(t0)
	q := newQueue(c)
	q.add("p", t0)                  // committed ...
	q.add("p", t0.Add(time.Minute)) // ... and a retry persisted with a due time
	w := startWorker(t, Config{Clock: c, Drainer: q})
	w.Assign("p") // startup: owner acquisition recovers
	w.WaitIdle()
	if q.doneCount("p") != 1 || !w.Armed()["p"].Equal(t0.Add(time.Minute)) {
		t.Fatalf("done=%d armed=%v", q.doneCount("p"), w.Armed())
	}
	c.Advance(time.Minute)
	assertSilent(t, c, w)
	if q.doneCount("p") != 2 {
		t.Fatal("retry not run")
	}
}

// Postgres: a notification is lost (listener dropped, overflow). Recovery
// must come from the reconnect/overflow callback, never the next write.
func TestDroppedHintRecoveredByListenerReady(t *testing.T) {
	c := NewFakeClock(t0)
	q := newQueue(c)
	w := startWorker(t, Config{Clock: c, Drainer: q})
	w.Assign("room-1", "room-2")
	w.WaitIdle()
	var sink WakeSink = w
	q.add("room-2", t0) // remote commit; its NOTIFY is dropped
	w.WaitIdle()
	if q.doneCount("room-2") != 0 {
		t.Fatal("nothing should have woken")
	}
	sink.RecoverAll() // listener reconnected and re-LISTENed (or overflow)
	w.WaitIdle()
	if q.doneCount("room-2") != 1 {
		t.Fatal("ready/overflow callback did not recover")
	}
	// Normal path: hints route to owned partitions only.
	q.add("room-1", t0)
	sink.WakeHint(Hint("room-1"))
	sink.WakeHint(Hint("someone-elses-room"))
	w.WaitIdle()
	if q.doneCount("room-1") != 1 || w.Stats().HintsDropped != 1 {
		t.Fatalf("hint routing: done=%d dropped=%d", q.doneCount("room-1"), w.Stats().HintsDropped)
	}
	assertSilent(t, c, w)
}

func TestReleaseDisarmsAndReassignRecovers(t *testing.T) {
	c := NewFakeClock(t0)
	q := newQueue(c)
	w := startWorker(t, Config{Clock: c, Drainer: q})
	q.add("p", t0.Add(time.Hour))
	w.Assign("p")
	w.WaitIdle()
	if c.Pending() != 1 {
		t.Fatal("armed for owned work")
	}
	w.Release("p")
	if c.Pending() != 0 {
		t.Fatal("release must disarm")
	}
	w.Wake("p")
	c.Advance(2 * time.Hour)
	w.WaitIdle()
	if q.doneCount("p") != 0 {
		t.Fatal("released partition ran")
	}
	w.Assign("p") // ownership re-acquired: recover; abandoned work is overdue
	w.WaitIdle()
	if q.doneCount("p") != 1 {
		t.Fatal("not recovered on acquisition")
	}
	assertSilent(t, c, w)
}

// With one executor, a partition with a long backlog yields after each
// bounded batch so a small partition finishes promptly.
func TestFairnessAcrossPartitions(t *testing.T) {
	c := NewFakeClock(t0)
	q := newQueue(c)
	for range 1000 {
		q.add("big", t0)
	}
	for range 5 {
		q.add("small", t0)
	}
	gate := make(chan struct{})
	var first atomic.Bool
	w := startWorker(t, Config{Clock: c, Drainer: q, Concurrency: 1, Budget: 10, AutoAssign: true,
		Hooks: Hooks{BeforeDrain: func(string) {
			if first.CompareAndSwap(false, true) {
				<-gate
			}
		}}})
	w.Wake("big")
	w.Wake("small")
	close(gate)
	w.WaitIdle()
	q.mu.Lock()
	log := slices.Clone(q.log)
	q.mu.Unlock()
	idx := slices.Index(log, "small")
	if idx < 0 || idx > 2 {
		t.Fatalf("small partition starved: first drained at batch %d", idx)
	}
	if q.doneCount("big") != 1000 || q.doneCount("small") != 5 {
		t.Fatal("incomplete")
	}
	// Round robin: the queue alternates while both have work.
	if log[0] != "big" || log[1] != "small" {
		t.Fatalf("order %v", log[:4])
	}
	assertSilent(t, c, w)
}

func TestFakeClockOrdering(t *testing.T) {
	c := NewFakeClock(t0)
	var got []string
	c.AfterFunc(2*time.Second, func() { got = append(got, "b") })
	c.AfterFunc(time.Second, func() {
		got = append(got, "a")
		c.AfterFunc(500*time.Millisecond, func() { got = append(got, "a2") })
	})
	s := c.AfterFunc(time.Second, func() { got = append(got, "x") })
	s.Stop()
	c.Advance(3 * time.Second)
	if fmt.Sprint(got) != "[a a2 b]" || !c.Now().Equal(t0.Add(3*time.Second)) || c.Pending() != 0 {
		t.Fatalf("%v %v", got, c.Now())
	}
}

// Quiesce (graceful handoff) waits for the partition's in-flight drain on a
// channel the executor closes when the drain returns, bounded by ctx.
func TestQuiesceWaitsForInFlightDrain(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	w := New(Config{Clock: NewFakeClock(time.Unix(0, 0)), Drainer: DrainFunc(func(ctx context.Context, p string, _ int) (bool, *time.Time, error) {
		close(entered)
		<-release
		return false, nil, nil
	})})
	w.Start(context.Background())
	defer w.Stop()
	if err := w.Quiesce(context.Background(), "p"); err != nil {
		t.Fatal("idle unknown partition must not wait")
	}
	w.Assign("p")
	<-entered
	w.Release("p")
	short, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := w.Quiesce(short, "p"); err == nil {
		t.Fatal("quiesce returned while the drain was in flight")
	}
	done := make(chan error, 1)
	go func() { done <- w.Quiesce(context.Background(), "p") }()
	select {
	case <-done:
		t.Fatal("quiesce returned early")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("quiesce never returned")
	}
}
