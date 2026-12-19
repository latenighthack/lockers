package sched

import (
	"sync"
	"time"
)

// Timer is a one-shot timer. Its method set equals lockers.Timer.
type Timer interface{ Stop() bool }

// Clock abstracts time. Its method set equals lockers.Clock except that
// AfterFunc returns sched.Timer; lockers adapts one to the other.
type Clock interface {
	Now() time.Time
	AfterFunc(d time.Duration, f func()) Timer
}

// SystemClock is the real-time Clock.
type SystemClock struct{}

func (SystemClock) Now() time.Time { return time.Now() }

func (SystemClock) AfterFunc(d time.Duration, f func()) Timer { return time.AfterFunc(d, f) }

// FakeClock is a deterministic, manually advanced Clock. Timers fire only
// inside Advance/AdvanceTo, in due order (ties in arming order), on the
// calling goroutine, with no clock lock held, so callbacks may arm or stop
// timers. lockerstest.FakeClock is a thin wrapper around this type.
type FakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
	armed  int
	fired  int
}

type fakeTimer struct {
	c       *FakeClock
	due     time.Time
	f       func()
	stopped bool
	fired   bool
}

// NewFakeClock returns a fake clock reading start.
func NewFakeClock(start time.Time) *FakeClock { return &FakeClock{now: start} }

func (c *FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *FakeClock) AfterFunc(d time.Duration, f func()) Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTimer{c: c, due: c.now.Add(d), f: f}
	c.timers = append(c.timers, t)
	c.armed++
	return t
}

// AbsoluteClock is implemented by clocks that can arm a timer at an
// absolute time. A due time already reached fires promptly.
type AbsoluteClock interface {
	AfterFuncAt(due time.Time, f func()) Timer
}

// AfterFuncAt arms a timer at due. A due time not after the current fake
// time fires at once on its own goroutine (as time.AfterFunc does for a
// non-positive delay); a later one fires inside Advance.
func (c *FakeClock) AfterFuncAt(due time.Time, f func()) Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTimer{c: c, due: due, f: f}
	c.armed++
	if !due.After(c.now) {
		t.fired = true
		c.fired++
		go f()
		return t
	}
	c.timers = append(c.timers, t)
	return t
}

// Pending reports armed, unfired, unstopped timers (idle-silence assertions).
func (c *FakeClock) Pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, t := range c.timers {
		if !t.stopped && !t.fired {
			n++
		}
	}
	return n
}

// Armed reports how many timers were ever armed; Fired how many fired.
func (c *FakeClock) Armed() int { c.mu.Lock(); defer c.mu.Unlock(); return c.armed }
func (c *FakeClock) Fired() int { c.mu.Lock(); defer c.mu.Unlock(); return c.fired }

// NextDeadline is the earliest pending timer's due time.
func (c *FakeClock) NextDeadline() (time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var best time.Time
	ok := false
	for _, t := range c.timers {
		if !t.stopped && !t.fired && (!ok || t.due.Before(best)) {
			best, ok = t.due, true
		}
	}
	return best, ok
}

// Advance moves time forward by d, firing due timers in order.
func (c *FakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	target := c.now.Add(d)
	c.mu.Unlock()
	c.AdvanceTo(target)
}

// AdvanceTo moves time to target (never backwards), firing due timers.
func (c *FakeClock) AdvanceTo(target time.Time) {
	for {
		c.mu.Lock()
		var next *fakeTimer
		live := c.timers[:0]
		for _, t := range c.timers {
			if t.stopped || t.fired {
				continue
			}
			live = append(live, t)
			if !t.due.After(target) && (next == nil || t.due.Before(next.due)) {
				next = t
			}
		}
		for i := len(live); i < len(c.timers); i++ {
			c.timers[i] = nil
		}
		c.timers = live
		if next == nil {
			if target.After(c.now) {
				c.now = target
			}
			c.mu.Unlock()
			return
		}
		next.fired = true
		c.fired++
		if next.due.After(c.now) {
			c.now = next.due
		}
		c.mu.Unlock()
		next.f()
	}
}

func (t *fakeTimer) Stop() bool {
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	was := !t.stopped && !t.fired
	t.stopped = true
	return was
}
