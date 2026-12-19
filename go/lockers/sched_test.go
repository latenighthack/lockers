package lockers_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/latenighthack/lockers/go/lockerstest"
)

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// The extension expiry pattern (Social invites/uploads/challenges): the
// subscriber handles what is due and schedules the next deadline itself.
func TestSchedulerSubscriberReschedulesNextDeadline(t *testing.T) {
	p := &probe{name: "p"}
	s := lockerstest.Start(t, lockerstest.WithExtension(p))
	deadlines := []time.Duration{time.Hour, 3 * time.Hour}
	start := s.Clock.Now()
	var runs atomic.Int32
	p.deps.Wake.Subscribe("invites", func(context.Context) {
		n := runs.Add(1)
		if int(n) < len(deadlines) {
			p.deps.Wake.Schedule("invites", start.Add(deadlines[n]))
		}
	})
	p.deps.Wake.Schedule("invites", start.Add(deadlines[0]))
	s.Clock.Advance(time.Hour)
	eventually(t, "first run", func() bool { return runs.Load() == 1 })
	eventually(t, "re-armed", func() bool { return s.Clock.Pending() == 1 })
	s.Clock.Advance(2 * time.Hour)
	eventually(t, "second run", func() bool { return runs.Load() == 2 })
	eventually(t, "disarmed", func() bool { return s.Clock.Pending() == 0 })
}

// A later deadline scheduled after an earlier one fired (but before its run
// consumed it) must not be lost.
func TestSchedulerDeadlineAfterFireSurvives(t *testing.T) {
	p := &probe{name: "p"}
	s := lockerstest.Start(t, lockerstest.WithExtension(p))
	var runs atomic.Int32
	block := make(chan struct{})
	p.deps.Wake.Subscribe("x", func(context.Context) {
		if runs.Add(1) == 1 {
			<-block
		}
	})
	now := s.Clock.Now()
	p.deps.Wake.Schedule("x", now.Add(time.Minute))
	s.Clock.Advance(time.Minute)
	eventually(t, "first run", func() bool { return runs.Load() == 1 })
	p.deps.Wake.Schedule("x", now.Add(time.Hour))
	close(block)
	eventually(t, "re-armed", func() bool { return s.Clock.Pending() == 1 })
	s.Clock.Advance(time.Hour)
	eventually(t, "second run", func() bool { return runs.Load() == 2 })
	eventually(t, "disarmed", func() bool { return s.Clock.Pending() == 0 })
}

func TestSchedulerIdleHostIsSilent(t *testing.T) {
	p := &probe{name: "p"}
	s := lockerstest.Start(t, lockerstest.WithExtension(p))
	var runs atomic.Int32
	p.deps.Wake.Subscribe("x", func(context.Context) { runs.Add(1) })
	for range 24 {
		s.Clock.Advance(time.Hour)
	}
	time.Sleep(20 * time.Millisecond)
	if runs.Load() != 0 || s.Clock.Pending() != 0 || s.Clock.Fired() != 0 {
		t.Fatalf("idle host did work: runs=%d pending=%d fired=%d", runs.Load(), s.Clock.Pending(), s.Clock.Fired())
	}
}

func TestSchedulerWakesCoalesceWhileRunning(t *testing.T) {
	p := &probe{name: "p"}
	_ = lockerstest.Start(t, lockerstest.WithExtension(p))
	var runs atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	p.deps.Wake.Subscribe("x", func(context.Context) {
		if runs.Add(1) == 1 {
			close(entered)
			<-release
		}
	})
	p.deps.Wake.Wake("x")
	<-entered
	for range 50 {
		p.deps.Wake.Wake("x")
	}
	close(release)
	eventually(t, "rerun", func() bool { return runs.Load() == 2 })
	time.Sleep(20 * time.Millisecond)
	if runs.Load() != 2 {
		t.Fatalf("runs=%d, want exactly one coalesced rerun", runs.Load())
	}
}
