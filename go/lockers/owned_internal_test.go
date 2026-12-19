package lockers

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/sqlite"
)

// The owned scheduler runs a name only while its ext shard is held: the
// acquisition runs fn once as recovery, timers exist only on the owner, and
// losing the shard cancels them. On a non-owner every call is a hint, never
// a local run.
func TestOwnedSchedulerRunsOnlyOnOwner(t *testing.T) {
	ctx := context.Background()
	st, err := sqlite.Open(ctx, sqlite.Config{Memory: true}, store.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	clock := fakeClock{sched.NewFakeClock(time.Unix(1_700_000_000, 0))}
	o := newOwnedScheduler(ctx, clock, noopMetrics{}, st)
	defer o.close()
	st.SetOnCommit(func(ps []string) {
		for _, p := range ps {
			o.WakeHint(sched.Hint(p))
		}
	})
	const name = "invites/expiry"
	shard := extShardOf(name)
	var runs atomic.Int32
	o.Subscribe(name, func(context.Context) { runs.Add(1) })

	// Not the owner: nothing runs, nothing is armed.
	o.Wake(name)
	o.Schedule(name, clock.Now().Add(time.Minute))
	o.s.w.WaitIdle()
	if runs.Load() != 0 || len(o.s.w.Armed()) != 0 {
		t.Fatalf("non-owner ran %d times, armed %v", runs.Load(), o.s.w.Armed())
	}
	// Acquired: one recovery run.
	o.assign(shard)
	o.s.w.WaitIdle()
	if runs.Load() != 1 {
		t.Fatalf("recovery runs = %d, want 1", runs.Load())
	}
	// Owner: Schedule arms; WakeAfterCommit wakes through the commit hint.
	o.Schedule(name, clock.Now().Add(time.Minute))
	if _, ok := o.s.w.Armed()[name]; !ok {
		t.Fatal("owner did not arm")
	}
	db := &hostDB{st: st, dialect: DialectSQLite}
	if err := db.InTx(ctx, func(tx Tx) error { o.WakeAfterCommit(tx, name); return nil }); err != nil {
		t.Fatal(err)
	}
	o.s.w.WaitIdle()
	if runs.Load() != 2 {
		t.Fatalf("runs after WakeAfterCommit = %d, want 2", runs.Load())
	}
	// Lost: the timer is cancelled and the deadline never fires here.
	o.release(shard)
	if len(o.s.w.Armed()) != 0 {
		t.Fatalf("timer survived release: %v", o.s.w.Armed())
	}
	clock.Advance(2 * time.Minute)
	o.s.w.WaitIdle()
	if runs.Load() != 2 {
		t.Fatalf("released name ran (%d)", runs.Load())
	}
	// A subscription made while the shard is held recovers at once.
	o.assign(shard)
	o.s.w.WaitIdle()
	o.Subscribe("invites/other", func(context.Context) {})
	if extShardOf("invites/other") == shard {
		o.s.w.WaitIdle()
		if got := o.running(); len(got) != 2 {
			t.Fatalf("running %v", got)
		}
	}
}
