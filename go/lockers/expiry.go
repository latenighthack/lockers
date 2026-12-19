package lockers

import (
	"context"
	"time"

	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/sqlstore"
)

// expiryGranularity rounds retention timers up so expiries close together
// (proofs issued in a burst, receipts of one delivery) prune in one run.
const expiryGranularity = time.Minute

// expiryRunner owns sched.ExpiryPartition: retention of used proofs, write
// outcomes, inbox receipts, snapshot leases and pages, and settled work kept
// for dedup (completed push work, discarded parked work). It replaces a
// daily cleanup loop: Assign at startup drains once and arms the timer from
// NextExpiry only if expiring rows exist; each commit that writes an
// expiring row moves the timer earlier (never later) without a query; a
// drain prunes what is due and re-arms from NextExpiry, or disarms when
// nothing expires any more.
type expiryRunner struct {
	w *sched.Worker
}

func startExpiry(ctx context.Context, st *sqlstore.Store, clock Clock, m Metrics) *expiryRunner {
	c := schedClock{clock}
	w := sched.New(sched.Config{
		Clock:       c,
		Drainer:     &sched.ExpiryDrainer{Store: st, Clock: c, Granularity: expiryGranularity},
		Budget:      1024,
		Concurrency: 1,
		OnWake:      sched.WakeCounter(m, "expiry"),
		OnError: func(string, error) {
			m.Inc("lockers.expiry.errors")
		},
	})
	w.Start(ctx)
	e := &expiryRunner{w: w}
	st.SetOnExpiry(e.schedule)
	w.Assign(sched.ExpiryPartition)
	return e
}

// schedule moves the expiry timer to at (rounded up to the granularity) if
// that is earlier than the armed one.
func (e *expiryRunner) schedule(at store.UnixMillis) {
	t := time.UnixMilli(int64(at))
	if r := t.Truncate(expiryGranularity); r.Before(t) {
		t = r.Add(expiryGranularity)
	}
	e.w.Schedule(sched.ExpiryPartition, t)
}

func (e *expiryRunner) stop() { e.w.Stop() }
