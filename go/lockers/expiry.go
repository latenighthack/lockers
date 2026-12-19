package lockers

import (
	"context"
	"sync"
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
//
// In a cluster sched.ExpiryPartition is an owned partition with a single
// owner: only that node prunes. Every node's commits still report expiring
// rows; a non-owner keeps one local forward timer at the earliest such
// expiry (rounded to the granularity) and, when it fires, sends one
// ExpiryPartition NOTIFY hint, which wakes the owner's drain; that drain
// re-arms the owner from NextExpiry, which covers every node's rows. So a
// non-owner never queries and sends at most one hint per granular instant.
type expiryRunner struct {
	w     *sched.Worker
	st    *sqlstore.Store
	clock Clock

	clustered bool
	mu        sync.Mutex
	owned     bool
	fwd       sched.Timer
	fwdGen    uint64
	fwdAt     time.Time
	stopped   bool
}

func startExpiry(ctx context.Context, st *sqlstore.Store, clock Clock, m Metrics, clustered bool) *expiryRunner {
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
	e := &expiryRunner{w: w, st: st, clock: clock, clustered: clustered}
	st.SetOnExpiry(e.schedule)
	if !clustered {
		e.owned = true
		w.Assign(sched.ExpiryPartition)
	}
	return e
}

func roundExpiry(at store.UnixMillis) time.Time {
	t := time.UnixMilli(int64(at))
	if r := t.Truncate(expiryGranularity); r.Before(t) {
		t = r.Add(expiryGranularity)
	}
	return t
}

// schedule moves the expiry timer to at (rounded up to the granularity) if
// that is earlier than the armed one. On a cluster non-owner it moves the
// forward timer instead.
func (e *expiryRunner) schedule(at store.UnixMillis) {
	t := roundExpiry(at)
	e.mu.Lock()
	if e.owned || e.stopped {
		e.mu.Unlock()
		if !e.stopped {
			e.w.Schedule(sched.ExpiryPartition, t)
		}
		return
	}
	if e.fwd != nil && !t.Before(e.fwdAt) {
		e.mu.Unlock()
		return
	}
	if e.fwd != nil {
		e.fwd.Stop()
	}
	e.fwdGen++
	gen := e.fwdGen
	e.fwd = schedClock{e.clock}.AfterFuncAt(t, func() { e.forward(gen) })
	e.fwdAt = t
	e.mu.Unlock()
}

// forward sends the owner one wake hint for the expiry partition.
func (e *expiryRunner) forward(gen uint64) {
	e.mu.Lock()
	if e.fwdGen != gen || e.fwd == nil || e.stopped {
		e.mu.Unlock()
		return
	}
	e.fwd = nil
	e.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = e.st.Notify(ctx, sched.ExpiryPartition)
}

// assign makes this node the expiry owner (cluster ownership acquired): the
// drain recovers from NextExpiry, so a pending forward timer is redundant.
func (e *expiryRunner) assign() {
	e.mu.Lock()
	e.owned = true
	if e.fwd != nil {
		e.fwd.Stop()
		e.fwd = nil
	}
	e.mu.Unlock()
	e.w.Assign(sched.ExpiryPartition)
}

// release disarms the owner's timer (ownership lost or handed off).
func (e *expiryRunner) release() {
	e.mu.Lock()
	e.owned = false
	e.mu.Unlock()
	e.w.Release(sched.ExpiryPartition)
}

// isOwner reports whether this node prunes (tests).
func (e *expiryRunner) isOwner() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.owned
}

func (e *expiryRunner) stop() {
	e.mu.Lock()
	e.stopped = true
	if e.fwd != nil {
		e.fwd.Stop()
		e.fwd = nil
	}
	e.mu.Unlock()
	e.w.Stop()
}
