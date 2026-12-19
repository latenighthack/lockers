package sched

import (
	"context"
	"errors"
	"time"

	"github.com/latenighthack/lockers/go/internal/store"
)

// ExpiryPartition is the partition that runs retention/expiry pruning.
const ExpiryPartition = "lockers.expiry"

func toMillis(t time.Time) store.UnixMillis   { return store.UnixMillis(t.UnixMilli()) }
func fromMillis(m store.UnixMillis) time.Time { return time.UnixMilli(int64(m)) }

// Action is what a WorkHandler decided for a claim.
type Action int

const (
	// Complete settles the item.
	Complete Action = iota
	// Retry returns the item to pending with a concrete due time (Outcome.At).
	Retry
	// Park moves the item out of its lane until an explicit ReplayParked.
	Park
	// Abandon leaves the lease to expire; the store's NextDue then reports
	// the lease expiry, so a timer (here or at the next owner) reclaims it.
	Abandon
)

// Outcome is a handler's decision.
type Outcome struct {
	Action Action
	At     time.Time // Retry: when the item is due again
	Reason string
}

// WorkHandler processes one claimed item outside any transaction.
type WorkHandler func(ctx context.Context, c store.Claim) Outcome

// WorkDrainer is a Drainer over store work items (ClaimDue → handle →
// settle). Per-lane order and cross-lane fairness come from ClaimDue: each
// batch claims at most PerLane items from up to budget/PerLane lanes, lanes
// ordered by due time. The final batch is a single transaction that claims
// nothing and reads NextDue, which includes leases of abandoned claims.
type WorkDrainer struct {
	Store    store.Store
	Clock    Clock
	Kinds    []string
	Owner    string
	LeaseFor time.Duration // default 30s
	PerLane  int           // default 1
	MaxBytes int64
	Handle   WorkHandler
}

func (d *WorkDrainer) Drain(ctx context.Context, partition string, budget int) (bool, *time.Time, error) {
	perLane := max(1, min(64, d.PerLane))
	lanes := max(1, min(64, budget/perLane))
	lease := d.LeaseFor
	if lease <= 0 {
		lease = 30 * time.Second
	}
	now := toMillis(d.Clock.Now())
	var claims []store.Claim
	var next *time.Time
	err := d.Store.InTx(ctx, func(tx store.Tx) error {
		claims, next = nil, nil
		cs, err := tx.ClaimDue(store.ClaimRequest{Partition: partition, Kinds: d.Kinds, Owner: d.Owner, Now: now,
			LeaseFor: min(lease.Milliseconds(), 30_000), MaxLanes: lanes, PerLane: perLane, MaxBytes: d.MaxBytes})
		if err != nil {
			return err
		}
		claims = cs
		if len(cs) == 0 {
			due, ok, err := tx.NextDue(partition, d.Kinds)
			if err != nil {
				return err
			}
			if ok {
				t := fromMillis(due)
				next = &t
			}
		}
		return nil
	})
	if err != nil {
		return false, nil, err
	}
	if len(claims) == 0 {
		return false, next, nil
	}
	for _, c := range claims {
		out := d.Handle(ctx, c)
		if out.Action == Abandon {
			continue
		}
		at := toMillis(d.Clock.Now())
		err := d.Store.InTx(ctx, func(tx store.Tx) error {
			switch out.Action {
			case Retry:
				due := toMillis(out.At)
				if out.At.IsZero() {
					due = at
				}
				return tx.RetryWork(c, due, out.Reason)
			case Park:
				return tx.ParkWork(c, out.Reason, at)
			default:
				return tx.CompleteWork(c, at)
			}
		})
		if err != nil && !errors.Is(err, store.ErrLeaseLost) {
			return false, nil, err
		}
	}
	return true, nil, nil
}

// Waker is the subset of Worker (and lockers.WorkScheduler) that wakes.
type Waker interface{ Wake(partition string) }

// ReplayParked is the explicit replay of parked work: it returns the item to
// its lane, due now with attempts reset, and wakes its partition after the
// transaction commits.
func ReplayParked(ctx context.Context, st store.Store, clock Clock, w Waker, kind string, id store.WorkID, deadline time.Time) error {
	var partition string
	dl := store.UnixMillis(0)
	if !deadline.IsZero() {
		dl = toMillis(deadline)
	}
	err := st.InTx(ctx, func(tx store.Tx) error {
		it, err := tx.GetWork(kind, id)
		if err != nil {
			return err
		}
		if it == nil {
			return store.ErrNotFound
		}
		partition = it.Partition
		return tx.ReplayParked(kind, id, toMillis(clock.Now()), dl)
	})
	if err == nil {
		w.Wake(partition)
	}
	return err
}

// ExpiryDrainer prunes expired rows in bounded pages and reports the next
// retention expiry. It replaces a daily cleanup loop: its partition's timer
// is armed only while expiring data exists. Granularity, when set, rounds
// the next expiry up so expiries close together prune in one run.
type ExpiryDrainer struct {
	Store       store.Store
	Clock       Clock
	Granularity time.Duration
}

func (d *ExpiryDrainer) Drain(ctx context.Context, _ string, budget int) (bool, *time.Time, error) {
	limit := max(1, min(4096, budget))
	now := toMillis(d.Clock.Now())
	var n int
	var next *time.Time
	err := d.Store.InTx(ctx, func(tx store.Tx) error {
		next = nil
		var err error
		if n, err = tx.PruneExpired(now, limit); err != nil || n == limit {
			return err
		}
		at, ok, err := tx.NextExpiry()
		if err != nil || !ok {
			return err
		}
		t := fromMillis(at)
		if g := d.Granularity; g > 0 {
			if r := t.Truncate(g); r.Before(t) {
				t = r.Add(g)
			}
		}
		next = &t
		return nil
	})
	if err != nil {
		return false, nil, err
	}
	return n == limit, next, nil
}
