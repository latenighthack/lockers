package sched

import (
	"context"
	"errors"
	"sync"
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
// settle). Cross-lane fairness comes from ClaimDue: each batch claims at
// most PerLane items from up to budget/PerLane lanes, lanes ordered by due
// time. The final batch is a single transaction that claims nothing and
// reads NextDue, which includes leases of abandoned claims.
//
// Per-lane order is strict across retries. The store makes only a lane's
// head claimable, but one claim can lease a prefix of a lane (PerLane > 1).
// The drainer runs a lane's claims one after another and stops the lane at
// the first item that does not settle: after a Retry or an Abandon (and
// after a settle that lost its lease) the lane's remaining claims are handed
// back unstarted with ReleaseWork. They stay behind the retried head, which
// carries the lane's due time, so a later item never overtakes an earlier
// one. A Park takes the item out of its lane and the lane moves on (Kotlin
// DeliveryOutboxStore parks and continues; the parked item is replayed
// explicitly).
//
// With InFlight > 0 lanes run concurrently and asynchronously: Drain hands
// each claimed lane to its own goroutine and returns without waiting, so a
// slow lane never delays claims for other lanes. At most InFlight lanes per
// partition are in flight; the store keeps an in-flight lane's head leased,
// so later drains skip it. A finishing lane wakes its partition through
// Waker. Wait blocks until every lane goroutine has returned.
type WorkDrainer struct {
	Store    store.Store
	Clock    Clock
	Kinds    []string
	Owner    string
	LeaseFor time.Duration // default 30s
	PerLane  int           // default 1
	MaxBytes int64
	Handle   WorkHandler
	// HandleBatch (optional) handles a run of one lane's claims at once. It
	// processes a prefix of claims in order and settles that prefix itself
	// (completed, e.g. with store.Tx.CompleteWorks), and returns its length.
	// Every claim after the prefix is untouched: the drainer runs the next
	// one through Handle (the general path: paging, retries, parking) and
	// then offers the rest to HandleBatch again. Returning 0 is always
	// allowed and means "use Handle".
	HandleBatch func(ctx context.Context, claims []store.Claim) int

	// InFlight > 0 enables asynchronous lanes (see the type doc).
	InFlight int
	// Waker is woken with a lane's partition when an asynchronous lane
	// finishes. Required with InFlight > 0.
	Waker Waker
	// OnError observes failures of asynchronous lanes (settle transactions).
	OnError func(partition string, err error)
	// Metrics (optional) observes claims and settlements; see metrics.go.
	// Labels carry only the work kind and bounded enums, never identities.
	Metrics Metrics
	// Fence (optional, cluster) returns the partition's current ownership
	// fence. Claims carry it, so the store refuses a claim by a deposed
	// owner. ok=false means this node does not hold the partition: Drain
	// claims nothing.
	Fence func(partition string) (store.Fence, bool)
	// OnOwnerLost (optional) is told when the store refused a fenced claim
	// (NOT_OWNER / EPOCH_STALE), so ownership can re-verify the partition.
	OnOwnerLost func(partition string)

	mu      sync.Mutex
	running map[string]int           // partition → lanes in flight
	idle    map[string]chan struct{} // closed when the partition's lanes reach 0
	wg      sync.WaitGroup
}

func (d *WorkDrainer) Drain(ctx context.Context, partition string, budget int) (bool, *time.Time, error) {
	return d.drain(ctx, partition, budget, d.InFlight > 0)
}

// DrainWait runs one bounded batch like Drain but returns only after every
// lane it claimed has settled (lanes still run concurrently when InFlight >
// 0). It is the synchronous form for tests and tools.
func (d *WorkDrainer) DrainWait(ctx context.Context, partition string, budget int) (bool, *time.Time, error) {
	return d.drain(ctx, partition, budget, false)
}

// Wait blocks until every asynchronous lane has returned.
func (d *WorkDrainer) Wait() { d.wg.Wait() }

// InFlightLanes reports the asynchronous lanes running for partition.
func (d *WorkDrainer) InFlightLanes(partition string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.running[partition]
}

// WaitLanes blocks until no asynchronous lane of partition is in flight or
// ctx ends (graceful handoff). It is event-driven: the last finishing lane
// closes the channel it waits on.
func (d *WorkDrainer) WaitLanes(ctx context.Context, partition string) error {
	d.mu.Lock()
	if d.running[partition] == 0 {
		d.mu.Unlock()
		return nil
	}
	if d.idle == nil {
		d.idle = map[string]chan struct{}{}
	}
	ch := d.idle[partition]
	if ch == nil {
		ch = make(chan struct{})
		d.idle[partition] = ch
	}
	d.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (d *WorkDrainer) lease() time.Duration {
	if d.LeaseFor <= 0 {
		return 30 * time.Second
	}
	return min(d.LeaseFor, 30*time.Second)
}

func (d *WorkDrainer) drain(ctx context.Context, partition string, budget int, async bool) (bool, *time.Time, error) {
	perLane := max(1, min(64, d.PerLane))
	lanes := max(1, min(64, budget/perLane))
	if d.InFlight > 0 {
		d.mu.Lock()
		free := d.InFlight - d.running[partition]
		d.mu.Unlock()
		if free <= 0 {
			// Every lane slot is busy. Each finishing lane wakes the
			// partition, so sleeping here loses nothing.
			return false, nil, nil
		}
		lanes = min(lanes, free)
	}
	var fence store.Fence
	if d.Fence != nil {
		f, ok := d.Fence(partition)
		if !ok {
			return false, nil, nil // not ours: the owner drains it
		}
		fence = f
	}
	now := toMillis(d.Clock.Now())
	var claims []store.Claim
	var next *time.Time
	err := d.Store.InTx(ctx, func(tx store.Tx) error {
		claims, next = nil, nil
		cs, err := tx.ClaimDue(store.ClaimRequest{Partition: partition, Kinds: d.Kinds, Owner: d.Owner, Now: now,
			LeaseFor: d.lease().Milliseconds(), MaxLanes: lanes, PerLane: perLane, MaxBytes: d.MaxBytes, Fence: fence})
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
		if fence.Epoch != 0 && (errors.Is(err, store.ErrNotOwner) || errors.Is(err, store.ErrEpochStale)) {
			// Deposed: the successor recovers this partition. Not a drain
			// failure (no backoff timer); ownership re-verifies it.
			if d.OnOwnerLost != nil {
				d.OnOwnerLost(partition)
			}
			return false, nil, nil
		}
		return false, nil, err
	}
	if len(claims) == 0 {
		return false, next, nil
	}
	groups := laneGroups(claims)
	if d.InFlight <= 0 {
		for _, g := range groups {
			if err := d.runLane(ctx, g); err != nil {
				return false, nil, err
			}
		}
		return true, nil, nil
	}
	d.mu.Lock()
	if d.running == nil {
		d.running = map[string]int{}
	}
	d.running[partition] += len(groups)
	d.mu.Unlock()
	errs := make(chan error, len(groups))
	for _, g := range groups {
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			err := d.runLane(ctx, g)
			d.mu.Lock()
			if d.running[partition]--; d.running[partition] <= 0 {
				delete(d.running, partition)
				if ch := d.idle[partition]; ch != nil {
					close(ch)
					delete(d.idle, partition)
				}
			}
			d.mu.Unlock()
			if !async {
				errs <- err
				return
			}
			if err != nil && d.OnError != nil {
				d.OnError(partition, err)
			}
			if d.Waker != nil {
				d.Waker.Wake(partition)
			}
		}()
	}
	if async {
		return true, nil, nil
	}
	var first error
	for range groups {
		if err := <-errs; err != nil && first == nil {
			first = err
		}
	}
	if first != nil {
		return false, nil, first
	}
	return true, nil, nil
}

// laneGroups splits a claim batch into lanes, keeping claim (= lane) order.
// An item without a lane is its own lane.
func laneGroups(claims []store.Claim) [][]store.Claim {
	var out [][]store.Claim
	index := map[string]int{}
	for _, c := range claims {
		if len(c.Item.Lane) == 0 {
			out = append(out, []store.Claim{c})
			continue
		}
		k := c.Item.Kind + "\x00" + string(c.Item.Lane)
		i, ok := index[k]
		if !ok {
			i = len(out)
			index[k] = i
			out = append(out, nil)
		}
		out[i] = append(out[i], c)
	}
	return out
}

// runLane handles one lane's claims in order and stops the lane at the
// first item that does not settle, handing the rest back unstarted.
func (d *WorkDrainer) runLane(ctx context.Context, claims []store.Claim) error {
	renewed := d.Clock.Now()
	batch := d.HandleBatch != nil
	for i := 0; i < len(claims); i++ {
		c := claims[i]
		if ctx.Err() != nil {
			d.release(ctx, claims[i:])
			return nil
		}
		if i > 0 && d.Clock.Now().Sub(renewed) >= d.lease()/3 {
			// Followers waited behind earlier items: keep their leases
			// current so an expired one is never reclaimed mid-lane.
			if err := d.renew(ctx, claims[i:]); err != nil {
				d.release(ctx, claims[i:])
				return nil
			}
			renewed = d.Clock.Now()
		}
		if batch && len(claims)-i > 1 {
			n := d.HandleBatch(ctx, claims[i:])
			for _, s := range claims[i : i+n] {
				d.observeClaim(s)
				d.observeSettle(s, Complete)
			}
			if i += n; i == len(claims) {
				return nil
			}
			c = claims[i]
			if n > 0 && i > 0 && d.Clock.Now().Sub(renewed) >= d.lease()/3 {
				if err := d.renew(ctx, claims[i:]); err != nil {
					d.release(ctx, claims[i:])
					return nil
				}
				renewed = d.Clock.Now()
			}
		}
		d.observeClaim(c)
		out := d.Handle(ctx, c)
		if out.Action == Abandon {
			d.observeSettle(c, out.Action)
			d.release(ctx, claims[i+1:])
			return nil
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
		if err != nil {
			d.release(ctx, claims[i+1:])
			if errors.Is(err, store.ErrLeaseLost) {
				return nil
			}
			return err
		}
		d.observeSettle(c, out.Action)
		if out.Action == Retry {
			d.release(ctx, claims[i+1:])
			return nil
		}
	}
	return nil
}

func (d *WorkDrainer) renew(ctx context.Context, claims []store.Claim) error {
	now := toMillis(d.Clock.Now())
	return d.Store.InTx(ctx, func(tx store.Tx) error {
		for _, c := range claims {
			if err := tx.RenewWork(c, now, d.lease().Milliseconds()); err != nil {
				return err
			}
		}
		return nil
	})
}

// release hands unstarted claims back to their lane. It is best effort: a
// claim it cannot release keeps its lease until expiry, and the store still
// holds it behind its lane head. It also runs at shutdown, so it ignores
// cancellation.
func (d *WorkDrainer) release(ctx context.Context, claims []store.Claim) {
	if len(claims) == 0 {
		return
	}
	_ = d.Store.InTx(context.WithoutCancel(ctx), func(tx store.Tx) error {
		for _, c := range claims {
			if err := tx.ReleaseWork(c); err != nil && !errors.Is(err, store.ErrLeaseLost) {
				return err
			}
		}
		return nil
	})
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
