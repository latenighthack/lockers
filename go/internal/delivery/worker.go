// Package delivery ports Kotlin's DeliveryWorker and the delivery half of
// DeliveryOutboxStore onto the store's work queue.
//
// A committed room mutation leaves one `delivery` work item per event (lane =
// room, so a room's events deliver in order). The worker claims due items for
// its partitions, resolves recipients from the authoritative subscription
// table at delivery time (an unsubscribe, revoke or destroy that commits
// before expansion is honoured), groups them by gateway, accepts local and
// offline groups into the durable inbox in the same transaction that records
// progress, posts remote groups to peer gateways in bounded PostEvents
// batches, and only then notifies live streams. Failures persist a concrete
// retry due time; items past their deadline park.
//
// Ordering: a room's events share one lane. The lane runs strictly in room
// sequence: when an event retries, the room's later events wait behind it
// (they are handed back unstarted, see sched.WorkDrainer) until it delivers
// or parks. A parked event leaves the lane and the room moves on, as in
// Kotlin; the parked event is delivered only by an explicit replay, and the
// inbox still replays every session's events in room-sequence order.
//
// Isolation: rooms (lanes) run concurrently and asynchronously, up to
// InFlight per partition, so a room waiting on a slow gateway never holds
// up claims for other rooms. An event's remote groups are posted to their
// gateways concurrently; each destination admits at most PerDestination
// concurrent PostEvents calls, each bounded by CallTimeout, plus a small
// queue; beyond that the event retries with backoff (see destinations).
//
// Nothing polls. The worker runs when its partition is woken (after a commit,
// on this node or via cluster wakes) and arms one timer for the partition's
// NextDue after draining.
package delivery

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
	"github.com/latenighthack/lockers/go/internal/access"
	"github.com/latenighthack/lockers/go/internal/gateway"
	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/session"
	"github.com/latenighthack/lockers/go/internal/store"
)

// StandalonePartition is the single work partition of a standalone host.
// Room commits on a standalone host must use it for CommitBatch.Partition
// (and Fence.Partition) and wake it after commit.
const StandalonePartition = "standalone"

// PushPolicy is implemented by the push service; see gateway.PushPolicy.
type PushPolicy = gateway.PushPolicy

// Bounds (Kotlin DeliveryWorker / DeliveryOutboxStore.claim).
const (
	leaseFor       = 30 * time.Second
	gatewayTimeout = 10 * time.Second
	inFlightLanes  = 64
	perDestination = 4
	perLane        = 64
	claimBytes     = 16 << 20
	maxRecipients  = 1024
	// expansionMargin covers the room sequence and identities the worker adds
	// to the stored payload before acceptance (ResolveGroups charges the raw
	// work payload).
	expansionMargin = 64 << 10
)

// Config wires a Worker.
type Config struct {
	Store    store.Store
	Clock    sched.Clock
	Acceptor *gateway.Acceptor
	// Node is this node's gateway identity. Groups whose node is "" (offline)
	// or Node are accepted in-process.
	Node string
	// Remote reaches peer gateways. Nil (standalone) accepts every group
	// in-process: the inbox is shared, only live notification is local.
	Remote gateway.RemoteGateway
	// Partitions are assigned (and recovered) at Start.
	Partitions []string
	// Kind is the work kind drained (default store.KindDelivery).
	Kind string
	// Owner names this worker in leases.
	Owner string
	// Lanes bounds the rooms claimed per drain batch (default 4).
	Lanes int
	// Concurrency bounds concurrently draining partitions (default 4).
	Concurrency int
	// InFlight bounds the rooms (lanes) delivering concurrently per
	// partition (default 64).
	InFlight int
	// PerDestination bounds concurrent PostEvents calls per destination
	// gateway (default 4). As many lanes again may queue for a call slot.
	PerDestination int
	// CallTimeout bounds one PostEvents call, and a lane's wait for a call
	// slot (default min(10s, LeaseFor/3)).
	CallTimeout time.Duration
	// LeaseFor is the work lease of a claimed event (default and maximum
	// 30s). It bounds how long an event claimed by a node that died stays
	// invisible to the partition's next owner; clusters set it explicitly.
	// It is renewed every LeaseFor/3, so it must cover a call-slot wait plus
	// one call: CallTimeout is capped at LeaseFor/3.
	LeaseFor time.Duration
	// Fence (cluster) returns the partition's ownership fence; claims carry
	// it, so a deposed owner never claims (sched.WorkDrainer.Fence). With a
	// Fence set, partitions run only when assigned (no auto-assign).
	Fence func(partition string) (store.Fence, bool)
	// OnOwnerLost is told when a fenced claim was refused.
	OnOwnerLost func(partition string)
	Metrics     session.Metrics
	Logger      *slog.Logger
	// Access is the owner-only read policy: an event in an owner-only
	// keyspace is delivered only to subscriptions whose owner verification
	// covers that keyspace.
	Access access.Policy
}

// Worker drains delivery work through sched: a sched.WorkDrainer claims due
// items (per-room lanes, bounded bytes) and calls handle for each; the
// sched.Worker owns wakes, due timers and supervised retry.
type Worker struct {
	cfg     Config
	drainer *sched.WorkDrainer
	sched   *sched.Worker
	budget  int
	dests   *destinations
}

// New builds a stopped worker.
func New(cfg Config) *Worker {
	if cfg.Kind == "" {
		cfg.Kind = store.KindDelivery
	}
	if cfg.Clock == nil {
		cfg.Clock = sched.SystemClock{}
	}
	if cfg.Lanes <= 0 {
		cfg.Lanes = 4
	}
	if cfg.InFlight <= 0 {
		cfg.InFlight = inFlightLanes
	}
	if cfg.PerDestination <= 0 {
		cfg.PerDestination = perDestination
	}
	if cfg.LeaseFor <= 0 || cfg.LeaseFor > leaseFor {
		cfg.LeaseFor = leaseFor
	}
	if cfg.CallTimeout <= 0 {
		cfg.CallTimeout = gatewayTimeout
	}
	cfg.CallTimeout = min(cfg.CallTimeout, cfg.LeaseFor/3)
	if cfg.Owner == "" {
		cfg.Owner = "delivery"
	}
	if cfg.Metrics == nil {
		cfg.Metrics = session.NoopMetrics
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	w := &Worker{cfg: cfg, budget: cfg.Lanes * perLane,
		dests: newDestinations(cfg.PerDestination, cfg.PerDestination, cfg.CallTimeout)}
	onError := func(_ string, err error) {
		cfg.Metrics.Inc("lockers.delivery.failures", "queue", cfg.Kind)
		cfg.Logger.Warn("delivery drain failed", "error", err)
	}
	w.drainer = &sched.WorkDrainer{Store: cfg.Store, Clock: cfg.Clock, Kinds: []string{cfg.Kind}, Owner: cfg.Owner,
		LeaseFor: cfg.LeaseFor, PerLane: perLane, MaxBytes: claimBytes, Handle: w.handle, HandleBatch: w.handleBatch,
		InFlight: cfg.InFlight, OnError: onError, Metrics: cfg.Metrics, Fence: cfg.Fence, OnOwnerLost: cfg.OnOwnerLost}
	w.sched = sched.New(sched.Config{Clock: cfg.Clock, Drainer: w.drainer, Budget: w.budget, Concurrency: cfg.Concurrency,
		AutoAssign: cfg.Fence == nil, OnError: onError, OnWake: sched.WakeCounter(cfg.Metrics, "delivery")})
	w.drainer.Waker = w.sched
	return w
}

// Start runs the worker and assigns its partitions; assignment recovers them
// from durable state (leases left by a dead process, persisted retries).
func (w *Worker) Start(ctx context.Context) {
	w.sched.Start(ctx)
	if len(w.cfg.Partitions) > 0 {
		w.sched.Assign(w.cfg.Partitions...)
	}
}

// Wake runs partition now. Call it after the transaction that enqueued
// delivery work committed (never inside it).
func (w *Worker) Wake(partition string) { w.sched.Wake(partition) }

// Schedule arms partition for work committed with a later due time.
func (w *Worker) Schedule(partition string, due time.Time) { w.sched.Schedule(partition, due) }

// Sched exposes the underlying worker (tests, stats, cluster Assign/Release).
func (w *Worker) Sched() *sched.Worker { return w.sched }

// Close stops claiming and waits for in-flight deliveries.
func (w *Worker) Close() {
	w.sched.Stop()
	w.drainer.Wait()
}

// DrainOnce runs one bounded drain batch of partition synchronously (its
// rooms still deliver concurrently) and reports whether it claimed anything.
func (w *Worker) DrainOnce(ctx context.Context, partition string) (bool, error) {
	more, _, err := w.drainer.DrainWait(ctx, partition, w.budget)
	return more, err
}

// Quiesce waits, bounded by ctx, until partition has no drain and no
// delivering room in flight (graceful handoff, after Release). It waits on
// channels closed by the last finishing drain and lane; nothing polls.
func (w *Worker) Quiesce(ctx context.Context, partition string) error {
	if err := w.sched.Quiesce(ctx, partition); err != nil {
		return err
	}
	return w.drainer.WaitLanes(ctx, partition)
}

// WaitLanes blocks until no room of any assigned partition is delivering
// asynchronously (quiescence barriers). Event-driven, like Quiesce.
func (w *Worker) WaitLanes(ctx context.Context) error {
	for _, p := range w.sched.Assigned() {
		if err := w.drainer.WaitLanes(ctx, p); err != nil {
			return err
		}
	}
	return nil
}

// InFlight reports the rooms of partition currently delivering
// asynchronously.
func (w *Worker) InFlight(partition string) int { return w.drainer.InFlightLanes(partition) }

func (w *Worker) now() store.UnixMillis { return store.UnixMillis(w.cfg.Clock.Now().UnixMilli()) }

func (w *Worker) label() []string { return []string{"queue", w.cfg.Kind} }

// outcome errors classify a failed delivery page.
type parkError struct{ reason string }

func (e parkError) Error() string { return e.reason }

type retryError struct{ reason string }

func (e retryError) Error() string { return e.reason }

func resultError(r gateway.Result) error {
	if r == gateway.ResultInvalid {
		// The gateway rejected the event (identity reused with different bytes
		// or an invalid event): retrying the same identity cannot succeed.
		return parkError{"gateway rejected the event as invalid"}
	}
	return retryError{"gateway result " + r.String()}
}

// decode prepares the delivered event: the stored payload is the encoded
// event without its room sequence; the store assigned the sequence.
func decode(item store.WorkItem) (*commonv1.Event, []byte, error) {
	ev := &commonv1.Event{}
	if err := proto.Unmarshal(item.Payload, ev); err != nil {
		return nil, nil, parkError{"undecodable delivery payload"}
	}
	ev.RoomSequence = int64(item.Seq)
	if ev.EventId == nil {
		ev.EventId = &commonv1.EventId{RawValue: append([]byte{}, item.ID...)}
	}
	if ev.RoomId == nil {
		ev.RoomId = &commonv1.RoomId{RawValue: append([]byte{}, item.Room...)}
	}
	if !gateway.ValidEvent(ev) {
		return nil, nil, parkError{"invalid delivery event"}
	}
	encoded, err := gateway.Encode(ev)
	if err != nil {
		return nil, nil, parkError{"unencodable delivery event"}
	}
	return ev, encoded, nil
}

func (w *Worker) isLocal(node string) bool {
	return node == "" || node == w.cfg.Node || w.cfg.Remote == nil
}

// process delivers one claimed event, page by page of recipients. Each page
// resolves recipients and accepts local/offline groups in one transaction
// that also advances the durable recipient cursor; remote groups advance it
// only after their peers accepted. The final page's settlement (Complete) is
// left to the WorkDrainer; a crash before it re-delivers that page, which the
// inbox deduplicates.
func (w *Worker) process(ctx context.Context, c store.Claim) error {
	ev, encoded, err := decode(c.Item)
	if err != nil {
		return err
	}
	var ownerOnly *int64
	if ks := ev.GetLocker().GetLockerId().GetKeyspace().GetValue(); ev.GetLocker() != nil && w.cfg.Access.OwnerOnly(c.Item.Room, ks) {
		ownerOnly = &ks
	}
	lease := &leaseKeeper{w: w, c: c, last: w.cfg.Clock.Now()}
	for {
		if err := lease.renew(ctx); err != nil {
			return err
		}
		now := w.now()
		var res store.Resolution
		var out *gateway.Outcome
		var remote []store.RecipientGroup
		var follow bool
		err := w.cfg.Store.InTx(ctx, func(tx store.Tx) error {
			out, remote, follow = nil, nil, false
			var err error
			res, err = tx.ResolveGroups(store.ResolveRequest{Claim: c, Now: now, MaxRecipients: maxRecipients,
				MaxExpansionBytes: gateway.MaxBatchExpansionBytes - expansionMargin, OwnerOnlyKeyspace: ownerOnly})
			if err != nil {
				return err
			}
			var local []store.SessionID
			for _, g := range res.Groups {
				if w.isLocal(g.Node) {
					local = append(local, g.Sessions...)
				} else {
					remote = append(remote, g)
				}
			}
			if len(local) > 0 {
				if out, err = w.cfg.Acceptor.AcceptTx(ctx, tx, now, local, ev, encoded); err != nil {
					return err
				}
				if out.Result != gateway.ResultOK {
					return resultError(out.Result)
				}
				// Cluster: a session accepted here (offline or routed here)
				// may have attached elsewhere after ResolveGroups read the
				// directory; progress waits for the follow-up below.
				follow = w.cfg.Remote != nil
			}
			if len(remote) > 0 || res.Done || follow {
				return nil
			}
			return tx.AdvanceWork(c, res.Cursor)
		})
		if err != nil {
			return err
		}
		out.AfterCommit()
		if out != nil {
			w.cfg.Metrics.Observe("lockers.delivery.accepted", float64(len(out.Accepted)), w.label()...)
		}
		if follow {
			moved, err := w.relocated(ctx, out.Accepted)
			if err != nil {
				return err
			}
			remote = append(remote, moved...)
		}
		if len(remote) > 0 || follow {
			if len(remote) > 0 {
				if err := w.postRemote(ctx, lease, remote, ev, len(encoded)); err != nil {
					return err
				}
			}
			if !res.Done {
				if err := w.cfg.Store.InTx(ctx, func(tx store.Tx) error { return tx.AdvanceWork(c, res.Cursor) }); err != nil {
					return err
				}
			}
		}
		if res.Done {
			return nil
		}
	}
}

// relocated returns, grouped by gateway, the sessions accepted on this node
// whose live stream is now attached to another node. A stream attaches (and
// claims the directory) before it pins its inbox replay, so a stream that
// attached after ResolveGroups read the directory either replays this
// event or is visible here; posting the event to its gateway again is
// deduplicated by the inbox and catches the stream up.
func (w *Worker) relocated(ctx context.Context, sessions []store.SessionID) ([]store.RecipientGroup, error) {
	var check []store.SessionID
	for _, sid := range sessions {
		if w.cfg.Acceptor.Hub == nil || !w.cfg.Acceptor.Hub.Live(sid) {
			check = append(check, sid)
		}
	}
	if len(check) == 0 {
		return nil, nil
	}
	now := w.now()
	groups := map[string]*store.RecipientGroup{}
	var order []string
	err := w.cfg.Store.View(ctx, func(tx store.ReadTx) error {
		clear(groups)
		order = order[:0]
		for _, sid := range check {
			g, err := tx.LookupGateway(sid, now)
			if err != nil {
				return err
			}
			if g == nil || g.Node == "" || g.Node == w.cfg.Node {
				continue
			}
			if groups[g.Node] == nil {
				groups[g.Node] = &store.RecipientGroup{Node: g.Node, Addr: g.Addr}
				order = append(order, g.Node)
			}
			groups[g.Node].Sessions = append(groups[g.Node].Sessions, sid)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := make([]store.RecipientGroup, 0, len(order))
	for _, n := range order {
		out = append(out, *groups[n])
	}
	return out, nil
}

// leaseKeeper renews one claim's lease at most every renewAfter; it is
// shared by the concurrent posts of one event.
type leaseKeeper struct {
	w    *Worker
	c    store.Claim
	mu   sync.Mutex
	last time.Time
}

func (l *leaseKeeper) renew(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.w.cfg.Clock.Now()
	if now.Sub(l.last) < l.w.cfg.LeaseFor/3 {
		return nil
	}
	l.last = now
	return l.w.cfg.Store.InTx(ctx, func(tx store.Tx) error { return tx.RenewWork(l.c, l.w.now(), l.w.cfg.LeaseFor.Milliseconds()) })
}

// postRemote sends the remote groups to their gateways, one goroutine per
// destination, in bounded batches under the destination's call limit. A
// retry after an ambiguous failure re-sends the same (session, event id)
// pairs; the peer's inbox deduplicates them. Every destination is attempted
// even when another fails, so a retry only repeats deduplicated work.
func (w *Worker) postRemote(ctx context.Context, lease *leaseKeeper, groups []store.RecipientGroup, ev *commonv1.Event, eventBytes int) error {
	errs := make([]error, len(groups))
	var wg sync.WaitGroup
	for i, g := range groups {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = w.postGroup(ctx, lease, g, ev, eventBytes)
		}()
	}
	wg.Wait()
	// A lost lease wins (another owner has the event), then a permanent
	// failure, then any retryable one.
	var park parkError
	var first error
	for _, err := range errs {
		switch {
		case err == nil:
		case errors.Is(err, store.ErrLeaseLost):
			return err
		case errors.As(err, &park):
		case first == nil:
			first = err
		}
	}
	if park.reason != "" {
		return park
	}
	return first
}

func (w *Worker) postGroup(ctx context.Context, lease *leaseKeeper, g store.RecipientGroup, ev *commonv1.Event, eventBytes int) error {
	reqs, err := chunkRecipients(ev, eventBytes, g.Sessions)
	if err != nil {
		return parkError{err.Error()}
	}
	connectCtx, cancel := context.WithTimeout(ctx, w.cfg.CallTimeout)
	client, err := w.cfg.Remote.Connect(connectCtx, g.Node, g.Addr)
	cancel()
	if err != nil || client == nil {
		w.cfg.Metrics.Inc(gateway.MetricMisses, "reason", "unreachable")
		return retryError{"session gateway unavailable"}
	}
	for _, batch := range batchRequests(reqs) {
		if err := lease.renew(ctx); err != nil {
			return err
		}
		release, err := w.dests.acquire(ctx, g.Node)
		if err != nil {
			w.cfg.Metrics.Inc("lockers.delivery.gateway_busy", w.label()...)
			w.cfg.Metrics.Inc(gateway.MetricMisses, "reason", "busy")
			return err
		}
		err = w.postBatch(ctx, client, batch)
		release()
		if err != nil {
			if !errors.Is(err, store.ErrLeaseLost) {
				w.cfg.Metrics.Inc(gateway.MetricMisses, "reason", "call_failed")
			}
			return err
		}
	}
	return nil
}

func (w *Worker) postBatch(ctx context.Context, client gateway.Client, batch []routed) error {
	callCtx, cancel := context.WithTimeout(ctx, w.cfg.CallTimeout)
	defer cancel()
	groups := make([]*sessionv1.PostEventRequest, len(batch))
	for i, r := range batch {
		groups[i] = r.req
	}
	resp, err := client.PostEvents(callCtx, &sessionv1.PostEventsRequest{Groups: groups})
	var results []*sessionv1.PostEventResponse
	switch code := status.Code(err); {
	case err == nil:
		results = resp.GetResults()
	case code == codes.Unimplemented || code == codes.NotFound:
		// An unsupported method cannot have committed any of its groups.
		for _, g := range groups {
			r, err := client.PostEvent(callCtx, g)
			if err != nil {
				return retryError{"session gateway call failed"}
			}
			results = append(results, r)
		}
	default:
		return retryError{"session gateway call failed"}
	}
	if len(results) != len(groups) {
		return retryError{"session gateway returned a short result list"}
	}
	for _, r := range results {
		if r.GetResult() != gateway.ResultOK {
			return resultError(r.GetResult())
		}
	}
	return nil
}

// handle is the WorkDrainer handler: deliver one claimed event and decide
// its settlement. Permanent failures park; everything else persists a retry
// due time; a lost lease abandons (another owner took over).
func (w *Worker) handle(ctx context.Context, c store.Claim) sched.Outcome {
	err := w.process(ctx, c)
	switch {
	case err == nil:
		w.cfg.Metrics.Inc("lockers.delivery.completed", w.label()...)
		return sched.Outcome{Action: sched.Complete}
	case errors.Is(err, store.ErrLeaseLost), ctx.Err() != nil:
		return sched.Outcome{Action: sched.Abandon}
	}
	var park parkError
	if errors.As(err, &park) || errors.Is(err, store.ErrQuota) {
		reason := "recipient exceeds the delivery expansion budget"
		if errors.As(err, &park) {
			reason = park.reason
		}
		w.cfg.Metrics.Inc("lockers.delivery.parked", w.label()...)
		return sched.Outcome{Action: sched.Park, Reason: reason}
	}
	w.cfg.Metrics.Inc("lockers.delivery.failures", w.label()...)
	reason := "delivery failed"
	var retry retryError
	if errors.As(err, &retry) {
		reason = retry.reason
	} else {
		w.cfg.Logger.Warn("delivery attempt failed; event remains recoverable", "error", err)
	}
	return sched.Outcome{Action: sched.Retry, Reason: reason,
		At: w.cfg.Clock.Now().Add(time.Duration(backoff(c.Item.Attempts)) * time.Millisecond)}
}

// errBatchFallback rolls a batch back so its events take the per-event path.
var errBatchFallback = errors.New("delivery: batch falls back to per-event delivery")

// handleBatch is the WorkDrainer batch handler: it delivers a run of one
// room's events in one inbox transaction and settles the run in a second
// one (CompleteWorks), instead of two transactions per event. It takes the
// longest prefix of claims whose events
//   - decode, and
//   - resolve to all their recipients in one page (no recipient cursor to
//     persist), and
//   - fit together in one inbox batch (MaxBatchItems rows and the
//     expansion budget),
//
// and accepts them with one AcceptInboxBatch: the recipients' inbox ledger
// rows are locked once per run instead of once per event, which is what
// serializes concurrent rooms delivering to the same sessions. Room order is
// kept: the run is a prefix of the lane, it commits atomically, and live
// streams are handed its events in room sequence after the commit.
//
// Anything else (a cluster node with peer gateways, an event needing
// recipient paging, a rejected batch, a failed transaction) returns early:
// the claims not settled here take the per-event path, which pages,
// retries and parks exactly as before. A crash or a failure between the
// two transactions re-delivers the run, which the inbox deduplicates.
func (w *Worker) handleBatch(ctx context.Context, claims []store.Claim) int {
	if w.cfg.Remote != nil {
		// Cluster: accepted recipients may have moved to a peer gateway
		// meanwhile (see relocated); the per-event path follows them up.
		return 0
	}
	type prepared struct {
		claim store.Claim
		d     gateway.Delivery
	}
	var run []prepared
	var outs []*gateway.Outcome
	budget := int64(gateway.MaxBatchExpansionBytes - expansionMargin)
	err := w.cfg.Store.InTx(ctx, func(tx store.Tx) error {
		run, outs = run[:0], nil
		now := w.now()
		var items int
		var expansion int64
		for _, c := range claims {
			if len(run) == store.MaxBatchItems {
				break
			}
			ev, encoded, err := decode(c.Item)
			if err != nil {
				break // parks on the per-event path
			}
			var ownerOnly *int64
			if ks := ev.GetLocker().GetLockerId().GetKeyspace().GetValue(); ev.GetLocker() != nil && w.cfg.Access.OwnerOnly(c.Item.Room, ks) {
				ownerOnly = &ks
			}
			res, err := tx.ResolveGroups(store.ResolveRequest{Claim: c, Now: now, MaxRecipients: maxRecipients,
				MaxExpansionBytes: budget, OwnerOnlyKeyspace: ownerOnly})
			if err != nil {
				if len(run) == 0 {
					return err
				}
				// A failed domain op leaves the transaction usable: deliver
				// the run so far; this claim takes the per-event path.
				break
			}
			if !res.Done {
				break // needs recipient paging
			}
			var sessions []store.SessionID
			var cost int64
			for _, g := range res.Groups {
				for _, sid := range g.Sessions {
					sessions = append(sessions, sid)
					cost += store.RecipientExpansionBytes(len(encoded), len(sid))
				}
			}
			if len(run) > 0 && (items+len(sessions) > store.MaxBatchItems || expansion+cost > budget) {
				break
			}
			items += len(sessions)
			expansion += cost
			run = append(run, prepared{claim: c, d: gateway.Delivery{Event: ev, Encoded: encoded, Sessions: sessions}})
		}
		if len(run) == 0 {
			return nil
		}
		ds := make([]gateway.Delivery, len(run))
		for i, p := range run {
			ds[i] = p.d
		}
		var err error
		if outs, err = w.cfg.Acceptor.AcceptManyTx(ctx, tx, now, ds); err != nil {
			return err
		}
		for _, o := range outs {
			if o.Result != gateway.ResultOK {
				return errBatchFallback // the per-event path attributes the rejection
			}
		}
		return nil
	})
	if err != nil || len(run) == 0 {
		return 0
	}
	for _, o := range outs {
		o.AfterCommit()
		w.cfg.Metrics.Observe("lockers.delivery.accepted", float64(len(o.Accepted)), w.label()...)
	}
	settled := make([]store.Claim, len(run))
	for i, p := range run {
		settled[i] = p.claim
	}
	if err := w.cfg.Store.InTx(ctx, func(tx store.Tx) error { return tx.CompleteWorks(settled, w.now()) }); err != nil {
		// Accepted but not settled: the per-event path re-delivers (the
		// inbox deduplicates) and settles, or abandons on a lost lease.
		return 0
	}
	for range run {
		w.cfg.Metrics.Inc("lockers.delivery.completed", w.label()...)
	}
	return len(run)
}

// backoff is DeliveryOutboxStore.retryIfPending's delay: 100ms doubling per
// attempt, capped at 30s.
func backoff(attempts int32) int64 {
	n := attempts
	if n > 8 {
		n = 8
	}
	if n < 0 {
		n = 0
	}
	d := int64(100) << n
	if d > 30_000 {
		d = 30_000
	}
	return d
}
