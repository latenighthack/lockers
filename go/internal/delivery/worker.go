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
	"github.com/latenighthack/lockers/go/internal/gateway"
	"github.com/latenighthack/lockers/go/internal/session"
	"github.com/latenighthack/lockers/go/internal/store"
)

// StandalonePartition is the single work partition of a standalone host.
// Room commits on a standalone host must use it for CommitBatch.Partition
// (and Fence.Partition) and wake it after commit.
const StandalonePartition = "standalone"

// PushPolicy is implemented by the push service; see gateway.PushPolicy.
type PushPolicy = gateway.PushPolicy

// Scheduler is the subset of lockers.WorkScheduler the worker uses.
type Scheduler interface {
	Schedule(partition string, due time.Time)
	Wake(partition string)
	Subscribe(partition string, fn func(ctx context.Context)) (cancel func())
}

// Bounds (Kotlin DeliveryWorker / DeliveryOutboxStore.claim).
const (
	leaseMs        = 30_000
	renewAfter     = 10 * time.Second
	gatewayTimeout = 10 * time.Second
	perLane        = 64
	claimBytes     = 16 << 20
	maxRecipients  = 1024
	// expansionMargin covers the room sequence and identities the worker adds
	// to the stored payload before acceptance (ResolveGroups charges the raw
	// work payload).
	expansionMargin = 64 << 10
	idleRetry       = time.Second
)

// Config wires a Worker.
type Config struct {
	Store    store.Store
	Sched    Scheduler
	Clock    session.Clock
	Acceptor *gateway.Acceptor
	// Node is this node's gateway identity. Groups whose node is "" (offline)
	// or Node are accepted in-process.
	Node string
	// Remote reaches peer gateways. Nil (standalone) accepts every group
	// in-process: the inbox is shared, only live notification is local.
	Remote     gateway.RemoteGateway
	Partitions []string
	// Kind is the work kind drained (default store.KindDelivery).
	Kind string
	// Owner names this worker in leases.
	Owner string
	// MaxConcurrent bounds lanes delivered at once (default 4), so one slow
	// gateway cannot hold up other rooms.
	MaxConcurrent int
	Metrics       session.Metrics
	Logger        *slog.Logger
}

// Worker drains delivery work.
type Worker struct {
	cfg Config

	mu       sync.Mutex
	inflight int
	closed   bool
	cancels  []func()
	ctx      context.Context
	stop     context.CancelFunc
	wg       sync.WaitGroup
}

// New builds a worker; Start subscribes it.
func New(cfg Config) *Worker {
	if cfg.Kind == "" {
		cfg.Kind = store.KindDelivery
	}
	if cfg.Clock == nil {
		cfg.Clock = session.SystemClock
	}
	if cfg.MaxConcurrent <= 0 {
		cfg.MaxConcurrent = 4
	}
	if cfg.Owner == "" {
		cfg.Owner = "delivery"
	}
	if cfg.Metrics == nil {
		cfg.Metrics = session.NoopMetrics
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	ctx, stop := context.WithCancel(context.Background())
	return &Worker{cfg: cfg, ctx: ctx, stop: stop}
}

// Start subscribes to partition wakes and wakes each partition once: the
// startup drain recovers leases left by a dead process and arms the timer.
func (w *Worker) Start() {
	for _, p := range w.cfg.Partitions {
		p := p
		cancel := w.cfg.Sched.Subscribe(p, func(context.Context) { w.drain(p) })
		w.mu.Lock()
		w.cancels = append(w.cancels, cancel)
		w.mu.Unlock()
	}
	for _, p := range w.cfg.Partitions {
		w.cfg.Sched.Wake(p)
	}
}

// Close stops claiming and waits for in-flight deliveries.
func (w *Worker) Close() {
	w.mu.Lock()
	w.closed = true
	cancels := w.cancels
	w.cancels = nil
	w.mu.Unlock()
	for _, c := range cancels {
		c()
	}
	w.stop()
	w.wg.Wait()
}

func (w *Worker) now() store.UnixMillis { return session.NowMillis(w.cfg.Clock) }

func (w *Worker) label() []string { return []string{"queue", w.cfg.Kind} }

// drain is the partition wake handler: claim as many lanes as there are free
// delivery slots and deliver them in the background; with nothing claimable,
// arm the partition timer for its next due item.
func (w *Worker) drain(partition string) {
	w.mu.Lock()
	free := w.cfg.MaxConcurrent - w.inflight
	closed := w.closed
	w.mu.Unlock()
	if closed || free <= 0 {
		return
	}
	lanes, err := w.claim(w.ctx, partition, free)
	if err != nil {
		if w.ctx.Err() == nil {
			w.cfg.Metrics.Inc("lockers.delivery.failures", w.label()...)
			w.cfg.Logger.Warn("delivery claim failed", "error", err)
			w.cfg.Sched.Schedule(partition, w.cfg.Clock.Now().Add(idleRetry))
		}
		return
	}
	if len(lanes) == 0 {
		w.arm(partition)
		return
	}
	for _, lane := range lanes {
		w.mu.Lock()
		if w.closed {
			w.mu.Unlock()
			return
		}
		w.inflight++
		w.wg.Add(1)
		w.mu.Unlock()
		go func(lane []store.Claim) {
			defer w.wg.Done()
			w.runLane(w.ctx, lane)
			w.mu.Lock()
			w.inflight--
			w.mu.Unlock()
			// The lane's next item, or other rooms' work, may now be claimable.
			w.cfg.Sched.Wake(partition)
		}(lane)
	}
}

// DrainOnce claims up to MaxConcurrent lanes of partition and delivers them,
// returning after they finish. It reports whether anything was claimed. Tests
// and shutdown drains use it; production runs through Start.
func (w *Worker) DrainOnce(ctx context.Context, partition string) (bool, error) {
	lanes, err := w.claim(ctx, partition, w.cfg.MaxConcurrent)
	if err != nil || len(lanes) == 0 {
		return false, err
	}
	var wg sync.WaitGroup
	for _, lane := range lanes {
		wg.Add(1)
		go func(lane []store.Claim) {
			defer wg.Done()
			w.runLane(ctx, lane)
		}(lane)
	}
	wg.Wait()
	return true, nil
}

// arm schedules the partition's next due work. A due time that is already
// past while nothing was claimable is retried shortly rather than in a loop.
func (w *Worker) arm(partition string) {
	var due store.UnixMillis
	var ok bool
	err := w.cfg.Store.View(w.ctx, func(tx store.ReadTx) error {
		var err error
		due, ok, err = tx.NextDue(partition, []string{w.cfg.Kind})
		return err
	})
	if err != nil {
		if w.ctx.Err() == nil {
			w.cfg.Logger.Warn("delivery next-due read failed", "error", err)
			w.cfg.Sched.Schedule(partition, w.cfg.Clock.Now().Add(idleRetry))
		}
		return
	}
	if !ok {
		return
	}
	at := time.UnixMilli(int64(due))
	if now := w.cfg.Clock.Now(); !at.After(now) {
		at = now.Add(idleRetry)
	}
	w.cfg.Sched.Schedule(partition, at)
}

func (w *Worker) claim(ctx context.Context, partition string, lanes int) ([][]store.Claim, error) {
	if lanes > 64 {
		lanes = 64
	}
	var claims []store.Claim
	err := w.cfg.Store.InTx(ctx, func(tx store.Tx) error {
		var err error
		claims, err = tx.ClaimDue(store.ClaimRequest{Partition: partition, Kinds: []string{w.cfg.Kind}, Owner: w.cfg.Owner,
			Now: w.now(), LeaseFor: leaseMs, MaxLanes: lanes, PerLane: perLane, MaxBytes: claimBytes})
		return err
	})
	if err != nil {
		return nil, err
	}
	if len(claims) > 0 {
		w.cfg.Metrics.Observe("lockers.delivery.attempts", float64(len(claims)), w.label()...)
	}
	// Group by lane, keeping each lane's order.
	index := map[string]int{}
	var out [][]store.Claim
	for _, c := range claims {
		k := string(c.Item.Lane)
		i, ok := index[k]
		if !ok {
			i = len(out)
			index[k] = i
			out = append(out, nil)
		}
		out[i] = append(out[i], c)
	}
	return out, nil
}

func (w *Worker) runLane(ctx context.Context, lane []store.Claim) {
	for _, c := range lane {
		if ctx.Err() != nil {
			return // leases expire and another drain recovers them
		}
		w.process(ctx, c)
	}
}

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

// process delivers one claimed event, page by page of recipients.
func (w *Worker) process(ctx context.Context, c store.Claim) {
	ev, encoded, err := decode(c.Item)
	if err != nil {
		w.fail(ctx, c, err)
		return
	}
	renewed := w.cfg.Clock.Now()
	for {
		if err := w.renew(ctx, c, &renewed); err != nil {
			w.fail(ctx, c, err)
			return
		}
		now := w.now()
		var res store.Resolution
		var out *gateway.Outcome
		var remote []store.RecipientGroup
		err := w.cfg.Store.InTx(ctx, func(tx store.Tx) error {
			out, remote = nil, nil
			var err error
			res, err = tx.ResolveGroups(store.ResolveRequest{Claim: c, Now: now, MaxRecipients: maxRecipients,
				MaxExpansionBytes: gateway.MaxBatchExpansionBytes - expansionMargin})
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
				if out, err = w.cfg.Acceptor.AcceptTx(tx, now, local, ev, encoded); err != nil {
					return err
				}
				if out.Result != gateway.ResultOK {
					return resultError(out.Result)
				}
			}
			if len(remote) > 0 {
				return nil // progress is recorded after the peers accept
			}
			return w.settle(tx, c, res, now)
		})
		if err != nil {
			w.fail(ctx, c, err)
			return
		}
		out.AfterCommit()
		if out != nil {
			w.cfg.Metrics.Observe("lockers.delivery.accepted", float64(len(out.Accepted)), w.label()...)
		}
		if len(remote) > 0 {
			if err := w.postRemote(ctx, c, &renewed, remote, ev, len(encoded)); err != nil {
				w.fail(ctx, c, err)
				return
			}
			if err := w.cfg.Store.InTx(ctx, func(tx store.Tx) error { return w.settle(tx, c, res, w.now()) }); err != nil {
				w.fail(ctx, c, err)
				return
			}
		}
		if res.Done {
			return
		}
	}
}

func (w *Worker) settle(tx store.Tx, c store.Claim, res store.Resolution, now store.UnixMillis) error {
	if res.Done {
		return tx.CompleteWork(c, now)
	}
	return tx.AdvanceWork(c, res.Cursor)
}

func (w *Worker) renew(ctx context.Context, c store.Claim, last *time.Time) error {
	now := w.cfg.Clock.Now()
	if now.Sub(*last) < renewAfter {
		return nil
	}
	*last = now
	return w.cfg.Store.InTx(ctx, func(tx store.Tx) error { return tx.RenewWork(c, w.now(), leaseMs) })
}

// postRemote sends the remote groups to their gateways in bounded batches. A
// retry after an ambiguous failure re-sends the same (session, event id)
// pairs; the peer's inbox deduplicates them.
func (w *Worker) postRemote(ctx context.Context, c store.Claim, renewed *time.Time, groups []store.RecipientGroup, ev *commonv1.Event, eventBytes int) error {
	for _, g := range groups {
		client, err := w.cfg.Remote.Connect(ctx, g.Node, g.Addr)
		if err != nil || client == nil {
			return retryError{"session gateway unavailable"}
		}
		reqs, err := chunkRecipients(ev, eventBytes, g.Sessions)
		if err != nil {
			return parkError{err.Error()}
		}
		for _, batch := range batchRequests(reqs) {
			if err := w.renew(ctx, c, renewed); err != nil {
				return err
			}
			if err := w.postBatch(ctx, client, batch); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *Worker) postBatch(ctx context.Context, client gateway.Client, batch []routed) error {
	callCtx, cancel := context.WithTimeout(ctx, gatewayTimeout)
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

// fail records a failed attempt: park permanent failures, persist a retry due
// time for everything else. A lost lease means another owner took over.
func (w *Worker) fail(ctx context.Context, c store.Claim, err error) {
	if errors.Is(err, store.ErrLeaseLost) {
		return
	}
	now := w.now()
	var park parkError
	if errors.As(err, &park) || errors.Is(err, store.ErrQuota) {
		reason := "recipient exceeds the delivery expansion budget"
		if errors.As(err, &park) {
			reason = park.reason
		}
		w.cfg.Metrics.Inc("lockers.delivery.parked", w.label()...)
		if perr := w.cfg.Store.InTx(context.WithoutCancel(ctx), func(tx store.Tx) error { return tx.ParkWork(c, reason, now) }); perr != nil &&
			!errors.Is(perr, store.ErrLeaseLost) {
			w.cfg.Logger.Warn("delivery park failed", "error", perr)
		}
		return
	}
	w.cfg.Metrics.Inc("lockers.delivery.failures", w.label()...)
	var retry retryError
	reason := "delivery failed"
	if errors.As(err, &retry) {
		reason = retry.reason
	} else if ctx.Err() == nil {
		w.cfg.Logger.Warn("delivery attempt failed; event remains recoverable", "error", err)
	}
	at := now + store.UnixMillis(backoff(c.Item.Attempts))
	if rerr := w.cfg.Store.InTx(context.WithoutCancel(ctx), func(tx store.Tx) error { return tx.RetryWork(c, at, reason) }); rerr != nil &&
		!errors.Is(rerr, store.ErrLeaseLost) {
		w.cfg.Logger.Warn("delivery retry scheduling failed", "error", rerr)
	}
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
