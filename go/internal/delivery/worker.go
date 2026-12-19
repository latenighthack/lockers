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
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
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
	renewAfter     = 10 * time.Second
	gatewayTimeout = 10 * time.Second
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
	Metrics     session.Metrics
	Logger      *slog.Logger
}

// Worker drains delivery work through sched: a sched.WorkDrainer claims due
// items (per-room lanes, bounded bytes) and calls handle for each; the
// sched.Worker owns wakes, due timers and supervised retry.
type Worker struct {
	cfg     Config
	drainer *sched.WorkDrainer
	sched   *sched.Worker
	budget  int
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
	if cfg.Owner == "" {
		cfg.Owner = "delivery"
	}
	if cfg.Metrics == nil {
		cfg.Metrics = session.NoopMetrics
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	w := &Worker{cfg: cfg, budget: cfg.Lanes * perLane}
	w.drainer = &sched.WorkDrainer{Store: cfg.Store, Clock: cfg.Clock, Kinds: []string{cfg.Kind}, Owner: cfg.Owner,
		LeaseFor: leaseFor, PerLane: perLane, MaxBytes: claimBytes, Handle: w.handle}
	w.sched = sched.New(sched.Config{Clock: cfg.Clock, Drainer: w.drainer, Budget: w.budget, Concurrency: cfg.Concurrency,
		AutoAssign: true, OnError: func(_ string, err error) {
			cfg.Metrics.Inc("lockers.delivery.failures", "queue", cfg.Kind)
			cfg.Logger.Warn("delivery drain failed", "error", err)
		}})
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
func (w *Worker) Close() { w.sched.Stop() }

// DrainOnce runs one bounded drain batch of partition synchronously and
// reports whether it claimed anything.
func (w *Worker) DrainOnce(ctx context.Context, partition string) (bool, error) {
	more, _, err := w.drainer.Drain(ctx, partition, w.budget)
	return more, err
}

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
	renewed := w.cfg.Clock.Now()
	for {
		if err := w.renew(ctx, c, &renewed); err != nil {
			return err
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
				if out, err = w.cfg.Acceptor.AcceptTx(ctx, tx, now, local, ev, encoded); err != nil {
					return err
				}
				if out.Result != gateway.ResultOK {
					return resultError(out.Result)
				}
			}
			if len(remote) > 0 || res.Done {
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
		if len(remote) > 0 {
			if err := w.postRemote(ctx, c, &renewed, remote, ev, len(encoded)); err != nil {
				return err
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

func (w *Worker) renew(ctx context.Context, c store.Claim, last *time.Time) error {
	now := w.cfg.Clock.Now()
	if now.Sub(*last) < renewAfter {
		return nil
	}
	*last = now
	return w.cfg.Store.InTx(ctx, func(tx store.Tx) error { return tx.RenewWork(c, w.now(), leaseFor.Milliseconds()) })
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
