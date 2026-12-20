package push

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/store"
)

const (
	stableIDDomain  = "lockers.push.delivery.v1"
	randomPushBytes = 32
	maxReasonBytes  = 512
)

var pushKinds = []string{store.KindPush}

// Service is the push queue, its workers and the gRPC surfaces.
type Service struct {
	cfg       Config
	st        store.Store
	providers map[Backend]Provider
	drainers  map[Backend]*sched.WorkDrainer
	worker    *sched.Worker

	mu      sync.Mutex
	started bool
	stopped bool
	ctx     context.Context
	cancel  context.CancelFunc
}

var _ PushPolicy = (*Service)(nil)

// New builds a service. Only providers with Configured() == true are used.
func New(st store.Store, cfg Config) (*Service, error) {
	if st == nil {
		return nil, errors.New("push: store is required")
	}
	if err := cfg.setDefaults(); err != nil {
		return nil, err
	}
	if cfg.Authorizer == nil {
		cfg.Authorizer = storeAuthorizer{}
	}
	if cfg.WorkerID == "" {
		var b [8]byte
		_, _ = rand.Read(b[:])
		cfg.WorkerID = fmt.Sprintf("push-%x", b)
	}
	s := &Service{cfg: cfg, st: st, providers: map[Backend]Provider{}, drainers: map[Backend]*sched.WorkDrainer{}}
	for _, p := range cfg.Providers {
		if p == nil || !p.Configured() || !p.Backend().valid() {
			continue
		}
		b := p.Backend()
		if _, dup := s.providers[b]; dup {
			return nil, fmt.Errorf("push: duplicate provider for backend %s", b.Tag())
		}
		s.providers[b] = p
		b2 := b
		s.drainers[b] = &sched.WorkDrainer{Store: st, Clock: cfg.Clock, Kinds: pushKinds, Owner: cfg.WorkerID,
			LeaseFor: leaseDuration, PerLane: 1, Fence: cfg.Fence, OnOwnerLost: cfg.OnOwnerLost,
			Handle: func(ctx context.Context, c store.Claim) sched.Outcome { return s.handle(ctx, b2, c) }, Metrics: cfg.Metrics}
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	return s, nil
}

// Supported lists the configured backends in numeric order.
func (s *Service) Supported() []Backend {
	var out []Backend
	for _, b := range Backends {
		if _, ok := s.providers[b]; ok {
			out = append(out, b)
		}
	}
	return out
}

// Start launches the push worker (a sched.Worker over sched.WorkDrainers) and
// recovers every shard once from durable state, so work persisted before a
// restart resumes. After that nothing runs until a wake or a stored due time.
func (s *Service) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started || s.stopped {
		return errors.New("push: service already started or stopped")
	}
	s.started = true
	if s.cfg.WorkerDisabled || len(s.providers) == 0 {
		return nil
	}
	s.worker = sched.New(sched.Config{
		Clock: s.cfg.Clock, Drainer: s, Budget: 1, AutoAssign: s.cfg.Fence == nil,
		Concurrency: len(s.providers) * s.cfg.SendConcurrencyPerBackend,
		OnWake:      sched.WakeCounter(s.cfg.Metrics, "push"),
	})
	s.worker.Start(ctx)
	if s.cfg.Fence == nil {
		s.worker.Assign(s.Partitions()...)
	}
	return nil
}

// Partitions lists this node's push partitions: every shard of every
// supported backend. In a cluster each has one owner (Config.Fence), so the
// push configuration must be identical on every node.
func (s *Service) Partitions() []string {
	var parts []string
	for _, b := range s.Supported() {
		for i := 0; i < s.cfg.SendConcurrencyPerBackend; i++ {
			parts = append(parts, b.Partition(i))
		}
	}
	return parts
}

// IsPartition reports whether p names a push partition.
func IsPartition(p string) bool { return strings.HasPrefix(p, partitionPrefix) }

// Assign hands acquired push partitions to the worker, which recovers each
// from durable state once (cluster ownership).
func (s *Service) Assign(partitions ...string) {
	if w := s.currentWorker(); w != nil {
		w.Assign(partitions...)
	}
}

// Release stops claiming on push partitions this node no longer owns.
func (s *Service) Release(partitions ...string) {
	if w := s.currentWorker(); w != nil {
		w.Release(partitions...)
	}
}

// Quiesce waits, bounded by ctx, until partition's in-flight send has
// settled (graceful handoff after Release), so the next owner never sends
// a push this node is still sending.
func (s *Service) Quiesce(ctx context.Context, partition string) error {
	if w := s.currentWorker(); w != nil {
		return w.Quiesce(ctx, partition)
	}
	return nil
}

// Assigned lists the push partitions this node's worker runs.
func (s *Service) Assigned() []string {
	if w := s.currentWorker(); w != nil {
		return w.Assigned()
	}
	return nil
}

// Sched exposes the push worker (nil when the worker is disabled or not
// started) for stats and quiescence barriers.
func (s *Service) Sched() *sched.Worker { return s.currentWorker() }

func (s *Service) currentWorker() *sched.Worker {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.worker
}

// Stop cancels in-flight sends (their leases expire and are reclaimed, with the
// store's NextDue reporting the lease), stops the worker and closes providers.
func (s *Service) Stop(ctx context.Context) error {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return nil
	}
	s.stopped = true
	w := s.worker
	s.mu.Unlock()
	s.cancel()
	if w != nil {
		w.Stop()
	}
	var errs []error
	for _, p := range s.providers {
		errs = append(errs, p.Close())
	}
	return errors.Join(errs...)
}

// Drain implements sched.Drainer, routing a shard partition to its backend's
// sched.WorkDrainer.
func (s *Service) Drain(ctx context.Context, partition string, budget int) (bool, *time.Time, error) {
	b := backendOfPartition(partition)
	if _, ok := s.providers[b]; !ok {
		return false, nil, nil
	}
	return s.drainers[b].Drain(ctx, partition, budget)
}

func (s *Service) nowMs() store.UnixMillis { return store.UnixMillis(s.cfg.Clock.Now().UnixMilli()) }

func (s *Service) count(name string, b Backend) { s.cfg.Metrics.Inc(name, "backend", b.Tag()) }

// ---------- enqueue ----------

// stableID is Kotlin's SHA-256("lockers.push.delivery.v1" || be32(len(session)) ||
// session || be32(backend) || deliveryId).
func stableID(session store.SessionID, backend Backend, deliveryID []byte) []byte {
	h := sha256.New()
	h.Write([]byte(stableIDDomain))
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(session)))
	h.Write(n[:])
	h.Write(session)
	binary.BigEndian.PutUint32(n[:], uint32(backend))
	h.Write(n[:])
	h.Write(deliveryID)
	return h.Sum(nil)
}

// EnqueueTx enqueues one push per registered backend of each session inside tx
// and returns the partitions to wake after commit. A non-empty deliveryID makes
// the push identity stable: replays are no-ops and a different payload under the
// same identity is store.ErrIdentityReuse. Over-quota is store.ErrQuota.
func (s *Service) EnqueueTx(tx store.Tx, now store.UnixMillis, sessions []store.SessionID, p *commonv1.Push, deliveryID []byte, cause string) (Touched, error) {
	payload, err := proto.Marshal(p)
	if err != nil {
		return nil, store.Invalid("push payload")
	}
	counter, _ := tx.(store.WorkCounter)
	touched := Touched{}
	for _, session := range sessions {
		regs, err := tx.GetPushRegistrations(session)
		if err != nil {
			return nil, err
		}
		for _, reg := range regs {
			b := Backend(reg.Backend)
			if !b.valid() {
				continue
			}
			stable := len(deliveryID) > 0
			var id []byte
			if stable {
				id = stableID(session, b, deliveryID)
			} else {
				id = make([]byte, randomPushBytes)
				_, _ = rand.Read(id)
			}
			existing, err := tx.GetWork(store.KindPush, id)
			if err != nil {
				return nil, err
			}
			if existing == nil && counter != nil {
				n, err := counter.CountWork(store.WorkCountQuery{Kind: store.KindPush, Session: session})
				if err != nil {
					return nil, err
				}
				if n >= int64(s.cfg.MaxPendingPerSession) {
					return nil, store.Quota("push queue session capacity")
				}
			}
			_, err = tx.EnqueueWork(store.WorkSpec{
				Kind: store.KindPush, ID: id, Partition: b.Partition(shardOf(session, s.cfg.SendConcurrencyPerBackend)), Session: session, Payload: payload,
				Cause: cause, NotBefore: now, Deadline: now + store.UnixMillis(s.cfg.RetryWindow.Milliseconds()),
				MaxAttempts: int32(s.cfg.MaxAttempts), RetainFor: retainFor(stable, s.cfg),
			}, now)
			if err != nil {
				return nil, err
			}
			if existing == nil {
				touched.add(s.cfg.SendConcurrencyPerBackend, b, session)
			}
		}
	}
	return touched, nil
}

func retainFor(stable bool, cfg Config) int64 {
	if !stable {
		return 0
	}
	return cfg.CompletedRetention.Milliseconds()
}

// Touched records newly enqueued pushes per partition so the caller can wake
// the right shards after commit.
type Touched map[string]touch

type touch struct {
	b Backend
	n int
}

func (t Touched) add(shards int, b Backend, session store.SessionID) {
	p := b.Partition(shardOf(session, shards))
	e := t[p]
	e.b, e.n = b, e.n+1
	t[p] = e
}

func (s *Service) wakeFn(touched Touched) func() {
	if len(touched) == 0 {
		return nil
	}
	return func() {
		for p, e := range touched {
			for i := 0; i < e.n; i++ {
				s.count("lockers.push.enqueued", e.b)
			}
			s.wake(p)
		}
	}
}

func (s *Service) wake(partition string) {
	s.mu.Lock()
	w := s.worker
	s.mu.Unlock()
	if w != nil {
		w.Wake(partition)
	}
}

// OnOfflineDelivery implements PushPolicy.
func (s *Service) OnOfflineDelivery(_ context.Context, tx store.Tx, d OfflineDelivery) (func(), error) {
	if d.Push == nil || len(d.Sessions) == 0 {
		return nil, nil
	}
	now := d.Now
	if now == 0 {
		now = s.nowMs()
	}
	touched, err := s.EnqueueTx(tx, now, d.Sessions, d.Push, d.DeliveryID, d.Cause)
	if err != nil {
		return nil, err
	}
	return s.wakeFn(touched), nil
}

// ---------- handler ----------

func reason(r string) string {
	if len(r) > maxReasonBytes {
		r = r[:maxReasonBytes]
	}
	if r == "" {
		r = "unspecified"
	}
	return r
}

// handle is the sched.WorkHandler for one claimed push. It runs the provider
// call outside any transaction and decides: Complete, Retry (a concrete stored
// due time), Park (dead letter) or Abandon (shutdown; the lease expires and the
// store's NextDue re-arms it).
func (s *Service) handle(ctx context.Context, b Backend, c store.Claim) sched.Outcome {
	item := c.Item
	provider := s.providers[b]
	done := sched.Outcome{Action: sched.Complete}
	if len(item.Session) == 0 || provider == nil {
		return done
	}
	var regBytes []byte
	err := s.st.View(ctx, func(tx store.ReadTx) error {
		regs, err := tx.GetPushRegistrations(item.Session)
		for _, r := range regs {
			if Backend(r.Backend) == b {
				regBytes = r.Registration
			}
		}
		return err
	})
	if err != nil {
		return s.failed(ctx, b, c, "store unavailable")
	}
	reg := new(pushv1.PushRegistration)
	if regBytes == nil || proto.Unmarshal(regBytes, reg) != nil || BackendOf(reg) != b {
		return done // no credential (unregistered, invalidated, undecodable): drop
	}
	push := new(commonv1.Push)
	if proto.Unmarshal(item.Payload, push) != nil {
		s.count("lockers.push.deadlettered", b)
		return sched.Outcome{Action: sched.Park, Reason: "undecodable push payload"}
	}

	hbCtx, cancel := context.WithCancel(ctx)
	stop := make(chan struct{})
	go s.heartbeat(hbCtx, cancel, c, stop)
	res := s.send(hbCtx, provider, reg, push, b)
	close(stop)
	cancel()

	switch res.Kind {
	case Accepted:
		s.count("lockers.push.sent", b)
		return done
	case Rejected:
		s.count("lockers.push.rejected", b)
		if res.TokenInvalid {
			// Drop the credential only if it is still the one that failed.
			ictx := context.WithoutCancel(ctx)
			if err := s.st.InTx(ictx, func(tx store.Tx) error {
				_, err := tx.InvalidatePushCredential(item.Session, int32(b), regBytes)
				return err
			}); err != nil {
				return s.failed(ctx, b, c, "store unavailable")
			}
			return done
		}
		s.count("lockers.push.deadlettered", b)
		return sched.Outcome{Action: sched.Park, Reason: reason(res.Reason)}
	}
	s.count("lockers.push.failed", b)
	return s.failed(ctx, b, c, res.Reason)
}

// failed applies the persisted retry budget. The store counts the attempt at
// claim, so the n-th failure parks when n >= MaxAttempts, else retries at
// now + min(base*2^(n-1), max).
func (s *Service) failed(ctx context.Context, b Backend, c store.Claim, why string) sched.Outcome {
	if ctx.Err() != nil {
		return sched.Outcome{Action: sched.Abandon}
	}
	attempt := int(c.Item.Attempts)
	if attempt >= s.cfg.MaxAttempts {
		s.count("lockers.push.deadlettered", b)
		return sched.Outcome{Action: sched.Park, Reason: reason(why)}
	}
	s.count("lockers.push.retried", b)
	return sched.Outcome{Action: sched.Retry, At: s.cfg.Clock.Now().Add(s.cfg.backoff(attempt - 1)), Reason: reason(why)}
}

// heartbeat renews the lease while a send is in flight (only then; an idle
// service has no timer).
func (s *Service) heartbeat(ctx context.Context, cancel context.CancelFunc, c store.Claim, stop <-chan struct{}) {
	t := time.NewTicker(heartbeat)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		case <-t.C:
			err := s.st.InTx(ctx, func(tx store.Tx) error { return tx.RenewWork(c, s.nowMs(), leaseDuration.Milliseconds()) })
			if errors.Is(err, store.ErrLeaseLost) {
				cancel() // another node owns it now
				return
			}
		}
	}
}

// send runs the provider under the send timeout, converting panics and a
// missed deadline into Retryable like Kotlin's catch-all.
func (s *Service) send(ctx context.Context, p Provider, reg *pushv1.PushRegistration, push *commonv1.Push, b Backend) (res Result) {
	started := time.Now()
	defer func() {
		if r := recover(); r != nil {
			res = Result{Kind: Retryable, Reason: "send panicked"}
		}
		outcome := map[ResultKind]string{Accepted: "accepted", Rejected: "rejected", Retryable: "retryable"}[res.Kind]
		s.cfg.Metrics.Observe("lockers.push.send.duration", time.Since(started).Seconds(), "backend", b.Tag(), "result", outcome)
	}()
	sctx, cancel := context.WithTimeout(ctx, s.cfg.SendTimeout)
	defer cancel()
	res = p.Send(sctx, reg, push)
	if res.Kind == 0 {
		res = Result{Kind: Retryable, Reason: "provider returned no result"}
	}
	if res.Kind == Retryable && errors.Is(sctx.Err(), context.DeadlineExceeded) {
		res.Reason = "Provider send deadline exceeded"
	}
	return res
}

// WakeHint wakes the running worker's partitions matching hint (a
// sched.Hint, e.g. from the Postgres wake listener). Service is a
// sched.WakeSink.
func (s *Service) WakeHint(hint string) {
	s.mu.Lock()
	w := s.worker
	s.mu.Unlock()
	if w != nil {
		w.WakeHint(hint)
	}
}

// RecoverAll re-reads the durable state of every assigned partition.
func (s *Service) RecoverAll() {
	s.mu.Lock()
	w := s.worker
	s.mu.Unlock()
	if w != nil {
		w.RecoverAll()
	}
}
