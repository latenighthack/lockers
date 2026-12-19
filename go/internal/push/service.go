package push

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
	"github.com/latenighthack/lockers/go/internal/store"
)

const (
	maxClaimLanes   = 64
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
	sems      map[Backend]chan struct{}
	// saturated records that a drain stopped for lack of capacity, so a
	// finishing send must re-wake the partition (otherwise it stays quiet).
	saturated map[Backend]*atomic.Bool

	mu       sync.Mutex
	started  bool
	stopped  bool
	ctx      context.Context
	cancel   context.CancelFunc
	unsub    []func()
	inflight sync.WaitGroup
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
	s := &Service{cfg: cfg, st: st, providers: map[Backend]Provider{}, sems: map[Backend]chan struct{}{},
		saturated: map[Backend]*atomic.Bool{}}
	for _, p := range cfg.Providers {
		if p == nil || !p.Configured() || !p.Backend().valid() {
			continue
		}
		b := p.Backend()
		if _, dup := s.providers[b]; dup {
			return nil, fmt.Errorf("push: duplicate provider for backend %s", b.Tag())
		}
		s.providers[b] = p
		s.sems[b] = make(chan struct{}, cfg.SendConcurrencyPerBackend)
		s.saturated[b] = new(atomic.Bool)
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

// Start subscribes the workers and runs one startup drain per backend so work
// persisted before a restart resumes. After that nothing runs until a wake or a
// store due time.
func (s *Service) Start(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started || s.stopped {
		return errors.New("push: service already started or stopped")
	}
	s.started = true
	if s.cfg.WorkerDisabled {
		return nil
	}
	for _, b := range s.Supported() {
		b := b
		s.unsub = append(s.unsub, s.cfg.Waker.Subscribe(b.Partition(), func(context.Context) { s.drain(b) }))
	}
	for _, b := range s.Supported() {
		s.cfg.Waker.Wake(b.Partition())
	}
	return nil
}

// Stop stops claiming, cancels in-flight sends (their leases are released for
// retry) and closes the providers.
func (s *Service) Stop(ctx context.Context) error {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return nil
	}
	s.stopped = true
	unsub := s.unsub
	s.unsub = nil
	s.mu.Unlock()
	for _, u := range unsub {
		u()
	}
	s.cancel()
	done := make(chan struct{})
	go func() { s.inflight.Wait(); close(done) }()
	var errs []error
	select {
	case <-done:
	case <-ctx.Done():
		errs = append(errs, ctx.Err())
	}
	for _, p := range s.providers {
		errs = append(errs, p.Close())
	}
	return errors.Join(errs...)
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
func (s *Service) EnqueueTx(tx store.Tx, now store.UnixMillis, sessions []store.SessionID, p *commonv1.Push, deliveryID []byte, cause string) (map[Backend]int, error) {
	payload, err := proto.Marshal(p)
	if err != nil {
		return nil, store.Invalid("push payload")
	}
	counter, _ := tx.(store.WorkCounter)
	touched := map[Backend]int{}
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
				Kind: store.KindPush, ID: id, Partition: b.Partition(), Session: session, Payload: payload,
				Cause: cause, NotBefore: now, Deadline: now + store.UnixMillis(s.cfg.RetryWindow.Milliseconds()),
				MaxAttempts: int32(s.cfg.MaxAttempts), RetainFor: retainFor(stable, s.cfg),
			}, now)
			if err != nil {
				return nil, err
			}
			if existing == nil {
				touched[b]++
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

func (s *Service) wakeFn(touched map[Backend]int) func() {
	if len(touched) == 0 {
		return nil
	}
	return func() {
		for b, n := range touched {
			for i := 0; i < n; i++ {
				s.count("lockers.push.enqueued", b)
			}
			s.cfg.Waker.Wake(b.Partition())
		}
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

// ---------- worker ----------

func (s *Service) drain(b Backend) {
	if s.ctx.Err() != nil {
		return
	}
	sem := s.sems[b]
	sat := s.saturated[b]
	sat.Store(false)
	for s.ctx.Err() == nil {
		free := cap(sem) - len(sem)
		if free == 0 {
			sat.Store(true)
			break
		}
		n := min(free, maxClaimLanes)
		claims, err := s.claim(b, n)
		if err != nil {
			// A failed claim is retried by the next wake or the due timer below,
			// never by a tight loop.
			s.armAt(b, s.cfg.Clock.Now().Add(250*time.Millisecond))
			return
		}
		for _, c := range claims {
			sem <- struct{}{}
			s.inflight.Add(1)
			go s.run(b, c)
		}
		if len(claims) < n {
			break // nothing more is due
		}
	}
	s.arm(b)
}

func (s *Service) claim(b Backend, n int) ([]store.Claim, error) {
	var claims []store.Claim
	err := s.st.InTx(s.ctx, func(tx store.Tx) error {
		var err error
		claims, err = tx.ClaimDue(store.ClaimRequest{Partition: b.Partition(), Kinds: pushKinds, Owner: s.cfg.WorkerID,
			Now: s.nowMs(), LeaseFor: leaseMillis, MaxLanes: n, PerLane: 1})
		return err
	})
	return claims, err
}

// arm schedules one timer for the next stored due time (a retry or a lease left
// by a dead worker). Due-now work is capacity-bound and continues on completion.
func (s *Service) arm(b Backend) {
	var due store.UnixMillis
	var ok bool
	err := s.st.View(s.ctx, func(tx store.ReadTx) (err error) {
		due, ok, err = tx.NextDue(b.Partition(), pushKinds)
		return err
	})
	if err != nil {
		s.armAt(b, s.cfg.Clock.Now().Add(250*time.Millisecond))
		return
	}
	if ok && due > s.nowMs() {
		s.cfg.Waker.Schedule(b.Partition(), time.UnixMilli(int64(due)))
	}
}

func (s *Service) armAt(b Backend, at time.Time) {
	if s.ctx.Err() == nil {
		s.cfg.Waker.Schedule(b.Partition(), at)
	}
}

func (s *Service) run(b Backend, c store.Claim) {
	defer s.inflight.Done()
	defer func() {
		<-s.sems[b]
		if s.saturated[b].Load() && s.ctx.Err() == nil {
			s.cfg.Waker.Wake(b.Partition())
		}
	}()
	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	stop := make(chan struct{})
	defer close(stop)
	go s.heartbeat(ctx, cancel, c, stop)
	s.process(ctx, b, c)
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
			err := s.st.InTx(ctx, func(tx store.Tx) error { return tx.RenewWork(c, s.nowMs(), leaseMillis) })
			if errors.Is(err, store.ErrLeaseLost) {
				cancel() // another node owns it now
				return
			}
		}
	}
}

func reason(r string) string {
	if len(r) > maxReasonBytes {
		r = r[:maxReasonBytes]
	}
	if r == "" {
		r = "unspecified"
	}
	return r
}

func (s *Service) process(ctx context.Context, b Backend, c store.Claim) {
	item := c.Item
	provider := s.providers[b]
	if len(item.Session) == 0 || provider == nil {
		s.settle(b, c, func(tx store.Tx) error { return tx.CompleteWork(c, s.nowMs()) })
		return
	}
	var reg *pushv1.PushRegistration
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
		s.retryOrPark(b, c, "store unavailable")
		return
	}
	if regBytes != nil {
		reg = new(pushv1.PushRegistration)
		if proto.Unmarshal(regBytes, reg) != nil {
			reg = nil
		}
	}
	if reg == nil || BackendOf(reg) != b {
		// No credential (unregistered, invalidated or undecodable): drop.
		s.settle(b, c, func(tx store.Tx) error { return tx.CompleteWork(c, s.nowMs()) })
		return
	}
	push := new(commonv1.Push)
	if proto.Unmarshal(item.Payload, push) != nil {
		s.settle(b, c, func(tx store.Tx) error { return tx.ParkWork(c, "undecodable push payload", s.nowMs()) })
		s.count("lockers.push.deadlettered", b)
		return
	}

	res := s.send(ctx, provider, reg, push, b)
	switch res.Kind {
	case Accepted:
		if s.settle(b, c, func(tx store.Tx) error { return tx.CompleteWork(c, s.nowMs()) }) {
			s.count("lockers.push.sent", b)
		}
	case Rejected:
		s.count("lockers.push.rejected", b)
		if res.TokenInvalid {
			s.settle(b, c, func(tx store.Tx) error {
				if _, err := tx.InvalidatePushCredential(item.Session, int32(b), regBytes); err != nil {
					return err
				}
				return tx.CompleteWork(c, s.nowMs())
			})
		} else {
			s.deadLetter(b, c, res.Reason)
		}
	default:
		s.count("lockers.push.failed", b)
		s.retryOrPark(b, c, res.Reason)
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

func (s *Service) deadLetter(b Backend, c store.Claim, why string) {
	if s.settle(b, c, func(tx store.Tx) error { return tx.ParkWork(c, reason(why), s.nowMs()) }) {
		s.count("lockers.push.deadlettered", b)
	}
}

// retryOrPark applies the persisted retry budget: the store counts the attempt
// at claim, so the n-th failure parks when n >= MaxAttempts, else retries at
// now + min(base*2^(n-1), max) as a concrete stored due time.
func (s *Service) retryOrPark(b Backend, c store.Claim, why string) {
	attempt := int(c.Item.Attempts)
	if s.ctx.Err() != nil {
		// Shutting down: hand the lease back for an immediate retry.
		s.settle(b, c, func(tx store.Tx) error { return tx.RetryWork(c, s.nowMs(), "worker stopped") })
		return
	}
	if attempt >= s.cfg.MaxAttempts {
		s.deadLetter(b, c, why)
		return
	}
	at := s.nowMs() + store.UnixMillis(s.cfg.backoff(attempt-1).Milliseconds())
	if s.settle(b, c, func(tx store.Tx) error { return tx.RetryWork(c, at, reason(why)) }) {
		s.count("lockers.push.retried", b)
		s.cfg.Waker.Schedule(b.Partition(), time.UnixMilli(int64(at)))
	}
}

// settle runs a state transition under the claim's lease token; a lost lease
// (reclaimed after expiry) is not an error, it just means someone else owns the row.
func (s *Service) settle(_ Backend, _ store.Claim, f func(store.Tx) error) bool {
	ctx := s.ctx
	if ctx.Err() != nil { // finishing during shutdown must still persist the outcome
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
	}
	return s.st.InTx(ctx, f) == nil
}
