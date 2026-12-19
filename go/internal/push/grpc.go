package push

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/store"
)

// Public is the client-facing Push service (session-proof guarded). Register it
// on the public surface only.
func (s *Service) Public() pushv1.PushServer { return publicServer{s: s} }

// Gateway is the peer-facing PushGateway (SendPush). Register it on the peer
// (privileged) surface only.
func (s *Service) Gateway() pushv1.PushGatewayServer { return gatewayServer{s: s} }

// Admin is the operator PushAdmin. Register it on the privileged surface only;
// the host authenticates the x-admin-token header there.
func (s *Service) Admin() pushv1.PushAdminServer { return adminServer{s: s} }

type publicServer struct {
	pushv1.UnimplementedPushServer
	s *Service
}

// authorizeAndApply is one transaction: verify and consume the proof, then run
// the credential mutation. A rejected proof or a failed mutation yields ok=false
// (UNKNOWN_ERROR); an exhausted proof budget is a gRPC RESOURCE_EXHAUSTED.
func (p publicServer) authorizeAndApply(ctx context.Context, op string, req proto.Message, sid *commonv1.SessionId,
	apply func(tx store.Tx) (bool, error)) (bool, error) {
	var ok bool
	err := p.s.st.InTx(ctx, func(tx store.Tx) error {
		ok = false
		authorized, err := p.s.cfg.Authorizer.Authorize(ctx, tx, op, req, p.s.cfg.Clock.Now().UnixMilli())
		if errors.Is(err, store.ErrQuota) || errors.Is(err, signing.ErrProofCapacityExhausted) {
			return status.Error(codes.ResourceExhausted, "Outstanding session proof capacity exhausted")
		}
		if err != nil || !authorized {
			return nil
		}
		ok, err = apply(tx)
		if err != nil {
			ok = false
			return nil // Kotlin: mutation failures answer UNKNOWN_ERROR, the proof stays spent
		}
		return nil
	})
	if st, isStatus := status.FromError(err); isStatus && st.Code() == codes.ResourceExhausted {
		return false, err
	}
	return ok && err == nil, nil
}

func (p publicServer) RegisterSession(ctx context.Context, req *pushv1.RegisterSessionRequest) (*pushv1.RegisterSessionResponse, error) {
	fail := &pushv1.RegisterSessionResponse{Result: pushv1.RegisterSessionResponse_UNKNOWN_ERROR}
	sid := req.GetSessionId().GetRawValue()
	if req.GetCredentialRevision() <= 0 || len(sid) == 0 || req.GetRegistration() == nil {
		return fail, nil
	}
	backend := BackendOf(req.Registration)
	if backend == 0 {
		return fail, nil
	}
	encoded, err := proto.Marshal(req.Registration)
	if err != nil {
		return fail, nil
	}
	ok, err := p.authorizeAndApply(ctx, signing.OpRegisterPush, req, req.SessionId, func(tx store.Tx) (bool, error) {
		return tx.ApplyPushCredential(sid, int32(backend), encoded, req.CredentialRevision)
	})
	if err != nil {
		return nil, err
	}
	if !ok {
		return fail, nil
	}
	p.s.count("lockers.push.registrations", backend)
	return &pushv1.RegisterSessionResponse{Result: pushv1.RegisterSessionResponse_OK}, nil
}

func (p publicServer) UnregisterSession(ctx context.Context, req *pushv1.UnregisterSessionRequest) (*pushv1.UnregisterSessionResponse, error) {
	fail := &pushv1.UnregisterSessionResponse{Result: pushv1.UnregisterSessionResponse_UNKNOWN_ERROR}
	sid := req.GetSessionId().GetRawValue()
	if req.GetCredentialRevision() <= 0 || len(sid) == 0 {
		return fail, nil
	}
	ok, err := p.authorizeAndApply(ctx, signing.OpUnregisterPush, req, req.SessionId, func(tx store.Tx) (bool, error) {
		return tx.ApplyPushCredential(sid, int32(req.Backend), nil, req.CredentialRevision)
	})
	if err != nil {
		return nil, err
	}
	if !ok {
		return fail, nil
	}
	return &pushv1.UnregisterSessionResponse{Result: pushv1.UnregisterSessionResponse_OK}, nil
}

func (p publicServer) GetPushConfig(context.Context, *pushv1.GetPushConfigRequest) (*pushv1.GetPushConfigResponse, error) {
	cfg := &pushv1.PushConfig{}
	for _, b := range p.s.Supported() {
		cfg.Supported = append(cfg.Supported, b.Proto())
	}
	if prov := p.s.providers[BackendWebPush]; prov != nil {
		cfg.VapidPublicKey = prov.VapidPublicKey()
	}
	return &pushv1.GetPushConfigResponse{Result: pushv1.GetPushConfigResponse_OK, Config: cfg}, nil
}

// ---------- PushGateway ----------

type gatewayServer struct {
	pushv1.UnimplementedPushGatewayServer
	s *Service
}

func (g gatewayServer) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	fail := &pushv1.SendPushResponse{Result: pushv1.SendPushResponse_UNKNOWN_ERROR}
	sid := req.GetSessionId().GetRawValue()
	if len(sid) == 0 || req.GetPush() == nil || (len(req.DeliveryId) != 0 && (len(req.DeliveryId) < 16 || len(req.DeliveryId) > 64)) {
		return fail, nil
	}
	var touched Touched
	err := g.s.st.InTx(ctx, func(tx store.Tx) (err error) {
		touched, err = g.s.EnqueueTx(tx, g.s.nowMs(), []store.SessionID{sid}, req.Push, req.DeliveryId, "send-push")
		return err
	})
	if err != nil {
		return fail, nil // Kotlin catch-all; details stay out of the response
	}
	if wake := g.s.wakeFn(touched); wake != nil {
		wake()
	}
	return &pushv1.SendPushResponse{Result: pushv1.SendPushResponse_OK}, nil
}

// ---------- PushAdmin ----------

const (
	defaultDeadLetterLimit = 100
	maxDeadLetterLimit     = 256
	maxAdminIDs            = 256
	adminPage              = 128
)

type adminServer struct {
	pushv1.UnimplementedPushAdminServer
	s *Service
}

// counts returns queued (pending+leased) and dead-lettered rows per backend,
// computed on demand from indexed counts (no gauges, no polling).
func (a adminServer) counts(ctx context.Context) (queued, dead map[Backend]int64, err error) {
	queued, dead = map[Backend]int64{}, map[Backend]int64{}
	err = a.s.st.View(ctx, func(tx store.ReadTx) error {
		c, ok := tx.(store.WorkCounter)
		if !ok {
			return status.Error(codes.Unimplemented, "store cannot count work")
		}
		for _, b := range Backends {
			prefix := b.PartitionPrefix()
			q, err := c.CountWork(store.WorkCountQuery{Kind: store.KindPush, PartitionPrefix: prefix})
			if err != nil {
				return err
			}
			d, err := c.CountWork(store.WorkCountQuery{Kind: store.KindPush, PartitionPrefix: prefix, States: []store.WorkState{store.WorkParked}})
			if err != nil {
				return err
			}
			queued[b], dead[b] = q, d
		}
		return nil
	})
	return queued, dead, err
}

func backendCounts(m map[Backend]int64) (total int64, out []*pushv1.BackendCount) {
	for _, b := range Backends {
		if n := m[b]; n > 0 {
			total += n
			out = append(out, &pushv1.BackendCount{Backend: b.Proto(), Count: n})
		}
	}
	return total, out
}

func (a adminServer) GetQueueStats(ctx context.Context, _ *pushv1.GetQueueStatsRequest) (*pushv1.GetQueueStatsResponse, error) {
	q, d, err := a.counts(ctx)
	if err != nil {
		return nil, adminErr(err)
	}
	resp := &pushv1.GetQueueStatsResponse{}
	resp.Queued, resp.QueuedByBackend = backendCounts(q)
	resp.DeadLettered, resp.DeadLetteredByBackend = backendCounts(d)
	return resp, nil
}

func (a adminServer) DrainQueue(ctx context.Context, _ *pushv1.DrainQueueRequest) (*pushv1.DrainQueueResponse, error) {
	q, _, err := a.counts(ctx)
	if err != nil {
		return nil, adminErr(err)
	}
	total, _ := backendCounts(q)
	a.s.mu.Lock()
	w := a.s.worker
	a.s.mu.Unlock()
	if w != nil {
		w.RecoverAll() // re-reads durable state of every shard; no polling
	}
	return &pushv1.DrainQueueResponse{Drained: total}, nil
}

func (a adminServer) ListDeadLetters(ctx context.Context, req *pushv1.ListDeadLettersRequest) (*pushv1.ListDeadLettersResponse, error) {
	limit := int(req.GetLimit())
	switch {
	case limit <= 0:
		limit = defaultDeadLetterLimit
	case limit > maxDeadLetterLimit:
		limit = maxDeadLetterLimit
	}
	var items []store.WorkItem
	err := a.s.st.View(ctx, func(tx store.ReadTx) (err error) {
		items, err = tx.ListParked(store.KindPush, nil, limit)
		return err
	})
	if err != nil {
		return nil, adminErr(err)
	}
	resp := &pushv1.ListDeadLettersResponse{}
	for _, it := range items {
		resp.DeadLetters = append(resp.DeadLetters, deadLetterOf(it))
	}
	return resp, nil
}

func deadLetterOf(it store.WorkItem) *pushv1.DeadLetter {
	dl := &pushv1.DeadLetter{PushId: it.ID, Backend: backendOfPartition(it.Partition).Proto(), Attempts: it.Attempts,
		Reason: it.ParkedReason, DeadLetteredAt: int64(it.CompletedAt)}
	if len(it.Session) > 0 {
		dl.SessionId = &commonv1.SessionId{RawValue: it.Session}
	}
	push := new(commonv1.Push)
	if proto.Unmarshal(it.Payload, push) == nil {
		dl.Push = push
	}
	return dl
}

func (a adminServer) selected(ctx context.Context, ids [][]byte) ([]store.WorkID, error) {
	if len(ids) > maxAdminIDs {
		return nil, status.Error(codes.InvalidArgument, "At most 256 dead-letter identities per request")
	}
	for _, id := range ids {
		if len(id) < 1 || len(id) > 64 {
			return nil, status.Error(codes.InvalidArgument, "Invalid dead-letter identity")
		}
	}
	if len(ids) > 0 {
		out := make([]store.WorkID, len(ids))
		for i, id := range ids {
			out[i] = id
		}
		return out, nil
	}
	return nil, nil
}

// forEachParked visits the selected dead letters, or every one in id order in
// bounded pages, each handled in its own transaction.
func (a adminServer) forEachParked(ctx context.Context, ids [][]byte, visit func(ctx context.Context, id store.WorkID) (bool, error)) (int64, error) {
	explicit, err := a.selected(ctx, ids)
	if err != nil {
		return 0, err
	}
	var n int64
	handle := func(id store.WorkID) error {
		did, err := visit(ctx, id)
		if err != nil {
			return adminErr(err)
		}
		if did {
			n++
		}
		return nil
	}
	if explicit != nil {
		for _, id := range explicit {
			if err := handle(id); err != nil {
				return n, err
			}
		}
		return n, nil
	}
	var after store.WorkID
	for {
		var page []store.WorkItem
		if err := a.s.st.View(ctx, func(tx store.ReadTx) (err error) {
			page, err = tx.ListParked(store.KindPush, after, adminPage)
			return err
		}); err != nil {
			return n, adminErr(err)
		}
		for _, it := range page {
			if err := handle(it.ID); err != nil {
				return n, err
			}
		}
		if len(page) < adminPage {
			return n, nil
		}
		after = page[len(page)-1].ID
	}
}

// noopWaker backs replay when this node runs no worker.
type noopWaker struct{}

func (noopWaker) Wake(string) {}

func (a adminServer) RetryDeadLetters(ctx context.Context, req *pushv1.RetryDeadLettersRequest) (*pushv1.RetryDeadLettersResponse, error) {
	window := a.s.cfg.RetryWindow
	a.s.mu.Lock()
	var waker sched.Waker = noopWaker{}
	if a.s.worker != nil {
		waker = a.s.worker
	}
	a.s.mu.Unlock()
	n, err := a.forEachParked(ctx, req.PushIds, func(ctx context.Context, id store.WorkID) (bool, error) {
		var it *store.WorkItem
		err := a.s.st.View(ctx, func(tx store.ReadTx) (err error) { it, err = tx.GetWork(store.KindPush, id); return err })
		if err != nil || it == nil || it.State != store.WorkParked {
			return false, err
		}
		created := time.UnixMilli(int64(it.CreatedAt))
		// Past the automatic retry window a dead letter needs a new delivery identity.
		if a.s.cfg.Clock.Now().Sub(created) >= window {
			return false, nil
		}
		err = sched.ReplayParked(ctx, a.s.st, a.s.cfg.Clock, waker, store.KindPush, id, created.Add(window))
		if errors.Is(err, store.ErrNotFound) {
			return false, nil // raced with another operator
		}
		return err == nil, err
	})
	if err != nil {
		return nil, err
	}
	return &pushv1.RetryDeadLettersResponse{Retried: n}, nil
}

func (a adminServer) PurgeDeadLetters(ctx context.Context, req *pushv1.PurgeDeadLettersRequest) (*pushv1.PurgeDeadLettersResponse, error) {
	n, err := a.forEachParked(ctx, req.PushIds, func(ctx context.Context, id store.WorkID) (bool, error) {
		err := a.s.st.InTx(ctx, func(tx store.Tx) error { return tx.DiscardParked(store.KindPush, id, a.s.nowMs()) })
		if errors.Is(err, store.ErrNotFound) {
			return false, nil
		}
		return err == nil, err
	})
	if err != nil {
		return nil, err
	}
	return &pushv1.PurgeDeadLettersResponse{Purged: n}, nil
}

func adminErr(err error) error {
	if _, ok := status.FromError(err); ok {
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	return status.Error(codes.Internal, "push admin: storage failure")
}
