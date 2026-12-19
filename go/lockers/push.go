package lockers

import (
	"context"
	"errors"
	"sync/atomic"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	broadcastv1 "github.com/latenighthack/lockers/go/gen/broadcast/v1"
	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
	"github.com/latenighthack/lockers/go/internal/push"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/testhooks"
)

type pushImpl struct {
	pub   pushv1.PushServer
	gw    pushv1.PushGatewayServer
	admin pushv1.PushAdminServer
	bc    broadcastv1.BroadcastAdminServer
}

// pushBridge is registered once in New and answers UNIMPLEMENTED until a push
// service is attached (storage is opened later).
type pushBridge struct {
	pushv1.UnimplementedPushServer
	pushv1.UnimplementedPushGatewayServer
	pushv1.UnimplementedPushAdminServer
	broadcastv1.UnimplementedBroadcastAdminServer
	impl atomic.Pointer[pushImpl]
}

var (
	_ pushv1.PushServer                = (*pushBridge)(nil)
	_ pushv1.PushGatewayServer         = (*pushBridge)(nil)
	_ pushv1.PushAdminServer           = (*pushBridge)(nil)
	_ broadcastv1.BroadcastAdminServer = (*pushBridge)(nil)
)

func (b *pushBridge) set(s *push.Service, notify push.InboxNotifier) {
	if s == nil {
		b.impl.Store(nil)
		return
	}
	b.impl.Store(&pushImpl{pub: s.Public(), gw: s.Gateway(), admin: s.Admin(), bc: s.Broadcast(notify)})
}

func (b *pushBridge) get() (*pushImpl, error) {
	if i := b.impl.Load(); i != nil {
		return i, nil
	}
	return nil, status.Error(codes.Unimplemented, "push is not available")
}

func (b *pushBridge) RegisterSession(ctx context.Context, r *pushv1.RegisterSessionRequest) (*pushv1.RegisterSessionResponse, error) {
	i, err := b.get()
	if err != nil {
		return nil, err
	}
	return i.pub.RegisterSession(ctx, r)
}
func (b *pushBridge) UnregisterSession(ctx context.Context, r *pushv1.UnregisterSessionRequest) (*pushv1.UnregisterSessionResponse, error) {
	i, err := b.get()
	if err != nil {
		return nil, err
	}
	return i.pub.UnregisterSession(ctx, r)
}
func (b *pushBridge) GetPushConfig(ctx context.Context, r *pushv1.GetPushConfigRequest) (*pushv1.GetPushConfigResponse, error) {
	i, err := b.get()
	if err != nil {
		return nil, err
	}
	return i.pub.GetPushConfig(ctx, r)
}
func (b *pushBridge) SendPush(ctx context.Context, r *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	i, err := b.get()
	if err != nil {
		return nil, err
	}
	return i.gw.SendPush(ctx, r)
}
func (b *pushBridge) GetQueueStats(ctx context.Context, r *pushv1.GetQueueStatsRequest) (*pushv1.GetQueueStatsResponse, error) {
	i, err := b.get()
	if err != nil {
		return nil, err
	}
	return i.admin.GetQueueStats(ctx, r)
}
func (b *pushBridge) DrainQueue(ctx context.Context, r *pushv1.DrainQueueRequest) (*pushv1.DrainQueueResponse, error) {
	i, err := b.get()
	if err != nil {
		return nil, err
	}
	return i.admin.DrainQueue(ctx, r)
}
func (b *pushBridge) ListDeadLetters(ctx context.Context, r *pushv1.ListDeadLettersRequest) (*pushv1.ListDeadLettersResponse, error) {
	i, err := b.get()
	if err != nil {
		return nil, err
	}
	return i.admin.ListDeadLetters(ctx, r)
}
func (b *pushBridge) RetryDeadLetters(ctx context.Context, r *pushv1.RetryDeadLettersRequest) (*pushv1.RetryDeadLettersResponse, error) {
	i, err := b.get()
	if err != nil {
		return nil, err
	}
	return i.admin.RetryDeadLetters(ctx, r)
}
func (b *pushBridge) PurgeDeadLetters(ctx context.Context, r *pushv1.PurgeDeadLettersRequest) (*pushv1.PurgeDeadLettersResponse, error) {
	i, err := b.get()
	if err != nil {
		return nil, err
	}
	return i.admin.PurgeDeadLetters(ctx, r)
}
func (b *pushBridge) Broadcast(ctx context.Context, r *broadcastv1.BroadcastRequest) (*broadcastv1.BroadcastResponse, error) {
	i, err := b.get()
	if err != nil {
		return nil, err
	}
	return i.bc.Broadcast(ctx, r)
}

// buildPushProviders turns Config.Push into providers: real APNs/FCM/Web Push when
// configured, otherwise (unless disabled) dev sinks that record attempts.
func buildPushProviders(cfg PushConfig) ([]push.Provider, []*push.Sink, error) {
	var out []push.Provider
	var sinks []*push.Sink
	real := false
	apns, err := push.NewAPNSProvider(cfg.APNS)
	if err != nil {
		return nil, nil, err
	}
	fcm, err := push.NewFCMProvider(cfg.FCM)
	if err != nil {
		return nil, nil, err
	}
	web, err := push.NewWebPushProvider(cfg.WebPush)
	if err != nil {
		return nil, nil, err
	}
	for _, p := range []push.Provider{apns, fcm, web} {
		if p.Configured() {
			real = true
			out = append(out, p)
		}
	}
	if !real && !cfg.DisableSink {
		for _, b := range push.Backends {
			s := push.NewSink(b)
			if f := testhooks.PushSinkScript; f != nil {
				s.Script = f
			}
			sinks = append(sinks, s)
			out = append(out, s)
		}
	}
	return out, sinks, nil
}

// attachPush builds, starts and registers the push service on st. The
// storage-integration step of Host.Open calls it once the domain store exists
// (the host does not own a store.Store yet). The returned service implements
// push.PushPolicy for the delivery layer; notify (optional) announces broadcast
// inbox rows to live streams.
func (h *Host) attachPush(ctx context.Context, st store.Store, notify push.InboxNotifier) (*push.Service, error) {
	if h.pushSvc != nil {
		return nil, errors.New("lockers: push already attached")
	}
	providers, sinks, err := buildPushProviders(h.cfg.Push)
	if err != nil {
		return nil, err
	}
	pc := h.cfg.Push
	cfg := push.Config{
		MaxAttempts: pc.MaxAttempts, BaseDelay: pc.BaseDelay, MaxDelay: pc.MaxDelay,
		SendConcurrencyPerBackend: pc.SendConcurrencyPerBackend, SendTimeout: pc.SendTimeout,
		MaxPendingPerSession: pc.MaxPendingPerSession, WorkerDisabled: pc.WorkerDisabled,
		Providers: providers, Clock: schedClock{h.cfg.Clock}, Metrics: h.cfg.Metrics,
	}
	if h.cluster != nil {
		// Each push partition has one owner cluster-wide (assigned by
		// ownership handoff); claims carry its fence.
		cfg.Fence, cfg.OnOwnerLost = h.cluster.fence, h.cluster.verify
		if n := h.cluster.node.Load(); n != nil {
			cfg.WorkerID = n.OwnerID()
		}
	}
	svc, err := push.New(st, cfg)
	if err != nil {
		return nil, err
	}
	if err := svc.Start(ctx); err != nil {
		return nil, err
	}
	h.pushSvc, h.pushSinks = svc, sinks
	h.pushBridge.set(svc, notify)
	return svc, nil
}

// PushSinkAttempts returns the dev sink's recorded delivery attempts (empty when
// real providers are configured or the sink is disabled).
func (h *Host) PushSinkAttempts() []push.SinkAttempt {
	var out []push.SinkAttempt
	for _, s := range h.pushSinks {
		out = append(out, s.Attempts()...)
	}
	return out
}
