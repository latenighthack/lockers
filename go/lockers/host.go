package lockers

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"

	ktbuf "github.com/latenighthack/ktbuf/go"

	"github.com/latenighthack/lockers/go/internal/hostidle"
	"github.com/latenighthack/lockers/go/internal/push"
	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/postgres"
	"github.com/latenighthack/lockers/go/internal/telemetry"
	"github.com/latenighthack/lockers/go/internal/testhooks"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	"github.com/latenighthack/lockers/go/internal/cluster"
	"github.com/latenighthack/lockers/go/internal/room"
)

const (
	defaultMaxMessageBytes       = 8 * 1024 * 1024
	defaultMaxLockerPayloadBytes = 1024 * 1024
	// AdminTokenHeader and PeerTokenHeader match the Kotlin server.
	AdminTokenHeader = "x-admin-token"
	PeerTokenHeader  = "x-lockers-peer-token"
)

type state int32

const (
	stateNew state = iota
	stateOpen
	stateClosed
)

// Host is an embeddable Lockers server.
type Host struct {
	cfg Config

	public      *ktbuf.Server
	privileged  *ktbuf.Server
	mux         *http.ServeMux
	privHandler http.Handler
	tracing     *telemetry.Tracing

	mu      sync.Mutex
	state   state
	exts    []Extension
	names   map[string]bool
	ready   atomic.Bool
	db      *hostDB
	sched   *scheduler
	room    *room.Service
	session *sessionLayer
	cancel  context.CancelFunc
	started []Extension

	listener *postgres.Listener
	cluster  *clusterLayer
	wakes    wakeFanout
	expiry   *expiryRunner
	owned    *ownedScheduler // HostDeps.Owned in cluster mode

	pushBridge *pushBridge
	pushSvc    *push.Service
	pushSinks  []*push.Sink
}

// New builds a host. No storage is opened until Open.
func New(cfg Config) (*Host, error) {
	if cfg.Storage == "" {
		cfg.Storage = StorageMemory
	}
	switch cfg.Storage {
	case StorageMemory, StorageSQLite, StoragePostgres:
	default:
		return nil, fmt.Errorf("lockers: unknown storage %q", cfg.Storage)
	}
	if cfg.Limits.MaxMessageBytes <= 0 {
		cfg.Limits.MaxMessageBytes = defaultMaxMessageBytes
	}
	if cfg.Limits.MaxLockerPayloadBytes <= 0 {
		cfg.Limits.MaxLockerPayloadBytes = defaultMaxLockerPayloadBytes
	}
	if err := cfg.Limits.Validate(); err != nil {
		return nil, err
	}
	cfg.Limits = cfg.Limits.withDefaults()
	if cfg.Clock == nil {
		cfg.Clock = SystemClock{}
	}
	if cfg.Metrics == nil {
		cfg.Metrics = noopMetrics{}
	}
	tracing := telemetry.New(cfg.Telemetry.TracerProvider, cfg.Telemetry.Propagator)
	if tracing != nil {
		cfg.Metrics = tracing.WrapMetrics(cfg.Metrics)
	}
	h := &Host{cfg: cfg, names: map[string]bool{}, mux: http.NewServeMux(), tracing: tracing}

	opts := []ktbuf.Option{ktbuf.WithMaxMessageBytes(cfg.Limits.MaxMessageBytes)}
	if cfg.APIGatewayPaths {
		opts = append(opts, ktbuf.WithAPIGatewayPaths())
	}
	if len(cfg.AllowedOrigins) > 0 {
		opts = append(opts, ktbuf.WithAllowedOrigins(cfg.AllowedOrigins...))
	}
	h.public = ktbuf.NewServer(opts...)
	h.privileged = ktbuf.NewServer(append(opts, ktbuf.WithAuthenticator(h.authenticatePrivileged))...)

	if cfg.Cluster != nil {
		cl, err := newClusterLayer(cfg)
		if err != nil {
			return nil, err
		}
		h.cluster = cl
	}
	h.room = newRoomService(cfg, h.cluster, tracing)
	h.session = newSessionLayer(cfg, h.cluster)
	h.pushBridge = &pushBridge{}
	registerPublic(h.public, h.room, h.session, h.pushBridge)
	registerPrivileged(h.privileged, h.room, h.session, h.pushBridge, h.cluster)

	h.mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	h.mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if err := h.readiness(); err != nil {
			http.Error(w, "not ready: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	})
	if cfg.MetricsHandler != nil {
		h.mux.Handle("/metrics", cfg.MetricsHandler)
	}
	h.mux.Handle("/", tracing.Middleware(h.public))
	h.privHandler = tracing.Middleware(h.privileged)
	return h, nil
}

// authenticatePrivileged mirrors Kotlin monolithAdmin/monolithPeer: peer
// services need the peer token, admin (and extension privileged) services need
// the admin token. An unset token rejects every call (Kotlin does not mount the
// routes, which clients see as 404).
func (h *Host) authenticatePrivileged(ctx context.Context) (context.Context, error) {
	full, _ := grpc.Method(ctx)
	service := ""
	if len(full) > 1 {
		service = full[1:]
		for i := len(service) - 1; i >= 0; i-- {
			if service[i] == '/' {
				service = service[:i]
				break
			}
		}
	}
	header, required, what := AdminTokenHeader, h.cfg.AdminToken, "administrator"
	if peerServices[service] {
		header, required, what = PeerTokenHeader, h.cfg.PeerToken, "peer"
	}
	var presented string
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if v := md.Get(header); len(v) > 0 {
			presented = v[0]
		}
	}
	if required == "" || subtle.ConstantTimeCompare([]byte(required), []byte(presented)) != 1 {
		return ctx, status.Error(codes.Unauthenticated, "Invalid "+what+" credential")
	}
	// A credentialed peer's forwarded Room write stops after this hop.
	if service == roomv1.Room_ServiceDesc.ServiceName {
		if r, ok := ktbuf.RequestFromContext(ctx); ok && r.URL.Query().Get(cluster.ForwardedParam) == "1" {
			ctx = room.WithForwarded(ctx)
		}
	}
	return ctx, nil
}

// Register adds an extension. It must be called before Open.
func (h *Host) Register(ext Extension) (err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.state != stateNew {
		return errors.New("lockers: Register after Open")
	}
	name := ext.Name()
	if name == "" || name == "lockers" || h.names[name] {
		return fmt.Errorf("lockers: invalid or duplicate extension name %q", name)
	}
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("lockers: extension %s: %v", name, r)
		}
	}()
	if err := ext.Register(registrar{h}); err != nil {
		return fmt.Errorf("lockers: extension %s: %w", name, err)
	}
	h.names[name] = true
	h.exts = append(h.exts, ext)
	return nil
}

type registrar struct{ h *Host }

func (r registrar) GRPC(desc *grpc.ServiceDesc, impl any) { r.h.public.RegisterService(desc, impl) }
func (r registrar) Privileged(desc *grpc.ServiceDesc, impl any) {
	r.h.privileged.RegisterService(desc, impl)
}
func (r registrar) HTTP(pattern string, handler http.Handler) { r.h.mux.Handle(pattern, handler) }

// Open opens storage, migrates (Lockers, then extensions), starts extensions
// and marks the host ready. Failure leaves the host closed.
func (h *Host) Open(ctx context.Context) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.state != stateNew {
		return errors.New("lockers: Open called twice")
	}
	h.state = stateOpen
	if err := h.open(ctx); err != nil {
		h.closeLocked(context.Background())
		return err
	}
	h.ready.Store(true)
	return nil
}

func (h *Host) open(ctx context.Context) error {
	db, dialect, err := openDB(ctx, h.cfg)
	if err != nil {
		return err
	}
	h.db = db
	// The Lockers domain schema is migrated by openDB (component "lockers").
	for _, ext := range h.exts {
		if err := db.migrate(ctx, ext.Name(), h.cfg.Storage, ext.Migrations(), h.cfg.Clock); err != nil {
			return err
		}
	}
	runCtx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	h.sched = newScheduler(runCtx, h.cfg.Clock, h.cfg.Metrics)
	h.registerGauges()
	st := db.store()
	if h.cluster != nil {
		if err := h.cluster.open(ctx, st, h.cfg.DSN); err != nil {
			return fmt.Errorf("lockers: cluster: %w", err)
		}
	}
	// Work committed by this process wakes its own workers after commit
	// (coalesced); on Postgres the listener below carries other nodes' wakes.
	st.SetOnCommit(h.wakes.wakePartitions)
	if f := testhooks.AfterCommit; f != nil {
		st.SetCommitHook(f)
	}
	// Retention: one timer, armed only while expiring rows exist.
	h.expiry = startExpiry(runCtx, st, h.cfg.Clock, h.cfg.Metrics, h.cluster != nil)
	// The expiry worker hears its partition's hint: in a cluster, non-owners
	// forward due expiries to the single owner with it.
	h.wakes.add(h.expiry.w)
	if h.cluster != nil {
		h.owned = newOwnedScheduler(runCtx, h.cfg.Clock, h.cfg.Metrics, st)
		h.wakes.add(h.owned)
	}
	// Push attaches to the domain store before delivery starts, so every
	// offline delivery reaches the push policy; its broadcast fans out to live
	// streams through the session layer's acceptor.
	// Owner-only access: Config.AccessPolicy plus extension providers.
	policy := h.accessPolicy()
	h.room.SetAccessPolicy(policy)
	h.session.session.SetAccessPolicy(policy)
	h.session.access = policy
	if err := h.session.open(runCtx, st, h.cfg, func(st store.Store) error {
		svc, err := h.attachPush(runCtx, st, h.session.acceptor)
		if err != nil {
			return fmt.Errorf("lockers: attach push: %w", err)
		}
		h.session.acceptor.SetPush(svc)
		return nil
	}); err != nil {
		return err
	}
	h.wakes.add(h.session.worker.Sched())
	if h.pushSvc != nil {
		h.wakes.add(h.pushSvc)
	}
	// Room commits share the domain store and wake delivery after commit.
	h.room.SetWake(h.session.wakeDelivery)
	if err := h.room.Start(runCtx, st); err != nil {
		return err
	}
	if dialect == DialectPostgres {
		if err := h.listen(ctx, runCtx); err != nil {
			return err
		}
	}
	if h.cluster != nil {
		if err := h.cluster.start(ctx, h); err != nil {
			return fmt.Errorf("lockers: cluster: %w", err)
		}
	}
	dom := &Domain{h: h}
	var owned WorkScheduler = h.sched
	if h.owned != nil {
		owned = h.owned
	}
	deps := HostDeps{DB: db, Dialect: dialect, Clock: h.cfg.Clock, Wake: h.sched, Owned: owned, Lockers: dom, Domain: dom, Metrics: h.cfg.Metrics}
	for _, ext := range h.exts {
		if err := ext.Start(runCtx, deps); err != nil {
			return fmt.Errorf("lockers: start %s: %w", ext.Name(), err)
		}
		h.started = append(h.started, ext)
	}
	return nil
}

// listen starts the Postgres wake listener and waits until it is subscribed;
// its ready signal recovers every assigned partition, covering work
// committed before the subscription.
func (h *Host) listen(ctx, runCtx context.Context) error {
	h.listener = postgres.NewListener(postgres.ListenerConfig{DSN: h.cfg.DSN, Sink: &h.wakes})
	ready := h.listener.Start(runCtx)
	select {
	case <-ready:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("lockers: postgres wake listener: %w", ctx.Err())
	}
}

// domainStore is the Lockers domain store (nil before Open).
func (h *Host) domainStore() store.Store {
	if h.db == nil {
		return nil
	}
	return h.db.store()
}

// storeStats reports the domain store's SQL statement counter.
func (h *Host) storeStats() store.Stats {
	if h.db == nil {
		return store.Stats{}
	}
	return h.db.store().Stats()
}

// workers lists the host's domain sched.Workers: retention, the extension
// schedulers, delivery, push and the room agent worker.
func (h *Host) workers() []*sched.Worker {
	var ws []*sched.Worker
	if h.expiry != nil {
		ws = append(ws, h.expiry.w)
	}
	if h.sched != nil {
		ws = append(ws, h.sched.w)
	}
	if h.owned != nil {
		ws = append(ws, h.owned.s.w)
	}
	if h.session != nil && h.session.worker != nil {
		ws = append(ws, h.session.worker.Sched())
	}
	if h.pushSvc != nil {
		if w := h.pushSvc.Sched(); w != nil {
			ws = append(ws, w)
		}
	}
	if h.room != nil {
		if w := h.room.AgentSched(); w != nil {
			ws = append(ws, w)
		}
	}
	return ws
}

// lockerstest.WaitIdle reaches waitIdle through this hook; it is not public API.
func init() { hostidle.WaitIdle = func(h any) { h.(*Host).waitIdle() } }

// waitIdle is a deterministic quiescence barrier (idle-silence tests): it
// returns once every domain worker has no partition queued or draining and
// delivery has no room in flight, and a full pass over them saw no new wake
// or drain (one worker's drain can wake another's partition). Startup
// recovery, in particular, has finished on every worker. Armed timers are
// left alone. Call it after Open, not concurrently with Open or Shutdown.
func (h *Host) waitIdle() {
	activity := func(ws []*sched.Worker) (n uint64) {
		for _, w := range ws {
			st := w.Stats()
			n += st.Wakes + st.Drains
		}
		return n
	}
	for {
		ws := h.workers()
		before := activity(ws)
		for _, w := range ws {
			w.WaitIdle()
		}
		if h.session != nil && h.session.worker != nil {
			_ = h.session.worker.WaitLanes(context.Background())
		}
		if activity(ws) == before {
			return
		}
	}
}

// Handler is the public ktbuf handler (Session, Room, Push, extension services,
// extension HTTP routes, /healthz, /readyz).
func (h *Host) Handler() http.Handler { return h.mux }

// PrivilegedHandler serves admin and peer services. Bind it to an internal listener.
func (h *Host) PrivilegedHandler() http.Handler { return h.privHandler }

// Ready reports whether Open completed and Shutdown has not begun.
func (h *Host) Ready() bool { return h.readiness() == nil }

// readiness explains Ready: storage open and, in cluster mode, usable routes
// and valid authority (cluster.Node.Ready).
func (h *Host) readiness() error {
	if !h.ready.Load() {
		return errors.New("storage not open")
	}
	if h.cluster != nil {
		return h.cluster.ready()
	}
	return nil
}

// Shutdown stops extensions (reverse order), the scheduler and storage.
func (h *Host) Shutdown(ctx context.Context) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.state == stateClosed {
		return nil
	}
	return h.closeLocked(ctx)
}

func (h *Host) closeLocked(ctx context.Context) error {
	h.state = stateClosed
	h.ready.Store(false)
	var errs []error
	for i := len(h.started) - 1; i >= 0; i-- {
		if err := h.started[i].Stop(ctx); err != nil {
			errs = append(errs, fmt.Errorf("stop %s: %w", h.started[i].Name(), err))
		}
	}
	h.started = nil
	if h.cluster != nil {
		// Hand off every partition while the workers still run.
		h.cluster.stop(ctx)
	}
	if h.room != nil {
		h.room.Stop()
	}
	// Delivery stops before push (it calls the push policy); the store closes
	// last, after push.
	h.session.stopDelivery()
	if h.pushSvc != nil {
		h.session.acceptor.SetPush(nil)
		if err := h.pushSvc.Stop(ctx); err != nil {
			errs = append(errs, fmt.Errorf("stop push: %w", err))
		}
		h.pushBridge.set(nil, nil)
		h.pushSvc = nil
	}
	errs = append(errs, h.session.close())
	if h.listener != nil {
		h.listener.Stop()
		h.listener = nil
	}
	if h.sched != nil {
		h.sched.close()
	}
	if h.owned != nil {
		h.owned.close()
		h.owned = nil
	}
	if h.expiry != nil {
		h.expiry.stop()
		h.expiry = nil
	}
	if h.cancel != nil {
		h.cancel()
	}
	if h.db != nil {
		errs = append(errs, h.db.Close())
	}
	return errors.Join(errs...)
}
