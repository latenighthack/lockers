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
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/latenighthack/lockers/go/internal/room"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/memstore"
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

	public     *ktbuf.Server
	privileged *ktbuf.Server
	mux        *http.ServeMux

	mu      sync.Mutex
	state   state
	exts    []Extension
	names   map[string]bool
	ready   atomic.Bool
	db      *hostDB
	sched   *scheduler
	room    *room.Service
	domain  store.Store
	cancel  context.CancelFunc
	started []Extension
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
	if cfg.Clock == nil {
		cfg.Clock = SystemClock{}
	}
	if cfg.Metrics == nil {
		cfg.Metrics = noopMetrics{}
	}
	h := &Host{cfg: cfg, names: map[string]bool{}, mux: http.NewServeMux()}

	opts := []ktbuf.Option{ktbuf.WithMaxMessageBytes(cfg.Limits.MaxMessageBytes)}
	if cfg.APIGatewayPaths {
		opts = append(opts, ktbuf.WithAPIGatewayPaths())
	}
	if len(cfg.AllowedOrigins) > 0 {
		opts = append(opts, ktbuf.WithAllowedOrigins(cfg.AllowedOrigins...))
	}
	h.public = ktbuf.NewServer(opts...)
	h.privileged = ktbuf.NewServer(append(opts, ktbuf.WithAuthenticator(h.authenticatePrivileged))...)

	h.room = newRoomService(cfg)
	registerPublic(h.public, h.room)
	registerPrivileged(h.privileged, h.room)

	h.mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	h.mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if h.Ready() {
			_, _ = w.Write([]byte("ok"))
			return
		}
		http.Error(w, "not ready: storage not open", http.StatusServiceUnavailable)
	})
	if cfg.MetricsHandler != nil {
		h.mux.Handle("/metrics", cfg.MetricsHandler)
	}
	h.mux.Handle("/", h.public)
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
	// Lockers' own schema has no migrations yet; later waves add them under "lockers".
	if err := db.migrate(ctx, "lockers", dialect, h.cfg.Storage, nil, h.cfg.Clock); err != nil {
		return err
	}
	for _, ext := range h.exts {
		if err := db.migrate(ctx, ext.Name(), dialect, h.cfg.Storage, ext.Migrations(), h.cfg.Clock); err != nil {
			return err
		}
	}
	runCtx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	h.sched = newScheduler(runCtx, h.cfg.Clock)
	// The domain store: memory today; the SQL adapters replace it per Storage.
	if h.cfg.Storage == StorageMemory {
		h.domain = memstore.New(store.DefaultConfig())
	}
	if h.domain != nil {
		h.room.SetWake(h.sched.Wake)
		if err := h.room.Start(runCtx, h.domain); err != nil {
			return err
		}
	}
	deps := HostDeps{DB: db, Dialect: dialect, Clock: h.cfg.Clock, Wake: h.sched, Lockers: domainStub{}, Metrics: h.cfg.Metrics}
	for _, ext := range h.exts {
		if err := ext.Start(runCtx, deps); err != nil {
			return fmt.Errorf("lockers: start %s: %w", ext.Name(), err)
		}
		h.started = append(h.started, ext)
	}
	return nil
}

// Handler is the public ktbuf handler (Session, Room, Push, extension services,
// extension HTTP routes, /healthz, /readyz).
func (h *Host) Handler() http.Handler { return h.mux }

// PrivilegedHandler serves admin and peer services. Bind it to an internal listener.
func (h *Host) PrivilegedHandler() http.Handler { return h.privileged }

// Ready reports whether Open completed and Shutdown has not begun.
func (h *Host) Ready() bool { return h.ready.Load() }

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
	if h.room != nil {
		h.room.Stop()
	}
	if h.sched != nil {
		h.sched.close()
	}
	if h.cancel != nil {
		h.cancel()
	}
	if h.db != nil {
		errs = append(errs, h.db.Close())
	}
	return errors.Join(errs...)
}
