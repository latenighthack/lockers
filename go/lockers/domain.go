package lockers

import (
	"context"
	"github.com/latenighthack/lockers/go/internal/access"
	"sync/atomic"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/latenighthack/lockers/go/internal/delivery"
	"github.com/latenighthack/lockers/go/internal/gateway"
	"github.com/latenighthack/lockers/go/internal/session"
	"github.com/latenighthack/lockers/go/internal/store"
)

// errStoreUnavailable is returned by services before Open (or for storage
// kinds whose domain store has not landed yet).
var errStoreUnavailable = status.Error(codes.Unavailable, "lockers storage is not open")

// lazyStore lets services registered in New reach the domain store opened in
// Open.
type lazyStore struct{ p atomic.Pointer[store.Store] }

func (l *lazyStore) get() (store.Store, error) {
	if s := l.p.Load(); s != nil {
		return *s, nil
	}
	return nil, errStoreUnavailable
}

func (l *lazyStore) set(s store.Store) { l.p.Store(&s) }

func (l *lazyStore) InTx(ctx context.Context, fn func(store.Tx) error) error {
	s, err := l.get()
	if err != nil {
		return err
	}
	return s.InTx(ctx, fn)
}

func (l *lazyStore) View(ctx context.Context, fn func(store.ReadTx) error) error {
	s, err := l.get()
	if err != nil {
		return err
	}
	return s.View(ctx, fn)
}

func (l *lazyStore) Close() error {
	if s := l.p.Swap(nil); s != nil {
		return (*s).Close()
	}
	return nil
}

// sessionLayer is the session, gateway and delivery wiring of a host.
type sessionLayer struct {
	store    *lazyStore
	hub      *session.Hub
	session  *session.Service
	gateway  *gateway.Service
	acceptor *gateway.Acceptor
	worker   *delivery.Worker
	// access is the owner-only policy resolved at Open.
	access access.Policy
	cl     *clusterLayer
}

func newSessionLayer(cfg Config, cl *clusterLayer) *sessionLayer {
	l := &sessionLayer{store: &lazyStore{}, hub: session.NewHub(), cl: cl}
	clock := cfg.Clock
	l.acceptor = &gateway.Acceptor{Hub: l.hub, Metrics: cfg.Metrics}
	scfg := session.Config{Store: l.store, Hub: l.hub, Clock: clock, Metrics: cfg.Metrics}
	l.gateway = &gateway.Service{Store: l.store, Acceptor: l.acceptor, Clock: clock}
	if cl != nil {
		// Session opens are resolved on the session ring before the sequence
		// key rotates; live streams claim the session directory; the gateway
		// answers RETRY_ROUTING for sessions whose stream moved.
		scfg.Ownership = lazySessionOwnership{cl}
		scfg.Registry = lazyRegistry{cl}
		l.gateway.Registry = lazyRegistry{cl}
	}
	l.session = session.NewService(scfg)
	return l
}

// open runs attach (push wiring) on the host's domain store before any
// service can reach it, then publishes the store and starts the delivery
// worker.
func (l *sessionLayer) open(ctx context.Context, st store.Store, cfg Config, attach func(store.Store) error) error {
	if attach != nil {
		if err := attach(st); err != nil {
			return err
		}
	}
	l.store.set(st)
	l.worker = delivery.New(delivery.Config{Store: st, Clock: schedClock{cfg.Clock}, Acceptor: l.acceptor,
		Partitions: []string{delivery.StandalonePartition}, Metrics: cfg.Metrics, Access: l.access})
	dc := delivery.Config{Store: st, Clock: schedClock{cfg.Clock}, Acceptor: l.acceptor,
		Partitions: []string{delivery.StandalonePartition}, Metrics: cfg.Metrics}
	if l.cl != nil {
		// Cluster: partitions are assigned by ownership handoff; remote
		// gateway groups go to peers over the authenticated pool.
		dc.Partitions = nil
		dc.Node = l.cl.node.Load().OwnerID()
		dc.Remote = lazyRemote{l.cl}
		dc.LeaseFor = l.cl.workLease
	}
	l.worker = delivery.New(dc)
	l.worker.Start(ctx)
	return nil
}

// wakeDelivery wakes the delivery worker for partition. Room commits call it
// after their transaction committed (delivery.StandalonePartition on a
// standalone host).
func (l *sessionLayer) wakeDelivery(partition string) {
	if l.cl != nil && !l.cl.owns(partition) {
		return // another node owns it (it gets the NOTIFY hint)
	}
	if l.worker != nil {
		l.worker.Wake(partition)
	}
}

// stopDelivery stops the delivery worker (idempotent).
func (l *sessionLayer) stopDelivery() {
	if l.worker != nil {
		l.worker.Close()
		l.worker = nil
	}
}

func (l *sessionLayer) close() error {
	l.hub.CloseAll()
	l.stopDelivery()
	return l.store.Close()
}
