package lockers

import (
	"context"
	"sync/atomic"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/latenighthack/lockers/go/internal/delivery"
	"github.com/latenighthack/lockers/go/internal/gateway"
	"github.com/latenighthack/lockers/go/internal/session"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/memstore"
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

// openStore opens the domain store. Memory storage uses memstore; the SQL
// adapters plug in here when they land.
func openStore(cfg Config) store.Store {
	switch cfg.Storage {
	case StorageMemory, "":
		return memstore.New(store.DefaultConfig())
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
}

func newSessionLayer(cfg Config) *sessionLayer {
	l := &sessionLayer{store: &lazyStore{}, hub: session.NewHub()}
	clock := cfg.Clock
	l.acceptor = &gateway.Acceptor{Hub: l.hub, Metrics: cfg.Metrics}
	l.session = session.NewService(session.Config{Store: l.store, Hub: l.hub, Clock: clock, Metrics: cfg.Metrics})
	l.gateway = &gateway.Service{Store: l.store, Acceptor: l.acceptor, Clock: clock}
	return l
}

// open binds the store and starts the delivery worker on the host scheduler.
func (l *sessionLayer) open(ctx context.Context, cfg Config) {
	st := openStore(cfg)
	if st == nil {
		return
	}
	l.store.set(st)
	l.worker = delivery.New(delivery.Config{Store: st, Clock: schedClock{cfg.Clock}, Acceptor: l.acceptor,
		Partitions: []string{delivery.StandalonePartition}, Metrics: cfg.Metrics})
	l.worker.Start(ctx)
}

// wakeDelivery wakes the delivery worker for partition. Room commits call it
// after their transaction committed (delivery.StandalonePartition on a
// standalone host).
func (l *sessionLayer) wakeDelivery(partition string) {
	if l.worker != nil {
		l.worker.Wake(partition)
	}
}

func (l *sessionLayer) close() error {
	l.hub.CloseAll()
	if l.worker != nil {
		l.worker.Close()
	}
	return l.store.Close()
}
