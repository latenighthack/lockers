// Package memstore is a deterministic in-memory store.Store.
//
// One mutex serialises every transaction. A transaction works on a shallow
// copy of every table taken at its start and publishes it on success, so a
// failed callback leaves no trace. Each domain operation additionally runs on
// its own copy (savepoint semantics): an operation that returns an error has
// made no changes and the transaction stays usable.
//
// Stored byte slices are never mutated in place: inputs are copied on the way
// in and outputs on the way out.
package memstore

import (
	"context"
	"encoding/binary"
	"fmt"
	"maps"
	"sync"

	"github.com/latenighthack/lockers/go/internal/store"
)

// Store is the in-memory implementation.
type Store struct {
	mu     sync.Mutex
	st     *state
	cfg    store.Config
	fault  *bool
	closed bool
}

var (
	_ store.Store         = (*Store)(nil)
	_ store.FaultInjector = (*Store)(nil)
	_ store.Tx            = (*tx)(nil)
)

// New returns an empty store.
func New(cfg store.Config) *Store {
	if cfg.Limits == (store.Limits{}) {
		cfg.Limits = store.DefaultLimits()
	}
	return &Store{st: newState(), cfg: cfg}
}

type workRow struct {
	store.WorkItem
	digest []byte
	lane   string
}

type pushCred struct {
	revision    int64
	digest      []byte
	registered  bool
	invalidated bool
}

type state struct {
	sessions  map[string]store.Session
	revoked   map[string][]byte
	proofs    map[string]store.ProofUse
	lockers   map[string]store.Locker
	locks     map[string]store.Lock
	roomSeq   map[string]store.RoomSeq
	outcomes  map[string]store.WriteOutcome
	subs      map[string]store.Subscription
	intents   map[string]store.SubscriptionIntent
	policies  map[string]store.RoomPolicy
	members   map[string]struct{}
	inbox     map[string]store.InboxEntry
	receipts  map[string]store.InboxReceipt
	work      map[string]workRow
	owners    map[string]store.Owner
	gateways  map[string]store.GatewayEntry
	pushRegs  map[string]store.PushRegistration
	pushCreds map[string]pushCred
	snapshots map[string]store.SnapshotLease
	workOrder int64
	tokens    int64
}

func newState() *state {
	return &state{
		sessions: map[string]store.Session{}, revoked: map[string][]byte{}, proofs: map[string]store.ProofUse{},
		lockers: map[string]store.Locker{}, locks: map[string]store.Lock{}, roomSeq: map[string]store.RoomSeq{},
		outcomes: map[string]store.WriteOutcome{}, subs: map[string]store.Subscription{},
		intents: map[string]store.SubscriptionIntent{}, policies: map[string]store.RoomPolicy{},
		members: map[string]struct{}{}, inbox: map[string]store.InboxEntry{}, receipts: map[string]store.InboxReceipt{},
		work: map[string]workRow{}, owners: map[string]store.Owner{}, gateways: map[string]store.GatewayEntry{},
		pushRegs: map[string]store.PushRegistration{}, pushCreds: map[string]pushCred{},
		snapshots: map[string]store.SnapshotLease{},
	}
}

func (s *state) clone() *state {
	return &state{
		sessions: maps.Clone(s.sessions), revoked: maps.Clone(s.revoked), proofs: maps.Clone(s.proofs),
		lockers: maps.Clone(s.lockers), locks: maps.Clone(s.locks), roomSeq: maps.Clone(s.roomSeq),
		outcomes: maps.Clone(s.outcomes), subs: maps.Clone(s.subs), intents: maps.Clone(s.intents),
		policies: maps.Clone(s.policies), members: maps.Clone(s.members), inbox: maps.Clone(s.inbox),
		receipts: maps.Clone(s.receipts), work: maps.Clone(s.work), owners: maps.Clone(s.owners),
		gateways: maps.Clone(s.gateways), pushRegs: maps.Clone(s.pushRegs), pushCreds: maps.Clone(s.pushCreds),
		snapshots: maps.Clone(s.snapshots), workOrder: s.workOrder, tokens: s.tokens,
	}
}

// InjectCommitFault implements store.FaultInjector.
func (s *Store) InjectCommitFault(applied bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fault = &applied
}

// InTx implements store.Store.
func (s *Store) InTx(ctx context.Context, fn func(store.Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fmt.Errorf("memstore: closed")
	}
	t := &tx{s: s, st: s.st.clone()}
	err := fn(t)
	t.done = true
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if f := s.fault; f != nil {
		s.fault = nil
		if *f {
			s.st = t.st
		}
		return fmt.Errorf("memstore: injected fault (applied=%v): %w", *f, store.ErrCommitUncertain)
	}
	s.st = t.st
	return nil
}

// View implements store.Store.
func (s *Store) View(ctx context.Context, fn func(store.ReadTx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fmt.Errorf("memstore: closed")
	}
	t := &tx{s: s, st: s.st, readOnly: true}
	err := fn(t)
	t.done = true
	return err
}

// Close implements store.Store.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

type tx struct {
	s        *Store
	st       *state
	done     bool
	readOnly bool
}

func (t *tx) limits() store.Limits { return t.s.cfg.Limits }

// read guards a read operation.
func (t *tx) read() error {
	if t.done {
		return store.ErrTxDone
	}
	return nil
}

// write runs f as an atomic operation (savepoint semantics).
func (t *tx) write(f func() error) error {
	if t.done {
		return store.ErrTxDone
	}
	if t.readOnly {
		return store.Invalid("write in read-only transaction")
	}
	saved := t.st.clone()
	if err := f(); err != nil {
		t.st = saved
		return err
	}
	return nil
}

// ---------- helpers ----------

// key length-frames parts into a map key.
func key(parts ...[]byte) string {
	n := 0
	for _, p := range parts {
		n += 4 + len(p)
	}
	b := make([]byte, 0, n)
	for _, p := range parts {
		b = binary.BigEndian.AppendUint32(b, uint32(len(p)))
		b = append(b, p...)
	}
	return string(b)
}

func i64(v int64) []byte  { return binary.BigEndian.AppendUint64(nil, uint64(v)) }
func str(s string) []byte { return []byte(s) }

func cp(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append([]byte{}, b...)
}

func lockerKey(room store.RoomID, k store.LockerKey) string {
	return key(room, i64(k.Keyspace), k.ID)
}

func lockKey(room store.RoomID, s store.LockScope) string {
	s = s.Normalize()
	return key(room, []byte{byte(s.Kind)}, i64(s.Keyspace), s.Locker)
}

func pairKey(a, b []byte) string                  { return key(a, b) }
func workKey(kind string, id store.WorkID) string { return key(str(kind), id) }

func copyLocker(l store.Locker) store.Locker {
	l.Room = cp(l.Room)
	l.Key.ID = cp(l.Key.ID)
	l.Value = cp(l.Value)
	return l
}

func copyLock(l store.Lock) store.Lock {
	l.Room = cp(l.Room)
	l.Scope.Locker = cp(l.Scope.Locker)
	l.State = cp(l.State)
	return l
}

func copyWork(w store.WorkItem) store.WorkItem {
	w.ID = cp(w.ID)
	w.Lane = cp(w.Lane)
	w.Room = cp(w.Room)
	w.Session = cp(w.Session)
	w.Payload = cp(w.Payload)
	w.Cursor = cp(w.Cursor)
	return w
}

func copyEntry(e store.InboxEntry) store.InboxEntry {
	e.Session = cp(e.Session)
	e.Event = cp(e.Event)
	e.Room = cp(e.Room)
	e.Payload = cp(e.Payload)
	return e
}

func copySub(s store.Subscription) store.Subscription {
	s.Session = cp(s.Session)
	s.Room = cp(s.Room)
	return s
}

func eq(a, b []byte) bool { return string(a) == string(b) }

func validScope(s store.LockScope) bool {
	switch s.Kind {
	case store.ScopeRoom, store.ScopeKeyspace:
		return true
	case store.ScopeLocker:
		return store.ValidID(s.Locker)
	}
	return false
}
