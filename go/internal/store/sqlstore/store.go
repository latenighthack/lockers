// Package sqlstore implements store.Store once, over database/sql, for both
// SQL dialects. The sqlite and postgres packages open connections, choose a
// Dialect and hand them to New.
//
// # Transactions
//
// InTx runs on the writer pool. SQLite's writer pool has exactly one
// connection and begins with BEGIN IMMEDIATE, so read-write transactions
// (domain ops and extension SQL alike) are serial and therefore serializable.
// PostgreSQL runs READ COMMITTED and takes explicit locks per operation (see
// docs/go/STORE-DESIGN.md and the per-op comments): every operation locks the
// scope row it is about to change (room, lane, session, partition owner)
// before reading what it validates, so its checks and writes see the latest
// committed state of that scope. Deadlocks (40P01) and serialization
// failures (40001) re-run the whole callback, which the store contract
// requires to be free of external side effects.
//
// Every domain operation is atomic: the first statement that writes opens a
// SAVEPOINT, and an operation that fails rolls back to it, so the Tx stays
// usable. Operations that fail before writing cost no savepoint.
package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/latenighthack/lockers/go/internal/store"
)

// SQLTx is the optional interface of a store.Tx produced by this package. It
// gives extensions the same SQL transaction the domain operations run in
// (docs/go/STORE-DESIGN.md §8). SQL types never appear in store.Tx itself.
type SQLTx interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	// AfterCommit runs f after the transaction commits and before InTx
	// returns. It is discarded if the transaction rolls back or is retried.
	AfterCommit(f func())
	// SQLDialect is "sqlite" or "postgres".
	SQLDialect() string
}

// Options configure a Store.
type Options struct {
	// MaxAttempts bounds re-runs of InTx after serialization failures or
	// deadlocks (default 16).
	MaxAttempts int
}

// Store is the shared SQL implementation of store.Store.
type Store struct {
	d       *Dialect
	w, r    *sql.DB
	cfg     store.Config
	opts    Options
	counter *Counter
	closers []func() error

	mu       sync.Mutex
	fault    *bool
	closed   atomic.Bool
	onCommit atomic.Pointer[func([]string)]
	onExpiry atomic.Pointer[func(store.UnixMillis)]
	// commitHook is test-only (SetCommitHook).
	commitHook atomic.Pointer[func([]string)]
}

var (
	_ store.Store         = (*Store)(nil)
	_ store.FaultInjector = (*Store)(nil)
	_ store.StatsProvider = (*Store)(nil)
	_ store.Tx            = (*tx)(nil)
	_ SQLTx               = (*tx)(nil)
)

// New wraps already migrated pools. w runs read-write transactions; r runs
// View (it may be w). counter, when non-nil, backs Stats. closers run on
// Close after the pools are closed.
func New(d *Dialect, w, r *sql.DB, cfg store.Config, opts Options, counter *Counter, closers ...func() error) *Store {
	if cfg.Limits == (store.Limits{}) {
		cfg.Limits = store.DefaultLimits()
	}
	if opts.MaxAttempts <= 0 {
		opts.MaxAttempts = 16
	}
	if r == nil {
		r = w
	}
	if counter == nil {
		counter = &Counter{}
	}
	return &Store{d: d, w: w, r: r, cfg: cfg, opts: opts, counter: counter, closers: closers}
}

// Writer is the pool read-write transactions run on.
func (s *Store) Writer() *sql.DB { return s.w }

// Reader is the pool View runs on.
func (s *Store) Reader() *sql.DB { return s.r }

// Dialect returns the store's dialect.
func (s *Store) Dialect() *Dialect { return s.d }

// SetOnCommit installs the after-commit hook: f receives the partitions that
// gained due work (enqueue, retry, replay) in a transaction that committed,
// after COMMIT and before InTx returns. Hosts use it for an in-process,
// coalescing wake. Rolled-back and uncertain commits never call it.
func (s *Store) SetOnCommit(f func(partitions []string)) {
	if f == nil {
		s.onCommit.Store(nil)
		return
	}
	s.onCommit.Store(&f)
}

// SetOnExpiry installs the after-commit retention hook: f receives the
// earliest expiry among rows with a retention expiry (proofs, write
// outcomes, inbox receipts, snapshot leases, settled work kept for dedup)
// written by a committed transaction. Hosts use it to move the expiry
// timer earlier without querying; it never fires for rolled-back work.
func (s *Store) SetOnExpiry(f func(at store.UnixMillis)) {
	if f == nil {
		s.onExpiry.Store(nil)
		return
	}
	s.onExpiry.Store(&f)
}

// SetCommitHook installs a test-only hook that runs right after a
// successful COMMIT that made work due in partitions, before the wake hook
// (process crash tests use it to die between commit and wake).
func (s *Store) SetCommitHook(f func(partitions []string)) {
	if f == nil {
		s.commitHook.Store(nil)
		return
	}
	s.commitHook.Store(&f)
}

// Stats implements store.StatsProvider.
func (s *Store) Stats() store.Stats { return store.Stats{Statements: s.counter.Load()} }

// InjectCommitFault implements store.FaultInjector.
func (s *Store) InjectCommitFault(applied bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fault = &applied
}

func (s *Store) takeFault() *bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	f := s.fault
	s.fault = nil
	return f
}

// Close implements store.Store.
func (s *Store) Close() error {
	if s.closed.Swap(true) {
		return nil
	}
	errs := []error{s.w.Close()}
	if s.r != s.w {
		errs = append(errs, s.r.Close())
	}
	for _, c := range s.closers {
		errs = append(errs, c())
	}
	return errors.Join(errs...)
}

var errClosed = errors.New("sqlstore: closed")

// InTx implements store.Store.
func (s *Store) InTx(ctx context.Context, fn func(store.Tx) error) error {
	if s.closed.Load() {
		return errClosed
	}
	var err error
	for attempt := range s.opts.MaxAttempts {
		if attempt > 0 {
			d := time.Duration(rand.IntN(1+attempt*attempt)) * time.Millisecond
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(d):
			}
		}
		var retry bool
		retry, err = s.attempt(ctx, fn)
		if !retry {
			return err
		}
	}
	return err
}

func (s *Store) attempt(ctx context.Context, fn func(store.Tx) error) (retry bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	sqlTx, err := s.w.BeginTx(ctx, s.d.TxOptions)
	if err != nil {
		return s.d.IsRetryable(err), err
	}
	t := &tx{s: s, d: s.d, ctx: ctx, sqlTx: sqlTx, stripe: rand.IntN(s.d.Stripes)}
	defer func() {
		if p := recover(); p != nil {
			t.done = true
			_ = sqlTx.Rollback()
			panic(p)
		}
	}()
	ferr := fn(t)
	t.done = true
	if t.fatal != nil {
		_ = sqlTx.Rollback()
		if s.d.IsRetryable(t.fatal) {
			return true, t.fatal
		}
		if ferr != nil {
			return false, ferr
		}
		return false, t.fatal
	}
	if ferr != nil {
		_ = sqlTx.Rollback()
		return s.d.IsRetryable(ferr), ferr
	}
	if err := ctx.Err(); err != nil {
		_ = sqlTx.Rollback()
		return false, err
	}
	parts := t.partitions()
	if len(parts) > 0 && s.d.Notify != nil {
		if err := s.d.Notify(ctx, sqlTx, parts); err != nil {
			_ = sqlTx.Rollback()
			return s.d.IsRetryable(err), err
		}
	}
	if f := s.takeFault(); f != nil {
		if !*f {
			_ = sqlTx.Rollback()
			return false, fmt.Errorf("sqlstore: injected fault (applied=false): %w", store.ErrCommitUncertain)
		}
		if err := sqlTx.Commit(); err != nil {
			return false, err
		}
		return false, fmt.Errorf("sqlstore: injected fault (applied=true): %w", store.ErrCommitUncertain)
	}
	if err := sqlTx.Commit(); err != nil {
		switch {
		case s.d.IsRetryable(err):
			return true, err
		case errors.Is(err, sql.ErrTxDone), s.d.CommitDefinite(err):
			return false, err
		}
		return false, fmt.Errorf("sqlstore: commit: %w (%v)", store.ErrCommitUncertain, err)
	}
	if len(parts) > 0 {
		if h := s.commitHook.Load(); h != nil {
			(*h)(parts)
		}
		if f := s.onCommit.Load(); f != nil {
			(*f)(parts)
		}
	}
	if t.expiry > 0 {
		if f := s.onExpiry.Load(); f != nil {
			(*f)(t.expiry)
		}
	}
	for _, f := range t.after {
		f()
	}
	return false, nil
}

// Notify commits an otherwise empty transaction that wakes partitions
// (PostgreSQL: NOTIFY hints, so their owners anywhere in the cluster wake).
func (s *Store) Notify(ctx context.Context, partitions ...string) error {
	return s.InTx(ctx, func(t store.Tx) error {
		for _, p := range partitions {
			t.(*tx).WakePartition(p)
		}
		return nil
	})
}

// View implements store.Store.
func (s *Store) View(ctx context.Context, fn func(store.ReadTx) error) error {
	if s.closed.Load() {
		return errClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	sqlTx, err := s.r.BeginTx(ctx, s.d.ViewOptions)
	if err != nil {
		return err
	}
	t := &tx{s: s, d: s.d, ctx: ctx, sqlTx: sqlTx, readOnly: true}
	defer func() {
		t.done = true
		_ = sqlTx.Rollback()
	}()
	return fn(t)
}

// tx is both store.Tx and SQLTx.
type tx struct {
	s        *Store
	d        *Dialect
	ctx      context.Context
	sqlTx    *sql.Tx
	readOnly bool
	done     bool
	stripe   int

	inOp    bool
	sp      bool
	fatal   error
	wakes   []string // committed ops
	opWakes []string // current op
	after   []func()
	// expiry / opExpiry: earliest retention expiry of a row written by the
	// committed ops / the current op (0 = none).
	expiry, opExpiry store.UnixMillis
}

func (t *tx) limits() store.Limits { return t.s.cfg.Limits }

func (t *tx) partitions() []string {
	out := slices.Clone(t.wakes)
	slices.Sort(out)
	return slices.Compact(out)
}

func (t *tx) wake(partition string) { t.opWakes = append(t.opWakes, partition) }

// expiring records that the current op wrote a row with a retention expiry
// at (the after-commit expiry hook receives the transaction's earliest).
func (t *tx) expiring(at store.UnixMillis) {
	if at > 0 && (t.opExpiry == 0 || at < t.opExpiry) {
		t.opExpiry = at
	}
}

// ---- SQLTx ----

func (t *tx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if t.done {
		return nil, store.ErrTxDone
	}
	return t.sqlTx.ExecContext(ctx, query, args...)
}

func (t *tx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if t.done {
		return nil, store.ErrTxDone
	}
	return t.sqlTx.QueryContext(ctx, query, args...)
}

func (t *tx) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return t.sqlTx.QueryRowContext(ctx, query, args...)
}

func (t *tx) AfterCommit(f func()) { t.after = append(t.after, f) }

// WakePartition marks partition as woken by this transaction: on commit the
// dialect sends its hint in the transaction (PostgreSQL NOTIFY) and the
// after-commit hook receives it, exactly like a partition that received
// work. A rolled-back transaction wakes nothing.
func (t *tx) WakePartition(partition string) {
	if t.inOp {
		t.opWakes = append(t.opWakes, partition)
		return
	}
	t.wakes = append(t.wakes, partition)
}

func (t *tx) SQLDialect() string { return t.d.Name }

// ---- operation framing ----

// domainErrs are the store's own outcomes: they never leave the SQL
// transaction in an aborted state.
var domainErrs = []error{store.ErrInvalid, store.ErrVersionConflict, store.ErrNotOwner, store.ErrEpochStale,
	store.ErrNotMember, store.ErrLockHeld, store.ErrIdentityReuse, store.ErrQuota, store.ErrUnknownSession,
	store.ErrRevoked, store.ErrLeaseLost, store.ErrNotFound, store.ErrProofReplayed, store.ErrTxDone}

func isDomain(err error) bool {
	for _, d := range domainErrs {
		if errors.Is(err, d) {
			return true
		}
	}
	return false
}

// read frames a read operation.
func (t *tx) read(f func() error) error {
	if t.done {
		return store.ErrTxDone
	}
	if t.fatal != nil {
		return t.fatal
	}
	err := f()
	if err != nil && !isDomain(err) && t.d.Postgres {
		// A failed statement aborts a PostgreSQL transaction.
		t.fatal = err
	}
	return err
}

// write frames a write operation: atomic, with a lazily opened savepoint.
func (t *tx) write(f func() error) error {
	if t.done {
		return store.ErrTxDone
	}
	if t.readOnly {
		return store.Invalid("write in read-only transaction")
	}
	if t.fatal != nil {
		return t.fatal
	}
	t.inOp, t.sp, t.opWakes, t.opExpiry = true, false, t.opWakes[:0], 0
	err := f()
	t.inOp = false
	if err != nil {
		if t.sp {
			if _, e := t.sqlTx.ExecContext(t.ctx, "ROLLBACK TO SAVEPOINT lockers_op"); e != nil {
				t.fatal = e
			} else if _, e := t.sqlTx.ExecContext(t.ctx, "RELEASE SAVEPOINT lockers_op"); e != nil {
				t.fatal = e
			}
		} else if !isDomain(err) && t.d.Postgres {
			t.fatal = err
		}
		if t.d.IsRetryable(err) {
			t.fatal = err
		}
		t.sp = false
		return err
	}
	if t.sp {
		t.sp = false
		if _, e := t.sqlTx.ExecContext(t.ctx, "RELEASE SAVEPOINT lockers_op"); e != nil {
			t.fatal = e
			return e
		}
	}
	t.wakes = append(t.wakes, t.opWakes...)
	if t.opExpiry > 0 && (t.expiry == 0 || t.opExpiry < t.expiry) {
		t.expiry = t.opExpiry
	}
	return nil
}

// ---- statement helpers (never log or wrap bound parameters) ----

func (t *tx) query(q string, args ...any) (*sql.Rows, error) {
	return t.sqlTx.QueryContext(t.ctx, t.d.rebind(q), args...)
}

func (t *tx) row(q string, args ...any) *sql.Row {
	return t.sqlTx.QueryRowContext(t.ctx, t.d.rebind(q), args...)
}

// exec runs a mutating statement, opening the op savepoint first.
func (t *tx) exec(q string, args ...any) (sql.Result, error) {
	if err := t.savepoint(); err != nil {
		return nil, err
	}
	return t.sqlTx.ExecContext(t.ctx, t.d.rebind(q), args...)
}

// mutRows runs a mutating statement with RETURNING.
func (t *tx) mutRows(q string, args ...any) (*sql.Rows, error) {
	if err := t.savepoint(); err != nil {
		return nil, err
	}
	return t.query(q, args...)
}

// mutRow runs a mutating statement with RETURNING one row.
func (t *tx) mutRow(q string, args ...any) (*sql.Row, error) {
	if err := t.savepoint(); err != nil {
		return nil, err
	}
	return t.row(q, args...), nil
}

func (t *tx) savepoint() error {
	if !t.inOp || t.sp {
		return nil
	}
	if _, err := t.sqlTx.ExecContext(t.ctx, "SAVEPOINT lockers_op"); err != nil {
		return err
	}
	t.sp = true
	return nil
}

func affected(r sql.Result) (int64, error) { return r.RowsAffected() }

// nn returns a non-nil slice: NULL and empty bytes differ in SQL, and every
// NOT NULL byte column stores empty values as empty.
func nn(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

// nilIfEmpty maps stored empty bytes back to the nil the API uses for absent.
func nilIfEmpty(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	return b
}

// scanErr maps sql.ErrNoRows to found=false.
func scanErr(err error) (found bool, _ error) {
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}
