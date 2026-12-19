package lockers

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"

	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/postgres"
	"github.com/latenighthack/lockers/go/internal/store/sqlite"
	"github.com/latenighthack/lockers/go/internal/store/sqlstore"
)

// hostDB is the host database: the Lockers domain store (sqlstore) and the
// extension SQL surface over the same pools and the same transactions.
//
// Every read-write transaction - domain operations and HostDeps.DB.InTx -
// runs through one store.InTx. On SQLite (and memory storage, a private
// SQLite memdb) that is a single write connection with BEGIN IMMEDIATE, so
// writers are serialized in-process and never fail with SQLITE_LOCKED or
// SQLITE_BUSY against each other; reads (Raw, View) use a separate pool.
type hostDB struct {
	st      *sqlstore.Store
	dialect Dialect
	pg      bool
	cfg     Config
}

func openDB(ctx context.Context, cfg Config) (*hostDB, Dialect, error) {
	var (
		st  *sqlstore.Store
		err error
		d   = DialectSQLite
	)
	base := store.DefaultConfig()
	base.Limits = cfg.Limits.storeLimits()
	switch cfg.Storage {
	case StorageMemory, "":
		st, err = sqlite.Open(ctx, sqlite.Config{Memory: true, Now: cfg.Clock.Now}, base)
	case StorageSQLite:
		if cfg.DSN == "" {
			return nil, "", errors.New("lockers: sqlite storage requires a DSN")
		}
		st, err = sqlite.Open(ctx, sqlite.Config{Path: cfg.DSN, Now: cfg.Clock.Now}, base)
	case StoragePostgres:
		if cfg.DSN == "" {
			return nil, "", errors.New("lockers: postgres storage requires a DSN")
		}
		d = DialectPostgres
		sc := base
		// A clustered host commits only under a partition fence.
		sc.AllowUnfenced = cfg.Cluster == nil
		st, err = postgres.Open(ctx, postgres.Config{DSN: cfg.DSN, Now: cfg.Clock.Now}, sc)
	default:
		return nil, "", fmt.Errorf("lockers: unknown storage %q", cfg.Storage)
	}
	if err != nil {
		return nil, "", fmt.Errorf("lockers: open %s storage: %w", cfg.Storage, err)
	}
	return &hostDB{st: st, dialect: d, pg: d == DialectPostgres, cfg: cfg}, d, nil
}

// Raw is the read pool (the whole pool on Postgres). Writes through it bypass
// the host's write serialization on SQLite; use InTx for writes.
func (d *hostDB) Raw() *sql.DB { return d.st.Reader() }

func (d *hostDB) Close() error { return d.st.Close() }

// store is the domain store.
func (d *hostDB) store() *sqlstore.Store { return d.st }

// hostTx is the Tx handed to InTx callbacks: the domain store transaction's
// SQL surface. It also implements SQLTx.
type hostTx struct {
	st  store.Tx
	sql sqlstore.SQLTx
	d   Dialect
}

var _ SQLTx = (*hostTx)(nil)

func (t *hostTx) ExecContext(ctx context.Context, q string, args ...any) (sql.Result, error) {
	return t.sql.ExecContext(ctx, q, args...)
}

func (t *hostTx) QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error) {
	return t.sql.QueryContext(ctx, q, args...)
}

func (t *hostTx) QueryRowContext(ctx context.Context, q string, args ...any) *sql.Row {
	return t.sql.QueryRowContext(ctx, q, args...)
}

func (t *hostTx) AfterCommit(f func()) { t.sql.AfterCommit(f) }
func (t *hostTx) afterCommit(f func()) { t.sql.AfterCommit(f) }
func (t *hostTx) Dialect() Dialect     { return t.d }

// domainTx returns the domain store transaction behind a host-managed Tx
// (internal services share an extension's transaction through it).
func domainTx(tx Tx) (store.Tx, bool) {
	if h, ok := tx.(*hostTx); ok {
		return h.st, true
	}
	return nil, false
}

// InTx runs fn in a domain store transaction. Serialization failures
// (Postgres) and SQLITE_BUSY are retried by re-running fn, so fn must not
// have effects outside the transaction (use AfterCommit). InTx must not be
// nested: on SQLite the inner call would wait for the one write connection
// its caller holds.
func (d *hostDB) InTx(ctx context.Context, fn func(Tx) error) error {
	return d.st.InTx(ctx, func(t store.Tx) error {
		s, ok := t.(sqlstore.SQLTx)
		if !ok {
			return errors.New("lockers: store transaction has no SQL surface")
		}
		return fn(&hostTx{st: t, sql: s, d: d.dialect})
	})
}

// migrate applies pending migrations for one namespace, each in its own
// transaction together with its lockers_migrations record.
func (d *hostDB) migrate(ctx context.Context, ns string, kind StorageKind, ms []Migration, clock Clock) error {
	ms = append([]Migration(nil), ms...)
	sort.Slice(ms, func(i, j int) bool { return ms[i].Version < ms[j].Version })
	out := make([]sqlstore.Migration, 0, len(ms))
	for i, m := range ms {
		if m.Version <= 0 || (i > 0 && ms[i-1].Version == m.Version) {
			return fmt.Errorf("lockers: %s: invalid or duplicate migration version %d", ns, m.Version)
		}
		var stmt string
		var ok bool
		if kind == StorageMemory || kind == "" {
			stmt, ok = m.SQL[DialectMemory]
		}
		if !ok {
			stmt, ok = m.SQL[d.dialect]
		}
		if !ok {
			return fmt.Errorf("lockers: %s migration %d (%s) has no SQL for %s", ns, m.Version, m.Name, d.dialect)
		}
		out = append(out, sqlstore.Migration{Version: m.Version, Name: m.Name, SQL: stmt})
	}
	return sqlstore.Migrate(ctx, d.st.Writer(), d.st.Dialect(), ns, out, clock.Now)
}
