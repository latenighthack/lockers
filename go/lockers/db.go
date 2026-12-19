package lockers

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"sync/atomic"

	_ "modernc.org/sqlite"
)

var memSeq atomic.Uint64

type hostDB struct {
	raw *sql.DB
	pin *sql.Conn // keeps a shared in-memory database alive
}

func openDB(ctx context.Context, cfg Config) (*hostDB, Dialect, error) {
	switch cfg.Storage {
	case StorageMemory, "":
		dsn := fmt.Sprintf("file:lockers-mem-%d?mode=memory&cache=shared&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)", memSeq.Add(1))
		raw, err := sql.Open("sqlite", dsn)
		if err != nil {
			return nil, "", err
		}
		pin, err := raw.Conn(ctx)
		if err != nil {
			raw.Close()
			return nil, "", err
		}
		return &hostDB{raw: raw, pin: pin}, DialectSQLite, nil
	case StorageSQLite:
		if cfg.DSN == "" {
			return nil, "", errors.New("lockers: sqlite storage requires a DSN")
		}
		dsn := "file:" + cfg.DSN + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
		raw, err := sql.Open("sqlite", dsn)
		if err != nil {
			return nil, "", err
		}
		if err := raw.PingContext(ctx); err != nil {
			raw.Close()
			return nil, "", err
		}
		return &hostDB{raw: raw}, DialectSQLite, nil
	case StoragePostgres:
		return nil, "", errors.New("lockers: postgres storage is not implemented yet")
	}
	return nil, "", fmt.Errorf("lockers: unknown storage %q", cfg.Storage)
}

func (d *hostDB) Raw() *sql.DB { return d.raw }

func (d *hostDB) Close() error {
	if d.pin != nil {
		d.pin.Close()
	}
	return d.raw.Close()
}

type hostTx struct {
	*sql.Tx
	after []func()
}

func (t *hostTx) afterCommit(f func()) { t.after = append(t.after, f) }

func (d *hostDB) InTx(ctx context.Context, fn func(Tx) error) error {
	sqlTx, err := d.raw.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	tx := &hostTx{Tx: sqlTx}
	if err := fn(tx); err != nil {
		_ = sqlTx.Rollback()
		return err
	}
	if err := sqlTx.Commit(); err != nil {
		return err
	}
	for _, f := range tx.after {
		f()
	}
	return nil
}

const migrationsDDL = `CREATE TABLE IF NOT EXISTS lockers_migrations (
	extension TEXT NOT NULL,
	version   INTEGER NOT NULL,
	name      TEXT NOT NULL,
	applied_at TEXT NOT NULL,
	PRIMARY KEY (extension, version))`

// migrate applies pending migrations for one namespace. Every migration is
// applied and recorded in a single transaction.
func (d *hostDB) migrate(ctx context.Context, ns string, dialect Dialect, kind StorageKind, ms []Migration, clock Clock) error {
	if _, err := d.raw.ExecContext(ctx, migrationsDDL); err != nil {
		return err
	}
	ms = append([]Migration(nil), ms...)
	sort.Slice(ms, func(i, j int) bool { return ms[i].Version < ms[j].Version })
	for i, m := range ms {
		if m.Version <= 0 || (i > 0 && ms[i-1].Version == m.Version) {
			return fmt.Errorf("lockers: %s: invalid or duplicate migration version %d", ns, m.Version)
		}
	}
	for _, m := range ms {
		var n int
		if err := d.raw.QueryRowContext(ctx, `SELECT COUNT(*) FROM lockers_migrations WHERE extension = ? AND version = ?`, ns, m.Version).Scan(&n); err != nil {
			return err
		}
		if n > 0 {
			continue
		}
		var stmt string
		var ok bool
		if kind == StorageMemory || kind == "" {
			stmt, ok = m.SQL[DialectMemory]
		}
		if !ok {
			stmt, ok = m.SQL[dialect]
		}
		if !ok {
			return fmt.Errorf("lockers: %s migration %d (%s) has no SQL for %s", ns, m.Version, m.Name, dialect)
		}
		err := d.InTx(ctx, func(tx Tx) error {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return err
			}
			_, err := tx.ExecContext(ctx, `INSERT INTO lockers_migrations (extension, version, name, applied_at) VALUES (?, ?, ?, ?)`,
				ns, m.Version, m.Name, clock.Now().UTC().Format("2006-01-02T15:04:05Z"))
			return err
		})
		if err != nil {
			return fmt.Errorf("lockers: %s migration %d (%s): %w", ns, m.Version, m.Name, err)
		}
	}
	return nil
}
