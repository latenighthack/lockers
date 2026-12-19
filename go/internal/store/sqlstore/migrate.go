package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"time"
)

// migrationLockKey serializes PostgreSQL migrators (pg_advisory_xact_lock).
const migrationLockKey = 0x6c6f636b6d696772 // "lockmigr"

func migrationsDDL(d *Dialect) string {
	ver := "INTEGER"
	if d.Postgres {
		ver = "BIGINT"
	}
	return `CREATE TABLE IF NOT EXISTS lockers_migrations (
	extension  TEXT NOT NULL,
	version    ` + ver + ` NOT NULL,
	name       TEXT NOT NULL,
	applied_at TEXT NOT NULL,
	PRIMARY KEY (extension, version))`
}

// Migrate applies the pending migrations of one component (the Lockers
// domain schema is Component; extensions use their own name). Every
// migration is applied and recorded in a single transaction. PostgreSQL
// migrators are serialized with an advisory transaction lock, SQLite ones by
// the single write connection.
func Migrate(ctx context.Context, db *sql.DB, d *Dialect, component string, ms []Migration, now func() time.Time) error {
	ms = append([]Migration(nil), ms...)
	sort.Slice(ms, func(i, j int) bool { return ms[i].Version < ms[j].Version })
	for i, m := range ms {
		if m.Version <= 0 || (i > 0 && ms[i-1].Version == m.Version) {
			return fmt.Errorf("lockers: %s: invalid or duplicate migration version %d", component, m.Version)
		}
	}
	if err := inMigrationTx(ctx, db, d, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, migrationsDDL(d))
		return err
	}); err != nil {
		return fmt.Errorf("lockers: migrations table: %w", err)
	}
	known := 0
	if len(ms) > 0 {
		known = ms[len(ms)-1].Version
	}
	if err := checkNotNewer(ctx, db, d, component, known); err != nil {
		return err
	}
	for _, m := range ms {
		err := inMigrationTx(ctx, db, d, func(tx *sql.Tx) error {
			var n int
			if err := tx.QueryRowContext(ctx, d.rebind(`SELECT COUNT(*) FROM lockers_migrations WHERE extension = ? AND version = ?`),
				component, m.Version).Scan(&n); err != nil {
				return err
			}
			if n > 0 {
				return nil
			}
			if _, err := tx.ExecContext(ctx, m.SQL); err != nil {
				return err
			}
			_, err := tx.ExecContext(ctx, d.rebind(`INSERT INTO lockers_migrations (extension, version, name, applied_at) VALUES (?, ?, ?, ?)`),
				component, m.Version, m.Name, now().UTC().Format("2006-01-02T15:04:05Z"))
			return err
		})
		if err != nil {
			return fmt.Errorf("lockers: %s migration %d (%s): %w", component, m.Version, m.Name, err)
		}
	}
	return nil
}

// ErrSchemaNewer is wrapped by Migrate when the database records a schema
// version newer than the binary knows (a rollback to an older release).
var ErrSchemaNewer = errors.New("database schema is newer than this binary")

// checkNotNewer refuses to run against a schema written by a newer release:
// its migrations may have changed tables in ways this binary does not
// understand, so continuing could corrupt data.
func checkNotNewer(ctx context.Context, db *sql.DB, d *Dialect, component string, known int) error {
	var cur sql.NullInt64
	if err := db.QueryRowContext(ctx, d.rebind(`SELECT MAX(version) FROM lockers_migrations WHERE extension = ?`), component).Scan(&cur); err != nil {
		return fmt.Errorf("lockers: read %s schema version: %w", component, err)
	}
	if cur.Valid && cur.Int64 > int64(known) {
		return fmt.Errorf("lockers: database schema for %q is at version %d but this binary only knows up to %d; refusing to open (downgrade between releases is not supported): %w",
			component, cur.Int64, known, ErrSchemaNewer)
	}
	return nil
}

func inMigrationTx(ctx context.Context, db *sql.DB, d *Dialect, fn func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if d.Postgres {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, int64(migrationLockKey)); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}
