package sqlstore

import (
	"context"
	"database/sql"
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
