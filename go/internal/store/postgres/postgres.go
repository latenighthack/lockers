// Package postgres opens the Lockers domain store on PostgreSQL through
// pgx/v5 (database/sql via pgx's stdlib connector, so extensions share the
// transaction as *sql.Tx).
//
// Isolation: read-write transactions run READ COMMITTED; each domain
// operation takes explicit row locks on the scope it changes (see the
// sqlstore package doc and the per-op comments). Deadlocks and
// serialization failures re-run the InTx callback. View runs REPEATABLE READ
// READ ONLY, so all reads of one View share a snapshot.
//
// Wakes: a transaction that makes work due issues
// pg_notify(channel, sched.Hint(partition)) before COMMIT, inside the same
// transaction, so the notification is delivered iff the work committed. The
// payload is an opaque 16-hex-char hash; no room or session identity is
// ever sent. Listener consumes it.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/sqlstore"
)

// DefaultChannel is the NOTIFY channel for work wakes.
const DefaultChannel = "lockers_work"

// Config selects the database.
type Config struct {
	// DSN is a pgx connection string (URL or key=value).
	DSN string
	// Channel is the NOTIFY channel (default DefaultChannel).
	Channel string
	// MaxConns bounds the pool (default 16).
	MaxConns int
	// Now stamps migration records (default time.Now).
	Now func() time.Time
}

func pgCode(err error) string {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return pe.Code
	}
	return ""
}

// NewDialect returns the PostgreSQL dialect notifying on channel.
func NewDialect(channel string) *sqlstore.Dialect {
	if channel == "" {
		channel = DefaultChannel
	}
	return &sqlstore.Dialect{
		Name:     "postgres",
		Postgres: true,
		Stripes:  16,
		IsRetryable: func(err error) bool {
			c := pgCode(err)
			return c == "40001" || c == "40P01"
		},
		CommitDefinite: func(err error) bool {
			var pe *pgconn.PgError
			return errors.As(err, &pe)
		},
		Notify: func(ctx context.Context, tx *sql.Tx, partitions []string) error {
			hints := make([]string, len(partitions))
			for i, p := range partitions {
				hints[i] = sched.Hint(p)
			}
			_, err := tx.ExecContext(ctx, `SELECT pg_notify($1, h) FROM unnest($2::text[]) AS h`, channel, hints)
			return err
		},
		TxOptions:   &sql.TxOptions{Isolation: sql.LevelReadCommitted},
		ViewOptions: &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true},
	}
}

// Open connects, migrates and returns the store.
func Open(ctx context.Context, c Config, cfg store.Config) (*sqlstore.Store, error) {
	if c.MaxConns <= 0 {
		c.MaxConns = 16
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	pc, err := pgx.ParseConfig(c.DSN)
	if err != nil {
		return nil, err
	}
	if pc.RuntimeParams == nil {
		pc.RuntimeParams = map[string]string{}
	}
	if pc.RuntimeParams["application_name"] == "" {
		pc.RuntimeParams["application_name"] = "lockers"
	}
	counter := &sqlstore.Counter{}
	db := sql.OpenDB(sqlstore.CountingConnector(stdlib.GetConnector(*pc), counter))
	db.SetMaxOpenConns(c.MaxConns)
	db.SetMaxIdleConns(c.MaxConns)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	d := NewDialect(c.Channel)
	if err := sqlstore.Migrate(ctx, db, d, sqlstore.Component, sqlstore.Migrations(d), c.Now); err != nil {
		_ = db.Close()
		return nil, err
	}
	return sqlstore.New(d, db, db, cfg, sqlstore.Options{}, counter), nil
}
