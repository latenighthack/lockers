// Package sqlite opens the Lockers domain store on SQLite (modernc.org/sqlite,
// pure Go).
//
// Single-writer discipline: one owning process. Every read-write transaction
// (domain ops and extension SQL through the same store.Tx) runs on a writer
// pool of exactly one connection and starts with BEGIN IMMEDIATE, so writers
// are serialized in-process (database/sql hands out the one connection in
// turn) and never meet SQLITE_BUSY/SQLITE_LOCKED from each other. Reads (View
// and the host's Raw pool) use a separate pool; file databases run in WAL
// mode so they proceed concurrently with the writer.
//
// Memory databases use the memdb VFS under a unique name: private to one
// Store (never shared cache), real locking between its connections, and
// gone when the Store closes.
package sqlite

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"time"

	msqlite "modernc.org/sqlite"

	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/sqlstore"
)

// Config selects the database.
type Config struct {
	// Path is the database file. Empty with Memory.
	Path string
	// Memory opens a private in-memory database.
	Memory bool
	// BusyTimeout bounds waits for the file lock held by another
	// connection (default 5s).
	BusyTimeout time.Duration
	// ReadConns bounds the read pool (default 4).
	ReadConns int
	// Now stamps migration records (default time.Now).
	Now func() time.Time
}

const (
	sqliteBusy   = 5
	sqliteLocked = 6
)

// NewDialect returns the SQLite dialect.
func NewDialect() *sqlstore.Dialect {
	return &sqlstore.Dialect{
		Name:    "sqlite",
		Stripes: 1,
		IsRetryable: func(err error) bool {
			var e *msqlite.Error
			if errors.As(err, &e) {
				c := e.Code() & 0xff
				return c == sqliteBusy || c == sqliteLocked
			}
			return false
		},
		// A failed SQLite COMMIT is rolled back by the journal: never applied.
		CommitDefinite: func(error) bool { return true },
	}
}

// Open opens (creating and migrating) the store.
func Open(ctx context.Context, c Config, cfg store.Config) (*sqlstore.Store, error) {
	if c.BusyTimeout <= 0 {
		c.BusyTimeout = 5 * time.Second
	}
	if c.ReadConns <= 0 {
		c.ReadConns = 4
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	var base string
	params := url.Values{}
	params.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", c.BusyTimeout.Milliseconds()))
	params.Add("_pragma", "foreign_keys(1)")
	switch {
	case c.Memory:
		var b [8]byte
		_, _ = rand.Read(b[:])
		base = "file:/lockers-" + hex.EncodeToString(b[:])
		params.Set("vfs", "memdb")
	case c.Path != "":
		base = "file:" + (&url.URL{Path: c.Path}).EscapedPath()
		params.Add("_pragma", "journal_mode(WAL)")
		params.Add("_pragma", "synchronous(NORMAL)")
	default:
		return nil, errors.New("sqlite: a path or Memory is required")
	}
	counter := &sqlstore.Counter{}
	drv := &msqlite.Driver{}
	open := func(txlock string) *sql.DB {
		p := url.Values{}
		for k, v := range params {
			p[k] = v
		}
		p.Set("_txlock", txlock)
		return sql.OpenDB(sqlstore.CountingConnector(sqlstore.DSNConnector{Drv: drv, DSN: base + "?" + p.Encode()}, counter))
	}
	w := open("immediate")
	w.SetMaxOpenConns(1)
	w.SetMaxIdleConns(1)
	w.SetConnMaxLifetime(0)
	w.SetConnMaxIdleTime(0)
	r := open("deferred")
	r.SetMaxOpenConns(c.ReadConns)
	r.SetMaxIdleConns(c.ReadConns)
	r.SetConnMaxIdleTime(0)
	fail := func(err error) (*sqlstore.Store, error) {
		_ = r.Close()
		_ = w.Close()
		return nil, err
	}
	if err := w.PingContext(ctx); err != nil {
		return fail(err)
	}
	d := NewDialect()
	if err := sqlstore.Migrate(ctx, w, d, sqlstore.Component, sqlstore.Migrations(d), c.Now); err != nil {
		return fail(err)
	}
	return sqlstore.New(d, w, r, cfg, sqlstore.Options{}, counter), nil
}
