package cluster

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/latenighthack/lockers/go/internal/store/postgres"
	"github.com/latenighthack/lockers/go/internal/store/sqlstore"
)

// ControlChannel is the NOTIFY channel of cluster changes (map publishes,
// joins, leaves and partition releases). Payloads are empty.
const ControlChannel = "lockers_cluster"

// MigrationComponent is the cluster schema's namespace in the host's
// lockers_migrations table. It is versioned apart from the domain schema
// because it exists only on PostgreSQL clusters.
const MigrationComponent = "lockers_cluster"

//go:embed migrations/*.sql
var migrationFiles embed.FS

// Migrations returns the cluster schema migrations (PostgreSQL).
func Migrations() ([]sqlstore.Migration, error) {
	return sqlstore.LoadMigrations(migrationFiles, "migrations")
}

// PGControl stores shard map versions in PostgreSQL and carries change
// notifications over LISTEN/NOTIFY on ControlChannel. Publishing inserts the
// next version and notifies in one transaction, so a node is told of a map
// exactly when it is durable.
type PGControl struct {
	db  *sql.DB
	dsn string

	mu    sync.Mutex
	sinks map[*pgSub]struct{}
	lst   *postgres.Listener
	stop  context.CancelFunc
}

type pgSub struct{ sink ControlSink }

// OpenPGControl applies the cluster schema migrations on st and uses its
// writer pool; dsn is used for the dedicated LISTEN connection.
func OpenPGControl(ctx context.Context, st *sqlstore.Store, dsn string) (*PGControl, error) {
	ms, err := Migrations()
	if err != nil {
		return nil, err
	}
	if err := sqlstore.Migrate(ctx, st.Writer(), st.Dialect(), MigrationComponent, ms, time.Now); err != nil {
		return nil, fmt.Errorf("cluster: schema: %w", err)
	}
	db := st.Writer()
	return &PGControl{db: db, dsn: dsn, sinks: map[*pgSub]struct{}{}}, nil
}

func (c *PGControl) LoadMap(ctx context.Context, r Ring) (MapSpec, error) {
	var raw string
	err := c.db.QueryRowContext(ctx, `SELECT spec FROM lockers_cluster_maps WHERE ring = $1 ORDER BY version DESC LIMIT 1`, string(r)).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return MapSpec{}, nil
	}
	if err != nil {
		return MapSpec{}, err
	}
	var m MapSpec
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		return MapSpec{}, fmt.Errorf("cluster: undecodable %s map", r)
	}
	return m, nil
}

func (c *PGControl) PublishMap(ctx context.Context, r Ring, spec MapSpec) error {
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	// Serialise publishers per ring; the primary key rejects a lost race too.
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext('lockers_cluster_maps:' || $1))`, string(r)); err != nil {
		return err
	}
	var prev MapSpec
	var raw string
	err = tx.QueryRowContext(ctx, `SELECT spec FROM lockers_cluster_maps WHERE ring = $1 ORDER BY version DESC LIMIT 1`, string(r)).Scan(&raw)
	switch {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		return err
	default:
		if err := json.Unmarshal([]byte(raw), &prev); err != nil {
			return err
		}
	}
	if spec.Version != prev.Version+1 {
		return ErrMapConflict
	}
	if err := spec.validate(r, prev); err != nil {
		return err
	}
	body, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO lockers_cluster_maps (ring, version, spec) VALUES ($1, $2, $3)`, string(r), spec.Version, string(body)); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `SELECT pg_notify($1, '')`, ControlChannel); err != nil {
		return err
	}
	return tx.Commit()
}

func (c *PGControl) Notify(ctx context.Context) error {
	_, err := c.db.ExecContext(ctx, `SELECT pg_notify($1, '')`, ControlChannel)
	return err
}

// Subscribe starts the shared listener on first use. The listener reports
// every (re)subscription as Connected (state must be reloaded) and every
// connection failure as Disconnected.
func (c *PGControl) Subscribe(sink ControlSink) func() {
	s := &pgSub{sink: sink}
	c.mu.Lock()
	c.sinks[s] = struct{}{}
	if c.lst == nil {
		ctx, cancel := context.WithCancel(context.Background())
		c.stop = cancel
		c.lst = postgres.NewListener(postgres.ListenerConfig{DSN: c.dsn, Channel: ControlChannel, Sink: pgSink{c},
			OnError: func(error) { c.each(ControlSink.Disconnected) }})
		c.lst.Start(ctx)
		c.mu.Unlock()
	} else {
		subscribed := c.lst.BackendPID() != 0
		c.mu.Unlock()
		if subscribed {
			sink.Connected()
		}
	}
	return func() {
		c.mu.Lock()
		delete(c.sinks, s)
		c.mu.Unlock()
	}
}

// Close stops the listener.
func (c *PGControl) Close() {
	c.mu.Lock()
	l, stop := c.lst, c.stop
	c.lst, c.stop = nil, nil
	c.mu.Unlock()
	if l != nil {
		stop()
		l.Stop()
	}
}

// Listener exposes the LISTEN connection (tests sever it by backend pid).
func (c *PGControl) Listener() *postgres.Listener {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lst
}

func (c *PGControl) each(f func(ControlSink)) {
	c.mu.Lock()
	var sinks []ControlSink
	for s := range c.sinks {
		sinks = append(sinks, s.sink)
	}
	c.mu.Unlock()
	for _, s := range sinks {
		f(s)
	}
}

type pgSink struct{ c *PGControl }

func (s pgSink) WakeHint(string) { s.c.each(ControlSink.Changed) }
func (s pgSink) RecoverAll()     { s.c.each(ControlSink.Connected) }
