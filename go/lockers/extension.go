package lockers

import (
	"context"
	"database/sql"
	"net/http"
	"time"

	"google.golang.org/grpc"
)

// Dialect names a SQL dialect. DialectMemory is a storage kind whose SQL runs on
// in-process SQLite, so HostDeps.Dialect reports DialectSQLite for it.
type Dialect string

const (
	DialectSQLite   Dialect = "sqlite"
	DialectPostgres Dialect = "postgres"
	DialectMemory   Dialect = "memory"
)

// Migration is one versioned schema step of an extension. Versions are applied
// in ascending order, once, and recorded per extension in the migrations table.
// A Migration may omit a dialect; Open fails if the active dialect has no SQL
// (memory storage prefers a DialectMemory entry and otherwise uses DialectSQLite).
type Migration struct {
	Version int
	Name    string
	SQL     map[Dialect]string
}

// Extension composes extra behaviour into a Host.
type Extension interface {
	Name() string
	// Migrations run once before Open completes, namespaced by Name().
	Migrations() []Migration
	// Register is called inside Host.Register, before Open.
	Register(r Registrar) error
	// Start runs after storage is open and Lockers recovery finished, before Ready.
	Start(ctx context.Context, deps HostDeps) error
	Stop(ctx context.Context) error
}

// Registrar attaches an extension's surfaces to the host.
type Registrar interface {
	// GRPC registers public RPCs on the ktbuf server.
	GRPC(desc *grpc.ServiceDesc, impl any)
	// HTTP mounts a raw route (http.ServeMux pattern) on the public handler.
	HTTP(pattern string, h http.Handler)
	// Privileged registers admin/peer RPCs served by Host.PrivilegedHandler.
	Privileged(desc *grpc.ServiceDesc, impl any)
}

// HostDeps is what an extension receives in Start.
type HostDeps struct {
	DB      DB
	Dialect Dialect
	Clock   Clock
	Wake    WorkScheduler
	Lockers LockersDomain
	Metrics Metrics
	// Domain is the full domain surface (the same value as Lockers):
	// client- and server-authority writes and locker reads.
	Domain *Domain
	// Owned is a WorkScheduler whose partitions each have exactly one owner
	// node cluster-wide (docs/go/CLUSTER.md, "Extension contract"):
	//   - Subscribe(p, fn) runs fn only on p's owner.
	//   - When a node acquires p (startup or takeover) it runs fn once as
	//     recovery: fn must re-read its durable state and re-arm deadlines.
	//   - Schedule, Wake and WakeAfterCommit on a non-owner never run fn
	//     locally: they send an opaque NOTIFY hint that wakes the owner (in
	//     the transaction for WakeAfterCommit on PostgreSQL), whose fn then
	//     re-reads durable state. A deadline therefore has to be durable.
	//   - Losing ownership cancels p's timers on the old node.
	// On a standalone (SQLite, memory or single-node PostgreSQL) host it is
	// the same scheduler as Wake.
	Owned WorkScheduler
}

// DB is the host database.
type DB interface {
	// InTx runs fn in a transaction, committing on nil and rolling back on error.
	InTx(ctx context.Context, fn func(Tx) error) error
	// Raw exposes the pool for reads and for extension-owned tables.
	Raw() *sql.DB
}

// Tx is a transaction handle.
type Tx interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// SQLTx is implemented by every Tx the host passes to DB.InTx callbacks. The
// transaction is the one Lockers domain operations run in, so extension SQL
// and domain changes commit (or roll back) together.
type SQLTx interface {
	Tx
	// AfterCommit runs f once the transaction has committed (never if it
	// rolls back or is retried).
	AfterCommit(f func())
	// Dialect is the SQL dialect of the transaction (DialectSQLite for memory
	// storage).
	Dialect() Dialect
}

// Timer is a one-shot timer.
type Timer interface{ Stop() bool }

// Clock abstracts time; lockerstest provides a fake.
type Clock interface {
	Now() time.Time
	AfterFunc(d time.Duration, f func()) Timer
}

// WorkScheduler drives event-based work with no periodic polling.
type WorkScheduler interface {
	// Schedule arms a one-shot wake for partition at due (earliest pending due wins).
	Schedule(partition string, due time.Time)
	// Wake notifies partition subscribers now.
	Wake(partition string)
	// WakeAfterCommit wakes partition once tx commits (immediately if tx is not host-managed).
	WakeAfterCommit(tx Tx, partition string)
	// Subscribe registers fn for partition wakes. Wakes coalesce while fn runs.
	// The returned function unsubscribes.
	Subscribe(partition string, fn func(ctx context.Context)) (cancel func())
}

// Metrics is a minimal metrics sink. Names are dotted ("lockers.delivery.parked").
// Labels are key, value pairs ("kind", "delivery", "result", "OK"); values are
// bounded enums. Never use session, room, locker, event or work identities as
// label values. NewPrometheusMetrics is a ready-made implementation; a sink may
// also implement GaugeRegistrar to receive scrape-time gauges.
type Metrics interface {
	Inc(name string, labels ...string)
	Observe(name string, value float64, labels ...string)
}

// LockersDomain is the write path extensions must use for locker changes.
// CommitBatch runs inside tx (from HostDeps.DB.InTx) with full Lockers
// authority; see Domain, which implements it and adds server-authority
// writes and reads.
type LockersDomain interface {
	CommitBatch(ctx context.Context, tx Tx, req CommitBatchRequest) (CommitBatchResult, error)
}
