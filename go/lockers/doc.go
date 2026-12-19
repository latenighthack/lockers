// Package lockers is the embeddable Go Lockers server host.
//
// A Host owns storage, the ktbuf HTTP handlers for the built-in Lockers services
// (Room, Session, Push on the public handler; SessionGateway, PushGateway,
// PushAdmin, BroadcastAdmin, Cluster and Room on the privileged handler) and the
// lifecycle of Extensions that compose extra services, migrations and workers.
//
// Lifecycle: New (nothing opened) → Register extensions → Open (open storage,
// run migrations, start extensions, become Ready) → serve Handler and
// PrivilegedHandler → Shutdown.
//
// # Extension rules
//
// Extensions must route every locker write through the LockersDomain operations
// in HostDeps. They must never write locker, room, key, subscription, inbox or
// outbox tables directly: the domain operations own room/key authority,
// versioning, subscription fan-out and the transactional outbox. Extensions may
// own their private tables (declared through Migrations) and read through Tx.
//
// Extensions do no periodic work: schedule one-shot deadlines with
// WorkScheduler.Schedule and wake with WakeAfterCommit.
package lockers
