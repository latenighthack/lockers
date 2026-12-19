# Lockers in Go — execution plan

Source: `01-lockers-go-handoff.md` (19 Dec 2026). Consumers: Social Go (02), slowpostd (03).

## Context

Add an embeddable Go Lockers server next to the Kotlin one, with the same wire contracts. Social and slowpostd both compose it in process. `lockersd` is only a thin root for development and conformance testing. Kotlin stays a supported implementation and the protocol reference. Go starts on a fresh schema: no data import, no dual writes, no shared tables.

## Pinned baseline

| Item | Value |
|---|---|
| Kotlin reference commit | `b7c2f389daf4a37dc1ae5e9879629bc4d84e9899` (lockers baseVersion 0.1.16 line) |
| Proto sources | `proto/**` at that commit (room, session, push, cluster, broadcast, common, storage) |
| Signing fixtures | `docs/protocol/signing-v1.json` |
| Wire runtime | `github.com/latenighthack/ktbuf/go` (same revision slowpostd pins: `25b66e6`) |
| Go | 1.26 |

These values are recorded in `go/BASELINE.md`, and CI checks the descriptor-set hash.

## Layout (module `github.com/latenighthack/lockers/go`, dir `go/`)

```
go/
  gen/                      generated protobuf + grpc (buf, M-mapped go_package; protos untouched)
  lockers/                  PUBLIC: Host, Config, Extension, Registrar, Tx handle, domain ops
  lockerstest/              PUBLIC: in-process test host helpers for Social/slowpostd tests
  cmd/lockersd/             thin composition root (sqlite default, --postgres)
  internal/
    signing/                SignedContent/scope preimages, session proofs, key rotation
    ring/                   port of sharding-core: hashing, vnodes, shard maps, golden assignments
    store/                  domain store interfaces (CommitBatch, ResolveGroups, AcceptInboxBatch, Ack, ClaimDue …)
    store/memstore          deterministic in-memory double
    store/sqlite            modernc.org/sqlite (pure Go), versioned migrations
    store/postgres          pgx/v5, versioned migrations, LISTEN/NOTIFY
    sched/                  wake generations, one-shot due timers, fake clock (zero periodic discovery)
    room/                   Room service (SubscribeAndSnapshot, PostLockerChanges, locks, GetWriteOutcome …)
    session/                Session service (WatchSession stream, inbox, ack, receipts, DestroySession)
    delivery/               outbox → recipient resolution → gateway batches → inbox; push policy hook
    gateway/                session directory (local / PG claims / optional Redis), PostEvents local+peer
    cluster/                ownership, fencing epochs, NOT_OWNER/EPOCH_STALE, redirects, handoff
    push/                   Push + PushAdmin, provider SPI, dev sink
    protocol/               ktbuf wiring, validation, size limits, status mapping, auth interceptors
    metrics/                no session IDs as labels
```

Public API contract given to Social/slowpostd. It is frozen early and may only grow:

```go
host, err := lockers.New(lockers.Config{...})        // no storage opened yet
host.Register(ext lockers.Extension)                  // schemas/migrations, services, handlers, workers
host.Open(ctx)                                        // open DB, migrate (lockers + extensions), recover, listen
host.Handler() http.Handler                           // ktbuf mux incl. extension services
host.Ready() / host.Shutdown(ctx)
// Extensions get: lockers.Tx-scoped domain ops (CommitBatch etc.), Wake(partition), Clock, Metrics.
```

## Increments

| # | Work | Evidence |
|---|---|---|
| L0 | Scaffold, codegen, BASELINE, lockersd boots on ktbuf, Capabilities RPC; signing + ring ported with golden fixtures | `go test -race ./...`; fixture byte equality |
| L1 | Session auth/proofs, WatchSession stream, DestroySession, room read/write path on memstore; connector JVM suite runs against Go (`LOCKERS_TEST_SERVER=go`) | Unmodified KMP connector opens, auths, disconnects, resumes against both servers |
| L2 | SQLite + Postgres stores, transactional outbox + inbox, delivery, push policy | Shared store conformance suite (CAS, atomic batch failure, crash-after-commit, inbox dedup, replay, ack) on mem/sqlite/pg |
| L3 | sched: wake generations, due timers, LISTEN/NOTIFY, no idle work | Fake clock 24h → 0 queries/0 wakes; real SQL trace silence; final-wake-before-sleep race test |
| L4 | Cluster: PG shard map, fencing, peer RPC gateway, directory, optional Redis | 3-node PG tests: peer loss, stale epoch, gateway migration, offline delivery, reshard during writes, listener disconnect; repeat with Redis |
| L5 | Social extension boots in host; perf comparison vs Kotlin; parity matrix | `docs/go/PARITY.md` |

Social can start on the public API after L2. Standalone release needs L3. Clustered release needs L4.

## Execution: agent waves

Each agent works in its own git worktree, on a branch `go/<area>`. The coordinator merges the branches into `main` locally. Nothing is pushed or published without asking. Implementation work uses Sonnet 5.5. Correctness-critical work uses Opus 5.5: signing, store transactions and fencing, scheduler, cluster.

- **Wave 1 (parallel):** W1a scaffold + codegen + lockersd + public API skeleton (Sonnet). W1b signing + session-proof port with fixtures (Opus). W1c ring/sharding port with golden assignments (Sonnet). W1d Kotlin connector test seam for an external server (Sonnet).
- **Wave 2 (after W1a):** store interfaces + memstore + shared conformance suite (Opus). SQLite and Postgres adapters (Opus). sched (Opus). room service (Sonnet, reviewed). session service + inbox (Sonnet, reviewed).
- **Wave 3:** delivery + gateway local, push. Run the connector suite against Go until green.
- **Wave 4:** cluster (Opus) + optional Redis directory. Idle-trace and 3-node tests.
- **Wave 5:** Social extension integration with the Social agent, perf comparison, parity matrix.

## Coordination

- Social agent (`/social`) and slowpostd agent (`/slowpost`) get the module path, the public API above and the L-milestone timing. Breaking changes to `lockers/` go through the coordinator.
- slowpostd consumes `github.com/latenighthack/lockers/go` through a `replace` to the local checkout until a tag exists.

## Verification

- `cd go && go vet ./... && go test -race ./...`, with Postgres tests gated on `LOCKERS_PG_URL` and run against a local postgres or docker.
- Connector parity: `./gradlew :connector:jvmTest` (Kotlin), then `LOCKERS_TEST_SERVER=go ./gradlew :connector:jvmTest` (Go lockersd subprocess). Tests that need server internals are tagged Kotlin-only and listed in PARITY.md.
- Idle silence: a sched fake-clock test plus a PG `pg_stat_statements` delta over 60 s idle after startup.
