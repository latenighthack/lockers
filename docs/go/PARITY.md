# Go vs Kotlin parity matrix (L5)

Kotlin (`server/`, reference commit `b7c2f38`, see [`go/BASELINE.md`](../../go/BASELINE.md)) is the protocol reference. This matrix lists every RPC and feature of the Go port (`go/`) against it.

Status values:

| Status | Meaning |
|---|---|
| **parity** | Same wire behaviour; evidence test linked. |
| **divergence** | Works, but differently from Kotlin on purpose or by consequence. The difference is stated. |
| **missing** | Kotlin has it, Go does not. |
| **Go-only** | Go has it, Kotlin does not. |

Evidence paths are relative to the repository root. "Connector suite" means `LOCKERS_TEST_SERVER=go ./gradlew :connector:jvmTest` ([CONNECTOR-SUITE.md](CONNECTOR-SUITE.md)), which runs the unmodified KMP connector tests against `lockersd`. That suite was **not** re-run for this document; its status is taken from the Go-side docs. Performance numbers are in [PERF.md](PERF.md); the load driver's identical-bytes result (same bytes per fan-out event and per write on both servers) is wire-level evidence for the event and write paths.

## Room service (`room.v1.Room`)

| RPC | Status | Notes | Evidence |
|---|---|---|---|
| `Capabilities` | divergence | Go hard-codes `subscription_revisions` and `snapshot_paging` to true; Kotlin derives them from the store (true for the production store). `max_batch_bytes` = min(8 MiB, locker cap) in both. | [`go/internal/room/room_test.go`](../../go/internal/room/room_test.go) `TestCapabilities`; [`go/lockers/capabilities_test.go`](../../go/lockers/capabilities_test.go) |
| `SubscribeAndSnapshot` | parity | Intent revisions, paging (page cap 64), snapshot leases (4 per room), stale intents. | `room_test.go` `TestSubscribeAndSnapshot`, `TestSnapshotPaging`; PERF.md (d) |
| `Subscription` | parity | Proof-guarded subscribe/unsubscribe with revisions. | `room_test.go` `TestSubscriptionProofsAndIntents` |
| `PostLockerChanges` | parity | Batches up to 64 items, write-request-id replay, `REQUEST_ID_REUSED`, agent flags, per-room write limiter. | `room_test.go` `TestWriteReadAndDeliveryWork`, `TestBatchValidation`, `TestBatchReplayConflictAndReuse`; PERF.md (a), (c) |
| `PostLockerChange` | parity | Single-item form. Without a `write_request_id` Go generates a random op id, as Kotlin does (`RoomServiceImpl.kt:1093`). | `room_test.go`; [`go/lockers/cluster_pg_test.go`](../../go/lockers/cluster_pg_test.go) |
| `DeleteLocker` | parity | Delete receipts. Without an op id the commit has `Op == nil`. | `room_test.go` `TestDeleteReceipts` |
| `GetLocker`, `GetLockers` | parity | | `room_test.go`; [`go/lockerstest/domain_test.go`](../../go/lockerstest/domain_test.go) |
| `GetAllLockers` | parity (probed on both) | Legacy whole-room read, bounded by `MaxLegacySnapshotLockers` (1024). On a 2000-locker room both servers answer the unpaged call with `OUT_OF_RANGE`, complete 4 paged reads, then refuse further first pages with `RESOURCE_EXHAUSTED` until a lease expires: each paged read stores a snapshot lease and both cap leases at 4 per room per 60 s lease lifetime. The L5 refusals were this cap, not a Go divergence. | `room_test.go` (small rooms only); `lockersload` `getall` workload, PERF.md (e) |
| `GetWriteOutcome` | parity | | `room_test.go` `TestAmbiguousAgentOutputIsIndeterminate` and agent tests |
| `LockLocker` | parity | Lock authority is the ported `LockVerifier`; all 15 Kotlin quirks are ported (see Signing). | [`go/internal/signing/fixtures_test.go`](../../go/internal/signing/fixtures_test.go); [`go/lockerstest/owner_test.go`](../../go/lockerstest/owner_test.go) |
| `UnlockLocker` | parity (no dedicated RPC test) | Covered through the `LockVerifier` fixture scenarios and the connector suite; no Go test calls the RPC directly. | `signing/fixtures_test.go` |
| `GetLockScope` | parity (no dedicated RPC test) | Implemented; no Go test calls the RPC directly. | none direct |
| Per-room write/read limiters, CPU admission | parity | Same defaults (50 writes/s per room, burst 100; 100 reads/s per room, burst 200; 1000 reads/s global). **Not configurable in Go** (see gaps). | `go/internal/room/admission.go`; PERF.md shows limiter retries |

## Session, gateway and delivery

| Feature | Status | Notes | Evidence |
|---|---|---|---|
| `Session.WatchSession` (Create, Open challenge, Ack, Ping, replay, supersede) | parity | Open challenge signs bare server bytes in both (no domain separation, ported faithfully). Event frames were byte-identical in the L5 runs (354 B per fan-out event on both). | [`go/internal/session/session_test.go`](../../go/internal/session/session_test.go); PERF.md (a) |
| `Session.DestroySession` | parity | | `session_test.go` `TestDestroySession`, `TestDestroyProofWindow` |
| Session admission and proof capacity limits | parity | | `session_test.go` `TestCreateAdmissionLimits`, `TestProofCapacity` |
| `SessionGateway.PostEvents`, `PostEvent` | parity | Local and peer. Go serves them on the privileged handler behind `x-lockers-peer-token`. | [`go/internal/gateway/gateway_test.go`](../../go/internal/gateway/gateway_test.go) |
| Delivery ordering, retry, park, slow-gateway isolation | parity (Go hardened) | Per-room order across retries; a parked event lets the room move on, as in Kotlin. | [`go/internal/delivery/ordering_test.go`](../../go/internal/delivery/ordering_test.go), `delivery_test.go` |
| Delivery recipients | divergence | Go resolves recipients from `subscriptions` at expansion time (`since_seq < seq`) instead of snapshotting `pending_sessions` into the intent. Unsubscribe and revoke are honoured; no up-to-1024-id write amplification. | `delivery_test.go` `TestUnsubscribeBeforeDeliveryHonoured`; STORE-DESIGN §6 |
| Offline replay | parity | | `session_test.go` `TestReplayPagingAndOrder`, `TestDisconnectResumeReplaysUnacked`; PERF.md (b) |
| Crash between commit and wake | parity (Go tested end to end) | | [`go/cmd/lockersd/crash_test.go`](../../go/cmd/lockersd/crash_test.go) |

## Push, broadcast and admin

| Feature | Status | Notes | Evidence |
|---|---|---|---|
| `Push.RegisterSession`, `UnregisterSession`, `GetPushConfig` | parity | Signed, revisioned credentials; late revisions cannot overwrite. | [`go/internal/push/service_test.go`](../../go/internal/push/service_test.go) `TestRegistrationRequiresPositiveSignedRevisions`, `TestLateCredentialRevisionsCannotOverwrite`, `TestGetPushConfigReportsConfiguredBackendsOnly` |
| `PushGateway.SendPush` | parity | One send per backend, stable delivery identity (matches the Kotlin formula). | `service_test.go` `TestSendPushDispatchesOnePerBackend`, `TestStableIDMatchesKotlinFormula` |
| APNs provider | parity | Request shape and error classification. | [`go/internal/push/providers_test.go`](../../go/internal/push/providers_test.go) |
| FCM provider | parity | | `providers_test.go` |
| **Web push provider** | **missing** | The registration type and VAPID key plumbing are recognised in `go/internal/push/types.go` and `grpc.go`, but no provider is implemented, so web registrations cannot be supported or drained. Kotlin: `WebPushEndpointTest`, `PushServiceImpl`. | none (Kotlin: `server/src/test/.../WebPushEndpointTest.kt`) |
| Dev push sink | Go-only | With no real provider configured the sink serves every backend and records attempts; `DisableSink` turns it off. | [`go/lockers/push_host_test.go`](../../go/lockers/push_host_test.go) |
| Push retry, backoff, dead letters, replay | parity | | `service_test.go` `TestRetryBackoffThenSuccess`, `TestExhaustedRetriesDeadLetterThenReplay` |
| `PushAdmin` (queue stats, drain, list/retry/purge dead letters) | parity | Admin token via `x-admin-token`; see privileged routes below. | `service_test.go` `TestAdminBoundsAndValidation`, `TestRetryDeadLettersSkipsExpiredWindowAndMissing`, `TestPurgeIsIdempotentForRetainedIdentity` |
| `BroadcastAdmin.Broadcast` | divergence | Same result. Go makes broadcast-to-all paged extension work instead of Kotlin's unbounded `getAllSessions()` scan. Reuses the per-session inbox fan-out. | [`go/internal/push/broadcast_test.go`](../../go/internal/push/broadcast_test.go) `TestBroadcastAllPagesPastOnePage` |
| Privileged routes without a token | divergence | Kotlin does not mount admin routes when no token is configured (404). Go always mounts them and answers `UNAUTHENTICATED`. | [`go/lockers/capabilities_test.go`](../../go/lockers/capabilities_test.go) `TestPrivilegedAuth` |
| `Cluster.GetTopology` | parity (no dedicated test) | Implemented in `go/lockers/cluster.go`; no Go test calls it directly. | none direct |

## Server model

| Feature | Status | Notes | Evidence |
|---|---|---|---|
| Agents (trusted `LockerAgentRegistry`, transactional inline agent, indeterminate outcome) | parity | Go registry is in-process and trusted, default none. Kotlin tests that inject a registry are Kotlin-only (below). | `room_test.go` `TestExampleAgentDerivesGameLocker`, `TestTransactionalAgentAppliesInline` |
| Extensions | divergence | Kotlin `ServerExtension` (`install(Routing)`, `start`, `stop`) maps to Go `Extension` (`Registrar.HTTP`, `Start`, `Stop`). Go adds real domain ops (`CommitBatch`, `CommitServerWrites`, `GetLockers`, `ListLockers`, `RoomSeq`) inside the extension's own transaction, plus extension migration streams. | [`go/internal/room/extension_test.go`](../../go/internal/room/extension_test.go); [`go/lockerstest/domain_test.go`](../../go/lockerstest/domain_test.go) |
| Idle quiescence | divergence (Go stricter, with a caveat) | Go: no periodic work; SQL happens only at due times (wake generations, `NextDue`, `NextExpiry`, LISTEN/NOTIFY). Kotlin removed its idle polling loops at `b7c2f38` but still ran about 0.25-0.8 SQL calls/s while idle in the L5 run (periodic `count(*)` gauge queries on the outbox and push tables). In the L5 run Go issued zero SQL in one 20 s window and, in the next, one expiry drain of 890 statements (a per-row `DELETE FROM used_proofs` plus a `capacity` upsert for each of 440 expired proofs). That was due-time work left by earlier workloads, not polling. Pruning is now set-based: one bounded `DELETE` per retention table and one multi-row `capacity`/`inbox_ledger` update per page (17 statements for 300 expired receipts in the store conformance test, against 916 before). | [`go/lockers/idle_internal_test.go`](../../go/lockers/idle_internal_test.go) `TestIdleHostIssuesNoSQL`; `go/internal/sched/store_test.go` `TestIdle24hZeroDiscovery`; PERF.md (e) |
| Retention / expiry | divergence | Kotlin's daily cleanup slot becomes one expiry timer armed from `NextExpiry`. | `go/lockers/expiry_internal_test.go` `TestExpiryPrunesAtDueTimeThenSilence`; `storetest` "pruning is bounded, set-based and releases receipt quotas" |
| Storage | divergence | Kotlin: ktstore key-value encodings (Postgres, in-memory). Go: fresh relational schema with versioned per-dialect migrations; `memory`, `sqlite` and `postgres`. No data import, no shared tables, no dual writes. A binary refuses a database newer than it knows. | `go/internal/store/storetest` conformance on mem/sqlite/pg; [STORE-DESIGN.md](STORE-DESIGN.md) |
| Signing and session proofs | parity | Kotlin-generated fixtures replayed byte for byte. 15 Kotlin behaviours that look like bugs are ported faithfully and flagged in [`go/internal/signing/NOTES.md`](../../go/internal/signing/NOTES.md) (e.g. no domain separation on the Open challenge, lax `verify`, burned nonces stay burned, TOFU room-root claims). Go compares stored `LockState` structurally where Kotlin compares raw bytes. | [`go/internal/signing/signing_test.go`](../../go/internal/signing/signing_test.go), `fixtures_test.go` |
| Metrics | divergence | Kotlin: Micrometer registry with JVM metrics on `/metrics`. Go: dependency-free Prometheus exporter (`--metrics-listen`), queue age, retries, parks, wake causes, gateway misses, stale ownership, bounded labels, no identities. Metric names and labels were not diffed. | [`go/lockers/prometheus_test.go`](../../go/lockers/prometheus_test.go) |
| OpenTelemetry `traceparent` propagation | **missing** | Kotlin extracts it for unary and WebSocket calls. Not ported. | none |
| API-gateway `/ws_` paths, CORS | Go-only (opt-in) | `Config.APIGatewayPaths`, `Config.AllowedOrigins`; default off, matching Kotlin's behaviour. | [`go/BASELINE.md`](../../go/BASELINE.md) open questions 3 and 4 (no dedicated test checked) |
| Resource-limit and config knobs | **missing** | Kotlin: `LockersConfig` / `ServerResourceLimits` environment variables (rates, bursts, snapshot, inbox and subscription caps, claim timings). Go applies the same defaults but exposes only `MaxMessageBytes` and `MaxLockerPayloadBytes`. | `go/internal/room/admission.go` (`DefaultLimits`) |

## Cluster modes

| Mode | Status | Notes | Evidence |
|---|---|---|---|
| Single node (`LOCKERS_ROOM_OWNERSHIP=local`) | parity | `lockersd` without `--node-id`/`--peers`. | all single-node tests |
| Claim mode (`claim`, Kotlin v0.1.10) | divergence | Go cluster mode is the claim design re-implemented: PostgreSQL is the only authority, row-locked `partition_owners` epochs fence writers, peer RPC forwards writes (`fwd=1`) and delivers to remote gateways, static roster, `NOT_OWNER` redirects to `--public-addr`. Configured by flags (`--node-id`, `--peers`, `--lease-ttl` …), not `LOCKERS_ROOM_OWNERSHIP`/`LOCKERS_CLAIM_*`. Timings and schema differ. No Go equivalent of `scripts/claim-load.sh` has been run. | [`go/lockers/cluster_pg_test.go`](../../go/lockers/cluster_pg_test.go) (3-node PG: cross-node delivery, peer loss, stale epoch, gateway migration, offline delivery, reshard during writes, listener disconnect); [CLUSTER.md](CLUSTER.md) |
| Ring mode (`ring`, deprecated in Kotlin) | missing (by design) | Ring sharding, advisory-lock leases, `shard_map` and `LeaseMutationFence` are not ported. The ring's partition function lives in `go/internal/ring` and matches Kotlin bit for bit. | `go/internal/ring/golden_test.go` |
| Optional Redis/Valkey session directory | Go-only | PostgreSQL stays authoritative; Redis failure costs latency only. `RedisMaxStaleness` is not a `lockersd` flag. | `cluster_pg_test.go` (each scenario with and without Redis; skipped when no redis-server) |

## Owner-only access (Go-only extension)

Full specification: [OWNER-ONLY.md](OWNER-ONLY.md). Go-only; the Kotlin server **ignores** every field it adds and therefore does **not** enforce owner-only keyspaces. Do not point owner-only clients at a Kotlin server.

| Aspect | Status | Notes | Evidence |
|---|---|---|---|
| Owner-only keyspaces: reads, snapshots, live delivery, replay | Go-only | Policy is a pure function of (room, keyspace): `Config.AccessPolicy`, an `Extension` method, or `lockersd --owner-only-keyspaces`. | [`go/lockerstest/owner_test.go`](../../go/lockerstest/owner_test.go) (memory, sqlite, postgres); `go/internal/delivery` `TestOwnerOnlyEventsReachOnlyVerifiedSubscriptions`; connector `OwnerOnlyAccessTests` (go mode only) |
| Wire additions | Go-only, additive, Kotlin-ignored | `common.v1.OwnerAttestation`; `owner_attestation = 21` on `SubscriptionRequest` and `SubscribeAndSnapshotRequest`; `session_id`/`proof`/`owner_attestation` = 3/4/5 on `GetLockerRequest` and `GetLockersRequest`, 12/13/14 on `GetAllLockersRequest`. New proof operations `get-locker`, `get-lockers`, `get-all-lockers`. Unset, requests are byte-for-byte unchanged. | fixtures `docs/protocol/owner-read-v1.json`, Kotlin `OwnerReadFixturesTest`, Go `signing/owner_fixtures_test.go` |
| Cluster | Go-only | Reads enforced on any node from the shared store; forwarded writes carry the attestation; delivery filtering runs on every node. | [`go/lockers/cluster_owner_pg_test.go`](../../go/lockers/cluster_owner_pg_test.go) |

Limits (from OWNER-ONLY.md):

- Only `lockersd` / `go/lockers` enforce it. A Kotlin server, or a Go server with no policy, serves everything.
- The policy must be pure and cheap: it runs on every read and delivery. Several sources combine with owner-only winning. Keyspaces outside the int32 range, and `math.MinInt32`, are always open.
- The signing key is the effective lock key (KEYSPACE lock, else ROOM lock) for a keyspace scope, and the ROOM lock key only for a whole-room owner view. A per-keyspace owner cannot unlock the whole room view. An owner-only scope with no effective lock, or a lock without a public key, is always denied.
- Every denial is the same `PERMISSION_DENIED` "Owner attestation required", so a response does not reveal whether a locker exists.
- Whole-room `GetAllLockers` and `SubscribeAndSnapshot` degrade silently (owner-only keyspaces left out) when the attestation is missing or invalid; a keyspace-scoped read is denied. A *present but invalid* attestation on a whole-room snapshot is denied.
- A subscription stores its owner verification. Every subscribe overwrites it, so subscribing again without an attestation downgrades it. After a key ratchet new attestations must use the new key, but existing subscriptions keep their verification until they subscribe again.
- Each attestation is bound to one request through the session-proof nonce, and the nonce is burned (a replay is rejected).
- Version conflicts in an owner-only keyspace omit `ExistingLocker` unless the write is signed by the effective key.
- Writes, `Unsubscribe`, `GetLockScope` and `GetWriteOutcome` are not gated.
- Connector support is opt-in: the `RoomReadAuthority` hook defaults to `null`.
- The performance cost of the policy has not been measured (the L5 workloads run with no policy).

## Kotlin-only connector tests (skipped in go mode)

From [CONNECTOR-SUITE.md](CONNECTOR-SUITE.md): they need `ServerCore` internals or Kotlin-only hooks. Go-side equivalents are listed there; none is a parity failure.

- `InlineMoveClientTests` (2 tests; inject a Kotlin `LockerAgentRegistry`)
- `PushRegistrationTests` › a registered device receives a push (injects a `RecordingPushProvider`)
- `ReviewDestroyReconnectTests` (3 tests; assert on the Kotlin session store)
- `ReviewExpiredRatchetTests` › lost committed HTTP reply (deletes write receipts in the Kotlin `Database`)
- `ReviewNotificationContextTests` › partial push metadata survives live and offline replay (polls the Kotlin inbox store)

## Observed in the L5 performance run

Numbers are in [PERF.md](PERF.md) (one machine, shared with other work; treat ratios under about 20% as noise). What the run shows about parity:

- **Wire bytes are identical.** 354 B per fan-out event, 372 B per single write, 351 B per replayed event and 18 292 B per snapshot page on both servers.
- **Below saturation Go is as fast or faster.** At 100 writes/s with 5 subscribers per room, delivery p95 was 5.3 ms on Go and 10.5 ms on Kotlin; write RPC latency was close. Snapshot of a 2000-locker room: 81 ms vs 506 ms (p95). Catch-up replay of 20 000 queued events: 0.2 s vs 4.0 s.
- **SQL:** Go issued 0.62x the calls of Kotlin per fan-out write, 0.70x per batch item, 0.08x per snapshot page and 0.02x for replay. Server CPU was 0.15x (fan-out) and 0.06x-0.07x (replay, snapshot); RSS about 40-47 MB vs about 530-560 MB.
- **Bulk delivery (investigated after L5).** The L5 catch-up queue phase (Go 32 s vs Kotlin 19 s) was machine contention stretching a per-event critical section: each delivered event was its own transaction that locked the recipients' `inbox_ledger` rows and then ran about 30 statements, so concurrent rooms serialized on those rows. A quiet re-run of the L5 build took 7.2 s. Go now delivers a room's backlog in batches (one transaction per run of up to 64 claims, then one settle transaction); see [STORE-DESIGN.md](STORE-DESIGN.md) §4.5. In the re-run Go's queue phase was 7.2 s against Kotlin's 19.2 s, and batch delivery measured from the committed write was 34 ms p95 against Kotlin's 339 ms. Batch delivery measured from the intended start (including admission retries) is still 16 s p95 on Go against 11 s on Kotlin, but the mean of total time including retries is the same on both (2.84 s), Go's p50 is lower (0.4 s vs 2.0 s), and both are bound by the same global CPU admission bucket: the p95 gap is which writes win the retry lottery, not delivery.
- **Limiters are shared.** Both servers rate-limit identically (`RESOURCE_EXHAUSTED`, status 8), so writes/s and items/s agree by construction on the heavier runs.

## Known gaps

1. **Web push provider not ported** (missing). Web registrations cannot be delivered by Go.
2. **OpenTelemetry trace propagation not ported.**
3. **Resource limits and most `LockersConfig` knobs are not configurable in Go**, although defaults match. Operators cannot raise the per-room write/read limiters, snapshot caps or inbox caps, and the L5 snapshot workload had to stay under them.
4. ~~`GetAllLockers` on rooms over 1024 lockers~~ Resolved: Kotlin behaves the same (snapshot lease cap; see the `GetAllLockers` row).
5. **`Capabilities` store flags are hard-coded true** in Go.
6. **Ring ownership mode, `LOCKERS_ROOM_OWNERSHIP`, and Kotlin's claim environment variables have no Go counterpart.** Go cluster behaviour was tested on 3 in-process nodes against PostgreSQL, but there is no multi-process Go cluster load run and no Go equivalent of `scripts/claim-load.sh`.
7. **Cluster known gaps** ([CLUSTER.md](CLUSTER.md)): clock skew between hosts must stay well below lease TTL minus renew interval; a crashed node's in-flight delivery waits up to `work-lease` after takeover; agent work keeps a fixed 30 s lease; push workers are not partitioned by ownership; every node runs the (idempotent) expiry partition; Redis staleness is bounded by 5 s and not exposed as a flag.
8. **No Kotlin-to-Go data migration** (fresh schema by design); a deployment cannot switch implementations in place.
9. **`UnlockLocker`, `GetLockScope` and `Cluster.GetTopology` have no direct Go RPC test.**
10. **Metric names and labels were not diffed** against Kotlin's, so dashboards and alerts need review before a switch.
11. **Privileged routes are always mounted in Go** (answering `UNAUTHENTICATED` without a token), unlike Kotlin's 404.
12. **ktbuf error mapping for non-zero statuses** was not diffed against the Kotlin ktor server (BASELINE open question 6); connector-suite results are the only evidence.
13. **Owner-only is unmeasured for performance and unenforced on Kotlin** (see above).
14. ~~Bulk delivery into offline inboxes is slower on Go than Kotlin~~ Resolved by batched room runs (see above). Only the batch p95 from the intended start remains higher, and that is set by admission retries.
15. ~~Expiry pruning is row at a time~~ Resolved: set-based on both dialects (see the idle row).
16. **The L5 numbers come from a single run on a shared machine** with Postgres durability off; re-run `scripts/go-vs-kotlin-bench.sh` before quoting them.
17. **The connector JVM suite was not re-run for this document.** Re-run it in both modes before treating the matrix as current.
