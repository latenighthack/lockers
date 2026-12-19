# Idle quiescence: no polling in Lockers

Status: proposed (handoff from Fullhouse, 2026-12-02). Baseline: v0.1.22. Ships as one release, v0.1.23,
with no ktstore release.

## Goal

In every deployment mode, writes trigger all of Lockers' work; nothing polls Postgres:

- **Idle, empty database:** no queries and no timers.
- **Delivery and push retries, expired leases, due agent work:** one-shot timers set for the
  stored due time. They exist only while such work exists.
- **Retention and expiry:** at most one cleanup run per day, and only when expired data exists.
- **Other nodes' commits (clustered and claim modes):** Postgres `LISTEN/NOTIFY` wakes the other
  nodes. The only loops left are the ones inherent to leases: the shard-map poll and claim renewal.

Background: Fullhouse prod is a single node (`LocalRoomOwnership`). Idle polling there once sent
~0.9 GB/h of JDBC spans. 511cc9c (v0.1.17) added in-process wakeups, but the fallback polls below
remain.

## Recurring work today (idle, single node)

| # | Loop | Where | Idle cadence | Guards against |
|---|------|-------|--------------|----------------|
| 1 | Room delivery lane 0 fallback | `DeliveryWorker.start` (`IDLE_POLL_*`) | 250 ms → 5 s | retries, expired leases, other nodes' commits |
| 2 | Room delivery lanes 1–3 | same (`IDLE_LANE_POLL_MS`) | 30 s each | same |
| 3 | Push claim fallback | `PushServiceImpl` (`CLAIM_POLL_*`) | 250 ms → 5 s | same, for push |
| 4 | Push maintenance | `PushServiceImpl.maintainWhileActive` (`MAINTENANCE_*`) | 1 s → 30 s | expired pending pushes, completed-push pruning, gauge seeding |
| 5 | Agent discovery | `AgentWorkflow.discover` (`IDLE_SCAN_*`, horizon `now + idleScanMaxMs`) | 1 s → 5 s | due agent work |
| 6 | Agent receipt prune | `AgentWorkflow.start` | 60 s | retention |
| 7 | Operations snapshot | `MonolithComponent` `operationsScope`, `PushServiceImpl` (`OPERATIONS_INTERVAL_MILLIS`) | 5 s | queue gauges (several COUNT queries) |
| 8 | Session watch, per open stream | `SessionServiceImpl` (`SESSION_WATCH_*`) | 1 s → 10 s | session deleted by another node |
| 9 | Resolved-entry prune | `DeliveryOutboxStore.claim` → `pruneResolved` (`PRUNE_INTERVAL_MS`) | each claim, 60 s throttle | retention, traffic-dependent |

Unchanged:
- Lease-renewal heartbeats run every 10 s only while work is in flight and end with it.
- The capacity recount runs once, 10 min after start.
- The cluster and claim loops (`OwnerLifecycle`, `PostgresShardMapSource`, `ClaimRenewalService`)
  are inactive on a single node.

## Design

### A. Due-time timers replace fallback polls (1, 2, 3, 5)

Every queue already has a due index: `ServerOutboxHead.due` (`dueAt = max(leaseUntil, retryAfter)`),
`PushWorkDefinitionV3.due` (per backend) and `AgentWorkDefinitionV3.due`.

- Add `nextDueAt(now): Long?` to the outbox and push stores. It is one indexed `query(1)` for the
  earliest row due after `now`. `AgentWorkStore.upcoming` already returns `nextDueAt`; remove its
  `horizon` cap (`now + idleScanMaxMs`) so far-future work arms a long timer instead of a 5 s
  rescan.
- Worker loop, per queue: drain until a claim returns empty, read `nextDueAt`, then wait on the
  existing conflated wake channel with timeout `nextDueAt - now`. With no due row, wait without a
  timeout. A wake restarts the loop. Delete the backoff constants.
- Only one coroutine per queue holds the timer. Room lanes 1–3 wait on the channel without a timeout.
- Writes that set a future due time also signal the channel, so the timer holder re-reads
  `nextDueAt`. These are `retryIfPending`/`retry`/`release` (`retryAfter`) and claims
  (`leaseUntil`).
- Crash recovery needs no extra work. The startup drain's `nextDueAt` includes leases left by a
  dead process (≤ 30 s out), so one timer covers them.
- `claim()` keeps its inline deadline parking: past-deadline rows still become due and are parked
  when claimed.

### B. Gauges without polling (4 seeding, 7)

- Seed counts once at startup from the existing `snapshot()`, then keep them in memory. Update them
  where `CapacityCounters` and `metrics?.event` already fire: enqueue, accepted, park, retry,
  complete, resolve and prune.
- Compute time-based gauges (oldest age, wait) inside the Micrometer gauge function from a cached
  `oldestEnqueuedAt`, refreshed by the same writes. Reading metrics for export does no I/O.
- Delete the 5 s operations loops and push `seedGauges` polling. Keep `snapshot()` for operator RPCs
  and tests.

### C. Daily cleanup (4, 6, 9)

Retention and expiry horizons are measured in days: push `retryWindowMs` is 30 days, and outbox and
push `completedRetentionMs` and agent `retentionMs` are 31 days each. Doing this work hourly or per
row buys nothing.

**Schedule.** Each store's cleanup runs only in a daily slot, `cleanupSlotUtc` (default 04:00 UTC).
When armed, the timer fires at the first slot on or after the store's next expiry:

- Empty or not-yet-expired stores arm a single timer for a slot days away.
- When expired data exists, cleanup runs at most once a day per store. All three stores share the
  slot, so in practice one cleanup runs per day.
- Rows can outlive their retention by up to a day, and pushes past their retry window are
  dead-lettered up to a day late. Both are acceptable.

**`nextExpiryAt(): Long?` per store** is the minimum over its expiry indexes, using one `query(1)`
each:

- **Room outbox:** `entriesDefinition.completed` first row + `completedRetentionMs`. `accepted()`
  deletes delivered entries immediately, so this holds only operator-resolved parked entries
  (`resolveParked`). It is usually empty.
- **Push:**
  - `PushRetentionDefinitionV3.pendingCreated` first row + `retryWindowMs` parks expired pending
    pushes.
  - `PushWorkDefinitionV3.completed` first row + `completedRetentionMs` prunes completed pushes.
- **Agent:** `AgentWorkDefinitionV3.completed` first row + `retentionMs`.

**On fire:**
1. Re-read the wall clock. If the slot hasn't arrived (because of a clock step), re-arm and return.
2. Run the existing bounded routine (`pruneResolved`, `maintain`, `pruneAgentReceipts`) in 128-row
   pages until a page comes back short. All of this run's work finishes inside the slot.
3. Re-read `nextExpiryAt` and arm the next slot, or disarm if there is none.

**Arming:**
- Arm on startup, after the first `nextExpiryAt` read.
- A write that creates a row needing cleanup can only move the timer earlier. These are push
  enqueue, `resolveParked`, and push or agent completion. The write computes the row's expiry in
  memory and rounds it up to a slot, with no query on the write path. Since expiries are 30+ days
  out, these writes almost never change an armed timer.

**Decisions:**
1. **Resolved-entry pruning leaves `claim()`.** Delete the `pruneResolved(now)` call in `claim()` and
   the `PRUNE_INTERVAL_MS`/`prunedAt` throttle. The daily cleanup is now the only caller. Claims get
   cheaper, and pruning no longer depends on traffic.
2. **Push expiry is a cleanup expiry, not a delivery due time.** Do not fold the 30-day deadline into
   `PushWorkDefinitionV3.due`. That index is frozen, and folding the deadline in would push retry
   scheduling out by a month. `claim()` keeps its inline `parkExpired` check. The daily cleanup
   covers pushes that never come due, such as pushes for a backend with no configured provider.
   Delete `maintainWhileActive` and `MAINTENANCE_*`.
3. **One `DueTimer` utility** (an armed instant plus a conflated wake channel, which can be pulled
   earlier) serves both (A) and (C). Each queue's delivery timer and each store's cleanup timer is an
   instance.

### D. Cross-node wakeups with `LISTEN/NOTIFY` (1, 2, 3, 5, 8 across nodes)

Nothing in Lockers or ktstore uses `LISTEN/NOTIFY` today; the only mention is a note in
`PostgresShardMapSource.kt:175`. Everything below lives in Lockers. Lockers already opens its own
JDBC connections (`tools/PostgresConnections.kt`), so ktstore needs no change or release.

**`WakeSource`.** Every place that signals in-process work today (`signalWork()`, `wake()`,
`submit()`, `workAvailable.trySend`) calls `wakeSource.wake(kind, payload)` instead.
`PostgresNotifyWakeSource` wakes locally and also sends a NOTIFY. `InProcessWakeSource` (tests and
non-Postgres backends) only wakes locally. Use `PostgresNotifyWakeSource` by default whenever the
backend is Postgres, in every mode. On a single node it costs one idle connection and keeps
single-node and clustered behavior identical.

**Channels.** Each payload is short, so a node can ignore wakes that aren't for it:

- `lockers_delivery`: payload is the queue name (`room`).
- `lockers_push`: payload is the backend number.
- `lockers_agent`: payload is empty.
- `lockers_session`: payload is the session id (hex), sent on session destruction.

**Sending happens after commit.**
- NOTIFY goes out only after the store call's transaction has committed. That's the same point
  where the in-process signal must already fire, so a woken node never reads before the write is
  visible.
- Audit each wake site. Several writes commit inside a larger room transaction ("source writes,
  sequences, and indexed durable delivery commit on the same storage connection"). Any wake fired
  inside a transaction must be deferred until it commits; add a small `afterCommit` queue on the
  Lockers side if needed.
- A rolled-back write sends nothing.
- `PostgresNotifyWakeSource` holds one dedicated sender connection outside the pool, with
  autocommit on. It runs `SELECT pg_notify(?, ?)` for each wake, through a conflated per-channel
  buffer, so a burst of commits sends one notification per channel and payload. Sending is
  fire-and-forget off the write path. A send failure is logged and counted; it never fails the
  write.
- **Gap:** a node can crash after commit but before NOTIFY. The other nodes then wake from their own
  recovery triggers instead: a lease or claim changing hands (`OwnerLifecycle`
  reconcile, `ClaimRenewalService` demotion or steal) signals every local queue, and so does any
  node's startup drain. Write a test for this.

**Receiving.**
- Use one dedicated listener connection outside the pool, with autocommit on. It is never pooled
  and must never go through PgBouncer in transaction mode.
- Run `LISTEN` on every channel, then block in `PGConnection.getNotifications(0)`. In pgjdbc, 0
  means wait indefinitely; never pass a polling timeout. Route each notification to the matching
  `DueTimer` or wake channel. Ignore the node's own notifications (compare `PGNotification.pid`
  with the sender connection's backend pid), or let them cause a harmless extra drain.
- Use TCP keepalive on the socket instead of an application-level ping, so the listener runs no
  timer.

**Reconnect.** Postgres doesn't queue notifications for a disconnected listener.
- On connect and on every reconnect: `LISTEN` first, then signal every local queue. Each queue
  re-reads `nextDueAt` and drains, and each open session stream re-checks its row once.
- Reconnect with exponential backoff (250 ms → 30 s, with jitter). This loop runs only while
  Postgres is unreachable.
- While the listener is down, cross-node wakes may arrive late, but no data is lost: rows stay
  durable and local due times are still honored.
- Expose a `lockers.wake.listener.connected` gauge and a reconnect counter.

**Session watch (8).** Delete the loop in every mode.
- Local destruction already closes the stream through `closeSessionStream`.
- Remote destruction arrives on `lockers_session`; close the matching stream.

**Unchanged.**
- The shard-map poll (`PostgresShardMapSource`, 5 s) is the safety net for lease epochs.
- The claim-renewal heartbeat is inherent to TTL leases.

Both belong to the cluster design (`docs/design/claim-ownership.md`). The daily cleanup and the
due-time timers work the same on every node. Several nodes may run cleanup in the same slot; the
existing routines are idempotent under the store's locks.

**Removed.** `IDLE_POLL_*`, `IDLE_LANE_POLL_MS`, `CLAIM_POLL_*`, `MAINTENANCE_*`, `IDLE_SCAN_*`,
`SESSION_WATCH_*`, `PRUNE_INTERVAL_MS`, both `OPERATIONS_INTERVAL_MILLIS` loops, and the
agent-receipt prune loop. No `idleFallbackPolling` switch is introduced.

## Tests

Use a virtual clock. Extend the Postgres-backed suites (`DeliveryOutboxPgTest`, `AgentRecoveryTest`,
`DeliveryLatencyTest`, `OutboxBoundsTest`, `AgentRetentionTest`, the push queue tests and the
claim-mode tests). Count queries by wrapping `Database` in a counting delegate. Run the cross-node
cases with two nodes sharing one Postgres.

1. **Idle silence, single node:** start on an empty database, then advance 10 days. Expect zero
   store queries after the startup reads, no armed timers except one cleanup slot per store, and
   one idle `LISTEN` connection.
2. **Retry timer:** after a gateway failure on attempt N, delivery happens at `retryAfter` (±1 tick)
   with no other wake.
3. **Crash lease:** enqueue, claim with owner A, kill A, and start B. B delivers at `leaseUntil`.
4. **Deadline park:** a past-deadline outbox row is parked when it becomes due.
5. **Far-future agent work:** work due 10 min out runs on time, with no scans in between.
6. **Gauges:** counts and oldest age match `snapshot()` after enqueue, accept, retry, park, resolve,
   prune and restart.
7. **Daily cleanup:** expired agent receipts, completed pushes and resolved outbox entries are
   removed at the first slot after expiry, with no traffic and no claims.
   - 300 expired rows clear in one run.
   - There are no cleanup queries outside slots.
   - Steady completions spread across a day produce exactly one run per day.
8. **Push expiry:** a pending push for a backend with no worker is dead-lettered at the first slot
   after `createdAt + retryWindowMs`.
9. **Timer bookkeeping:**
   - An empty store arms only the next slot.
   - A completion or `resolveParked` never moves the timer later and issues no query.
   - After a forward clock step, overdue cleanup runs at the next check.
   - After a backward clock step, the timer re-arms without running.
10. **Cross-node wake:** a write committed on node B is delivered by node A within one tick, with no
    polls on either node. Cover delivery, push, agent work and session destroy.
11. **Commit ordering:** a wake fired from inside a room transaction reaches other nodes only after
    commit, so A never drains an empty read and then sleeps. A rolled-back write sends nothing.
12. **Crash after commit:** B commits and dies before NOTIFY. A picks up the work through claim
    takeover or B's restart, with no polling.
13. **Listener drop:** kill A's listener with `pg_terminate_backend`, commit on B, and let A
    reconnect. A drains the missed work on reconnect, and the gauge and counter show the outage.
14. **Sender failure:** a failed `pg_notify` never fails the write and is counted.
15. **Cluster idle silence:** two idle nodes over 10 days make zero queries outside the daily slot,
    apart from the shard-map poll and claim renewals.
16. **Clustered regression:** the existing claim-mode and ring tests pass. Two nodes cleaning up in
    the same slot leave consistent counters.

## Release and Fullhouse follow-through

- Release one version, v0.1.23, by pushing the `v*` tag; this repo releases only on tag push.
  Never republish a version. No ktstore release is needed.
- In Fullhouse:
  - Bump `lockers` in `project/gradle/libs.versions.toml`.
  - Replace the stale comment at `deploy/server/Dockerfile:84` with a description of the timers and
    LISTEN/NOTIFY above. Keep `-Dotel.instrumentation.jdbc.enabled=false`.
- After deploy, confirm on Render and Grafana:
  - Idle egress is flat.
  - The Postgres query rate is near zero between cleanup slots.
  - The listener gauge reads connected.
  - Postgres shows one idle `LISTEN` backend per node.

## Acceptance

- **Idle single node:** 0 Postgres queries per minute outside the daily slot, checked with
  `pg_stat_statements` or test 1.
- **Idle cluster:** the same, except for the shard-map poll and claim renewals.
- **Cleanup:** at most one run per day per store, and none when nothing has expired.
- **Local commits:** delivery latency is unchanged (`DeliveryLatencyTest`).
- **Cross-node wakes:** arrive within one tick.
- **Retries and lease recovery:** each runs within one tick of its due time, down from up to
  5–30 s.
- **Listener:** a dropped listener recovers missed work on reconnect.
- **Polling removed:** every fallback poll constant and the session watch loop are deleted, and no
  polling switch remains.
