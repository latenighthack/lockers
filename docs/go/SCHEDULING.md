# Scheduling: zero periodic work discovery

Package: `go/internal/sched`. Public surface: `lockers.WorkScheduler` (unchanged signatures) is
implemented on top of `sched.Worker`. This replaces every Kotlin safety scan and the daily cleanup
slot (`docs/design/idle-quiescence.md`). There is no recurring query, fallback poll, maintenance
sweep or regular empty claim anywhere.

## Model

- Durable work lives in the store with its cause, indexed by `(partition, due, order)`
  (`work_due`). Retention lives in expiry indexes (`NextExpiry`).
- A `Worker` owns a set of partitions (one per room shard, plus `sched.ExpiryPartition`).
- A `Drainer` processes one partition:
  `Drain(ctx, partition, budget) (more bool, nextDue *time.Time, err error)`.
  - `more=true`: it stopped at the budget. The partition goes to the back of the ready queue.
    That requeue is the yield between batches and keeps partitions fair.
  - `more=false`: `nextDue` is the earliest durable due time of remaining work, or nil when the
    partition is empty. Remaining work covers retry `not_before`, an abandoned claim's lease
    expiry and retention expiry.
  - `Drain` must be idempotent over durable state. The supervisor reruns it.
- Shipped drainers:
  - `WorkDrainer`: `ClaimDue`, then the handler (Complete / Retry(at) / Park / Abandon), then a
    settle tx. Its final batch is one tx that claims nothing and reads `NextDue`.
    With `HandleBatch` set, a lane's run of claims is offered to it first: it settles a prefix
    itself (delivery: one inbox transaction and one `CompleteWorks` for a room's run) and returns
    its length; the next claim goes through `Handle`, then the rest is offered again. Order and
    the stop-at-first-unsettled rule are unchanged.
  - `ExpiryDrainer`: `PruneExpired` in pages until a short page, then `NextExpiry`. It has
    optional `Granularity` rounding. Each page is a few set-based statements, not one per row.
  - `Router` dispatches by partition name.
- Ordering: `ClaimDue` lane order gives per-room order, and the drainer keeps it across
  retries. One claim can lease a prefix of a lane (`PerLane > 1`). The drainer runs a lane's
  claims in order and stops the lane at the first item that does not settle. After a Retry, an
  Abandon or a lost lease, the remaining claims go back unstarted with `ReleaseWork`, which clears
  the lease and does not count the attempt. They then wait behind the retried head, which carries
  the lane's due time. A Park takes the item out of its lane, and the lane moves on (as in
  Kotlin). The parked item runs again only on an explicit replay.
  Fairness comes from two places. Inside a partition, each batch takes heads across lanes
  (`MaxLanes`, `PerLane`). Across partitions, the ready queue is round-robin.
- Asynchronous lanes (`WorkDrainer.InFlight > 0`, used by delivery): `Drain` gives each claimed
  lane its own goroutine and returns without waiting, so a slow lane never holds up claims for
  other lanes. At most `InFlight` lanes per partition run at once. An in-flight lane's head stays
  leased, so later drains skip it. A finishing lane calls `Wake(partition)`. When every slot is
  busy, `Drain` returns without querying, and the next finishing lane wakes the partition.
  Nothing polls.

## Wake protocol

Per partition the worker keeps a **wake generation** `gen`, the flags `queued` and `running`, at
most one **due timer**, and `hintMin`, the earliest `Schedule` received since the current drain
started.

1. `Wake(p)` / `WakeHint(h)` / due-timer fire / `RecoverAll` take the worker lock and run `gen++`.
   If `p` is neither queued nor running, it joins the ready queue. Wakes coalesce: N wakes during
   a drain cause exactly one more drain.
2. **Register before drain.** Under the lock, the executor records `seen := gen` and clears
   `hintMin` before it calls `Drain`. Any wake that commits after that point changes `gen`. That
   covers a wake during the drain's queries and one between the final empty query and the sleep.
3. **Recheck before sleeping.** After `Drain` returns, the executor re-takes the lock. The sleep
   transition and `Wake` serialize on it. If `gen != seen`, the partition is re-queued instead
   of sleeping. So a wake landing between the last empty query and the sleep cannot be lost.
4. **Timer at the sleep transition** is set to exactly `min(nextDue, hintMin)`. If both are absent
   it is **disarmed**, so no timer stays armed for an empty queue. A target `<= now` re-queues.
   A drainer that keeps reporting past-due work without progress gets a `BackoffMin` timer
   instead of a spin.
5. **`Schedule(p, due)`** (a writer committed work due later) records `hintMin` and moves an armed
   timer only **earlier**, replacing it. A newly committed earlier deadline therefore interrupts
   an existing wait. A later deadline never displaces an earlier one. Superseded timer callbacks
   are ignored by identity, so replacing a timer causes no spurious wake.
6. One-shot timers exist only for actual work: due work, an abandoned claim's lease expiry
   (`NextDue` reports `lease_until` for leased lane heads) and retention expiry. Supervised
   failure backoff is the only other kind, and it exists only while something is failing.

## Supervision and recovery

- A `Drain` error or panic puts the partition into exponential backoff (`BackoffMin` to
  `BackoffMax`, a one-shot timer). Wakes during backoff coalesce into the retry. A success
  resets it. `OnError` observes failures.
- `Fail(err)` is for integrations that cannot guarantee a wake will be dispatched. It drops all
  in-memory state (timers, queued wakes). After a backoff, the supervisor restarts and recovers
  every assigned partition from durable state. Drains in flight finish but arm nothing.
- `RecoverAll()` wakes every assigned partition, and each one re-reads durable state. It is the
  only discovery, and it runs only on these events: startup, listener ready or reconnect,
  notification overflow, and worker restart.
- `Assign(p...)` (ownership acquired) recovers those partitions. `Release(p...)` (ownership lost)
  disarms them. The new owner sees an abandoned claim through `NextDue` (lease expiry) and arms
  one timer for it.

## Backends

### SQLite (and memory): one owning process

- Writers call `WakeAfterCommit(tx, p)` (or `Schedule(p, due)` after commit for future work). The
  host tx runs after-commit callbacks after `Commit` and before `InTx` returns. Wakes never fire
  inside a tx, and a rolled-back tx wakes nothing.
- If after-commit dispatch can't be guaranteed, call `Worker.Fail`. The supervisor recovers from
  durable state.
- A crash between commit and wake is recovered on restart. `Start`, then `Assign`/`RecoverAll`
  drains every partition once and arms timers from `NextDue`/`NextExpiry`.

### PostgreSQL: LISTEN/NOTIFY

- Writers enqueue and `pg_notify(channel, sched.Hint(partition))` **in the same transaction**,
  so a notification is delivered only if the write commits. `Hint` is 16 hex chars of
  SHA-256(partition). It is opaque and leaks no identifiers, and a collision only causes an extra
  drain.
- The Listener (built in the SQL adapter) drives a `sched.WakeSink` (`*Worker`):
  - **ready callback**: after `LISTEN` has committed, on first connect and on every reconnect.
    Call `RecoverAll()`. The order is LISTEN first, then read pending work. So any commit after
    the read produces a notification, and any commit before it is seen by the read.
  - **notification**: call `WakeHint(payload)`. Hints for partitions this node doesn't own are
    dropped (`Stats.HintsDropped`).
  - **overflow / recovery callback**: call `RecoverAll()`. Recovery never waits on the next write.
- Ownership acquisition: `Assign(p)`, which recovers `p`. Startup ordering: `Start`, then wait
  for the listener's first ready callback before the initial `RecoverAll`.
- Transport liveness (TCP keepalive, reconnect backoff) and ownership renewals are tracked
  separately and never call `Wake`/`RecoverAll` except through the events above.

## Retention / expiry

`ExpiryPartition` is drained by `ExpiryDrainer`. Its timer is armed from `NextExpiry` only while
expiring rows exist. Writers that create an expiring row call
`Schedule(sched.ExpiryPartition, expiresAt)`, which can only move the timer earlier and does not
query. This replaces Kotlin's daily cleanup slot.

Host wiring (`go/lockers/expiry.go`): the host runs one `sched.Worker` for `ExpiryPartition`
(`ExpiryDrainer`, 1-minute granularity). `Assign` at startup drains once and arms from
`NextExpiry`. The SQL store reports the earliest expiry written by each committed transaction
(used proofs, write outcomes, inbox receipts, snapshot leases, settled work kept for dedup such
as completed push work and discarded parked work) through `SetOnExpiry`, which calls
`Schedule` after commit. Parked work is never age-pruned (as in Kotlin). Proof admission does
not let expired, unpruned proofs fill the global quota: on a quota miss it prunes one bounded
page of expired proofs inside the admission op and re-checks. Covered by
`TestExpiryPrunesAtDueTimeThenSilence` (sqlite, postgres).

Statement-count silence tests share one store counter across every worker, so
they measure only after `Host.waitIdle`. That barrier waits until every domain
worker (expiry, schedulers, delivery and its lanes, push, room agent) has no
partition queued or draining, and repeats until one full pass sees no new
wake or drain. Waiting on the expiry worker alone is not enough. Push alone
recovers 96 shards at startup, and a drain still in flight looks like a
stray statement. Tests outside package `lockers` reach the same barrier through
`lockerstest.WaitIdle(ctx, host)` (or `(*lockerstest.Server).WaitIdle(ctx)`); it is test-only
and not part of the frozen `lockers` API.

## Public API (`lockers.WorkScheduler`)

The signatures and semantics are unchanged. Each subscribed partition is a worker partition
(`AutoAssign`) whose drain runs its subscribers.

- `Schedule` keeps the earliest future deadline. A deadline that has already been reached is
  replaced, so a reschedule made during its run survives.
- `Wake` and `WakeAfterCommit` behave as before.
- Extensions such as Social invite, upload and challenge expiry handle what is due in the
  subscriber, then `Schedule` the next deadline.

`lockerstest.FakeClock` wraps `sched.FakeClock` and keeps `Now`, `AfterFunc`, `Advance` and
`Pending`. It adds `AdvanceTo`, `NextDeadline` and `Fired`.

## Invariants and their tests (`go test -race -count=50 ./internal/sched ./lockers`)

| Invariant | Test |
|---|---|
| A final wake injected before drain, after the final query, before sleep (sync and racing goroutine), or after sleep is never lost | `TestFinalWakeInjectedBeforeSleep` (5 injection points) |
| Concurrent writers across partitions never strand work | `TestConcurrentWakesNeverStrand` |
| Wakes during a drain coalesce into exactly one more drain | `TestWakesCoalesceDuringDrain`, `TestSchedulerWakesCoalesceWhileRunning` |
| An earlier committed deadline interrupts a wait; a later one never displaces it; one timer per partition | `TestEarlierDeadlineInterruptsWait` |
| A deadline committed during a drain survives the sleep transition | `TestScheduleDuringDrainSurvivesSleep`, `TestSchedulerDeadlineAfterFireSurvives` |
| No timer stays armed for an emptied queue | `TestNoTimerForEmptyQueue` |
| A failed or panicking drain retries under supervised backoff | `TestSupervisorRetriesFailedDrain`, `TestPanicIsSupervised` |
| Worker failure recovers from durable state | `TestFailRestartsFromDurableState` |
| A crash between commit and wake is recovered on restart | `TestCrashBetweenCommitAndWakeRecoveredOnRestart` |
| A dropped hint is recovered by the ready/overflow callback, not the next write; hints route only to owned partitions | `TestDroppedHintRecoveredByListenerReady` |
| Release disarms; re-acquisition recovers | `TestReleaseDisarmsAndReassignRecovers` |
| Fairness across partitions (round-robin bounded batches) | `TestFairnessAcrossPartitions` |
| Per-room order and cross-room fairness inside a partition | `TestPerRoomOrderAndFairness` (memstore) |
| **L3:** 24 h of fake time with empty queues: 0 store calls, 0 drains, 0 wakes, 0 timers after startup recovery | `TestIdle24hZeroDiscovery`, `TestSchedulerIdleHostIsSilent` |
| A persisted retry runs at its due time, then silence | `TestSilenceAfterWorkSettles` |
| An abandoned claim is reclaimed by a new owner at lease expiry, with one timer | `TestAbandonedClaimExpiryVisibleToNewOwner` |
| Exhausted work parks, is never rediscovered, and runs on explicit replay | `TestParkAndExplicitReplay` |
| The expiry timer is armed from `NextExpiry` only while expiring data exists | `TestExpiryArmedFromNextExpiryAtStartup`, `TestSilenceAfterWorkSettles` |

Still open (needs the SQL adapters): a real SQL trace (`pg_stat_statements` delta, SQLite
statement counter) showing silence after startup, and the Listener tests for drop, reconnect and
overflow against a live Postgres.
