# Go Lockers: storage and domain layer

Status: design and reference implementation (memstore), Wave 2.
Kotlin reference: `b7c2f389` (`server/src/main/kotlin/com/latenighthack/lockers/server/**`).
Code: `go/internal/store` (contract), `go/internal/store/memstore` (in-memory double),
`go/internal/store/storetest` (conformance suite). SQLite and PostgreSQL adapters are built next
against the suite.

## 1. Principles

1. **One transaction, all of it.** A room mutation commits the locker/lock rows, the room sequence,
   the replay record (operation identity → outcome) and the durable delivery intent together, or
   none of them. Delivery runs later from the durable intent; a delivery failure never turns a
   committed write into a failed write.
2. **Fence inside the commit.** The ownership fence is checked inside the same transaction that
   writes, under a row lock on the partition's owner row (Postgres `SELECT … FOR UPDATE`; SQLite
   holds the single writer lock). A deposed writer cannot commit after handoff.
3. **Authoritative recipients.** Recipients are read from the subscription table at expansion time
   (not snapshotted at commit and not from a cache), so an unsubscribe, a membership removal or a
   session destruction that commits before expansion is honoured.
4. **Zero periodic discovery.** Pending work carries its due time in an index keyed by
   `(partition, due_at, order)`. Workers drain bounded batches, then arm one timer for `NextDue`.
   Nothing scans on a clock.
5. **Blind storage.** Locker values, event payloads, lock states, outcomes and work payloads are
   opaque `[]byte`. The store never parses them; errors never include them; adapters must not log
   bound parameters.
6. **Distinct counters.** `Version` (per locker / per lock scope CAS token), `RoomSeq` (per room
   event order), `Epoch` (partition fencing token) and inbox replay position `(RoomSeq, EventID)`
   are separate named types and separate columns. A locker's version never doubles as a room
   sequence, and vice versa.
7. **Explicit time.** Every time-dependent op takes `now` (UnixMillis) from the host clock. The
   in-memory double and the suite are deterministic. See §7 for clock authority in cluster mode.
8. **SQL stays internal.** The public contract is `store.Store` / `store.Tx` / `store.ReadTx`. SQL
   types never cross it. Extensions get the same `Tx` handle (see §8).

## 2. Transaction contract

```go
type Store interface {
    InTx(ctx context.Context, fn func(Tx) error) error   // serializable read-write
    View(ctx context.Context, fn func(ReadTx) error) error
    Close() error
}
type FaultInjector interface { InjectCommitFault(applied bool) } // required, for the suite
```

- `InTx` runs `fn` in one serializable transaction. If `fn` returns an error, everything rolls
  back. Adapters may retry `fn` on serialization failure (`40001`, `SQLITE_BUSY`), so `fn` must
  be free of external side effects.
- **Operation atomicity (savepoints).** Every `Tx` domain op is all-or-nothing. An op that returns
  an error has made no change, and the `Tx` stays usable. SQL adapters wrap each op in
  `SAVEPOINT op; … RELEASE` / `ROLLBACK TO op`. memstore clones the working state per op.
- **Commit uncertainty.** If the outcome of `COMMIT` is unknown (connection lost during commit),
  `InTx` returns an error wrapping `ErrCommitUncertain`. Callers reconcile by operation identity:
  `ReadTx.GetWriteOutcome(room, op)`, or by repeating `CommitBatch` with the same `Op` and digest.
  That returns `Replayed: true` and the stored outcome if the first commit landed, and applies
  exactly once if it did not.
- A `Tx` used after its callback returns fails with `ErrTxDone`. `InTx` must not be called from
  inside `fn` (memstore would deadlock; SQL would open a second, independent transaction).
- `View` is read-only. Write ops on a view handle fail.

### Error taxonomy

| Error | Meaning | Typed detail | Kotlin/wire mapping |
|---|---|---|---|
| `ErrInvalid` | shape/bounds violation | — | `INVALID` / `INVALID_ARGUMENT` |
| `ErrVersionConflict` | locker or lock CAS failed | `*ConflictError{Kind, Locker/Scope, Current, Index}` | `UPDATE_LOCAL_VERSION`, batch `CONFLICT` |
| `ErrNotOwner` | another node validly owns the partition | `*OwnerError{Owner}` (addr for redirect) | `NOT_OWNER` + `ShardRedirect` |
| `ErrEpochStale` | fence epoch no longer current, or owner expired, or unfenced in cluster | `*OwnerError{Owner}` | `EPOCH_STALE` / `NOT_OWNER` |
| `ErrNotMember` | actor is not a member of a membership-enforcing room | — | `NOT_AUTHORIZED` / `PERMISSION_DENIED` |
| `ErrLockHeld` | establishing a lock on a locked scope | `*LockHeldError{Lock}` | lock `UPDATE_LOCAL_VERSION` (Stale with state) |
| `ErrIdentityReuse` | op / event / work / intent revision / snapshot token reused with different content | — | `REQUEST_ID_REUSED`, `INVALID`, `FAILED_PRECONDITION` |
| `ErrQuota` | capacity exceeded | `*QuotaError{Limit}` | `RESOURCE_EXHAUSTED` / `OUT_OF_RANGE` / `FAILED_PRECONDITION` |
| `ErrUnknownSession` | session neither live nor revoked | — | `UNKNOWN_SESSION` |
| `ErrRevoked` | session permanently destroyed | — | — |
| `ErrLeaseLost` | work claim token is no longer current | — | (internal) |
| `ErrNotFound` | named row absent | — | `NOT_FOUND` |
| `ErrProofReplayed` | session proof identity already consumed | — | `NOT_AUTHORIZED` |
| `ErrCommitUncertain` | commit outcome unknown | — | retry by op identity |
| `ErrTxDone` | handle used after transaction end | — | programming error |

Data errors that Kotlin returns as `DATA_LOSS` (undecodable locker bytes) are the room service's
concern: the store does not decode values.

## 3. Relational schema (SQLite and PostgreSQL)

Common types: identities and payloads are `BLOB` (SQLite) / `BYTEA` (PG). Integers are `INTEGER`
(SQLite, 64-bit) / `BIGINT`. Times are `BIGINT` unix milliseconds (not `TIMESTAMPTZ`) so both
dialects compare the same values the suite controls. Booleans are `INTEGER 0/1` / `BOOLEAN`.
Every table is `WITHOUT ROWID` in SQLite where the primary key is composite.

Migrations are versioned, forward-only files embedded in the binary:
`go/internal/store/sqlstore/migrations/{sqlite,postgres}/NNNN_name.sql`. Versions are contiguous
from 1 and a released file is never edited. Each is applied in its own transaction together with
its row in `lockers_migrations(extension, version, name, applied_at)` under component `lockers`;
PG serializes migrators with `pg_advisory_xact_lock(<const>)`. Extensions add their own streams
under their own component name. Open refuses a database whose recorded version for a component
is newer than the binary knows (`ErrSchemaNewer`: rolling back between releases is unsupported).
Tests upgrade from every older version to head and compare the schema with a fresh install.

### Sessions

```sql
CREATE TABLE sessions (
  session_id        BLOB PRIMARY KEY,
  next_key_material BLOB NOT NULL,
  authorized_key    BLOB NOT NULL
);
CREATE TABLE revoked_sessions (           -- permanent identity reservation
  session_id      BLOB PRIMARY KEY,
  verification_key BLOB                   -- last authorized key, for confirming a destroyed id
);
CREATE TABLE used_proofs (
  identity   BLOB PRIMARY KEY,            -- 32-byte digest
  session_id BLOB NOT NULL,
  expires_at BIGINT NOT NULL
);
CREATE INDEX used_proofs_session ON used_proofs(session_id, expires_at);
CREATE INDEX used_proofs_expiry  ON used_proofs(expires_at);
```

### Rooms: lockers, locks, sequences, outcomes

```sql
CREATE TABLE rooms (                      -- one row per room that has state
  room_id            BLOB PRIMARY KEY,
  seq                BIGINT NOT NULL DEFAULT 0,    -- RoomSeq after the last commit
  enforce_membership BOOLEAN NOT NULL DEFAULT FALSE,
  locker_count       BIGINT NOT NULL DEFAULT 0,    -- admission counters, maintained in-tx
  lock_count         BIGINT NOT NULL DEFAULT 0
);
CREATE TABLE lockers (
  room_id  BLOB   NOT NULL,
  keyspace BIGINT NOT NULL,
  locker_id BLOB  NOT NULL,
  value    BLOB   NOT NULL,              -- empty for tombstones
  version  BIGINT NOT NULL CHECK (version >= 1),
  deleted  BOOLEAN NOT NULL,
  seq      BIGINT NOT NULL,              -- room seq after the writing commit
  PRIMARY KEY (room_id, keyspace, locker_id)
);
CREATE TABLE locks (
  room_id    BLOB   NOT NULL,
  scope_kind SMALLINT NOT NULL,          -- 0 locker, 1 keyspace, 2 room
  keyspace   BIGINT NOT NULL,            -- 0 for room scope
  locker_id  BLOB   NOT NULL,            -- empty for room/keyspace scope
  version    BIGINT NOT NULL,
  locked     BOOLEAN NOT NULL,
  state      BLOB   NOT NULL,
  PRIMARY KEY (room_id, scope_kind, keyspace, locker_id)
);
CREATE TABLE write_outcomes (
  room_id      BLOB NOT NULL,
  op_id        BLOB NOT NULL,
  digest       BLOB NOT NULL,
  outcome      BLOB NOT NULL,
  room_seq     BIGINT NOT NULL,
  committed_at BIGINT NOT NULL,
  expires_at   BIGINT NOT NULL,
  PRIMARY KEY (room_id, op_id)
);
CREATE INDEX write_outcomes_expiry ON write_outcomes(expires_at);
CREATE TABLE capacity (                   -- global admission counters, one row per family
  family TEXT PRIMARY KEY, value BIGINT NOT NULL
);
```

Ordered listing is `ORDER BY keyspace, locker_id` (both dialects compare `BLOB`/`BYTEA` with
memcmp semantics, matching `bytes.Compare`). The suite fixes keyspace order as signed.

### Subscriptions and membership

```sql
CREATE TABLE subscriptions (
  session_id BLOB NOT NULL,
  room_id    BLOB NOT NULL,
  since_seq  BIGINT NOT NULL,            -- room seq at subscribe; deliver only seq > since
  PRIMARY KEY (session_id, room_id)
);
CREATE INDEX subscriptions_room ON subscriptions(room_id, session_id);
CREATE TABLE subscription_intents (      -- authority ledger; kept until session destroy
  session_id BLOB NOT NULL, room_id BLOB NOT NULL,
  revision BIGINT NOT NULL, subscribed BOOLEAN NOT NULL,
  PRIMARY KEY (session_id, room_id)
);
CREATE TABLE room_members (
  room_id BLOB NOT NULL, session_id BLOB NOT NULL,
  PRIMARY KEY (room_id, session_id)
);
CREATE INDEX room_members_session ON room_members(session_id);
```

### Inbox

```sql
CREATE TABLE inbox (
  session_id  BLOB   NOT NULL,
  seq         BIGINT NOT NULL,           -- event's room seq (0 for broadcasts)
  event_id    BLOB   NOT NULL,
  room_id     BLOB   NOT NULL,           -- empty for broadcasts
  payload     BLOB   NOT NULL,
  bytes       BIGINT NOT NULL,           -- ledger charge (InboxRowBytes)
  accepted_at BIGINT NOT NULL,
  PRIMARY KEY (session_id, seq, event_id)          -- replay order
);
CREATE UNIQUE INDEX inbox_identity ON inbox(session_id, event_id);
CREATE INDEX inbox_room ON inbox(session_id, room_id);
CREATE TABLE inbox_receipts (            -- outlives ACK; identity dedup
  session_id BLOB NOT NULL, event_id BLOB NOT NULL,
  digest BLOB NOT NULL, expires_at BIGINT NOT NULL,
  PRIMARY KEY (session_id, event_id)
);
CREATE INDEX inbox_receipts_expiry ON inbox_receipts(expires_at);
CREATE TABLE inbox_ledger (              -- per-session and global ('' key) counters
  session_id BLOB PRIMARY KEY, events BIGINT NOT NULL, bytes BIGINT NOT NULL, receipts BIGINT NOT NULL
);
```

### Work (outbox, agent journal, push, extension work)

```sql
CREATE TABLE work (
  kind         TEXT   NOT NULL,
  work_id      BLOB   NOT NULL,
  ord          BIGINT NOT NULL,          -- global enqueue order (sequence/autoincrement)
  partition    TEXT   NOT NULL,
  lane         BLOB   NOT NULL,          -- (kind, lane) orders items; unordered → 0x00||work_id
  room_id      BLOB,  seq BIGINT NOT NULL DEFAULT 0,
  session_id   BLOB,                     -- purge on session destroy
  payload      BLOB,                     -- NULL once settled
  digest       BLOB   NOT NULL,          -- identity dedup
  cause        TEXT   NOT NULL,
  state        SMALLINT NOT NULL,        -- 1 pending 2 leased 3 done 4 parked
  attempts     INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 0,
  not_before   BIGINT NOT NULL,
  deadline     BIGINT NOT NULL DEFAULT 0,
  lease_owner  TEXT, lease_token TEXT, lease_until BIGINT NOT NULL DEFAULT 0,
  ready_at     BIGINT,                   -- non-NULL only on the active head of its lane
  cursor       BLOB,                     -- delivery progress (last accepted recipient)
  parked_reason TEXT, last_error TEXT,
  retain_for   BIGINT NOT NULL DEFAULT 0,
  created_at   BIGINT NOT NULL, completed_at BIGINT NOT NULL DEFAULT 0,
  PRIMARY KEY (kind, work_id)
);
CREATE UNIQUE INDEX work_ord ON work(ord);
CREATE INDEX work_lane    ON work(kind, lane, ord) WHERE state IN (1, 2);
CREATE INDEX work_due     ON work(partition, ready_at, ord) WHERE ready_at IS NOT NULL;
CREATE INDEX work_parked  ON work(kind, work_id) WHERE state = 4;
CREATE INDEX work_expiry  ON work((completed_at + retain_for)) WHERE state = 3;
CREATE INDEX work_session ON work(session_id) WHERE session_id IS NOT NULL;
CREATE TABLE work_lanes (                 -- retained-count per lane, for quota without COUNT(*)
  kind TEXT NOT NULL, lane BLOB NOT NULL, retained BIGINT NOT NULL,
  PRIMARY KEY (kind, lane)
);
```

**Lane head invariant (SQL adapters).** For each `(kind, lane)`, exactly the active row with the
smallest `ord` has `ready_at = max(not_before, lease_until if leased)`; every other row has
`ready_at = NULL`. Every op that changes a lane (enqueue, claim, retry, complete, park, replay,
discard, destroy) recomputes its lane head in the same transaction:

```sql
UPDATE work SET ready_at = NULL WHERE kind=? AND lane=? AND ready_at IS NOT NULL;
UPDATE work SET ready_at = CASE WHEN state=2 AND lease_until > not_before THEN lease_until ELSE not_before END
 WHERE (kind, work_id) = (SELECT kind, work_id FROM work WHERE kind=? AND lane=? AND state IN (1,2) ORDER BY ord LIMIT 1);
```

`ClaimDue` is then `SELECT … FROM work WHERE partition=? AND ready_at <= ? [AND kind IN …]
ORDER BY ready_at, ord LIMIT ?`. Each head's lane is then walked with `work_lane` in `ord` order,
the same way memstore does it. `NextDue` is `SELECT min(ready_at) FROM work WHERE partition=?`.
Both are single index reads. PG claimers add `FOR UPDATE SKIP LOCKED` on the head rows so
concurrent workers take disjoint lanes.

### Ownership, directory, push, snapshots

```sql
CREATE TABLE partition_owners (
  partition TEXT PRIMARY KEY, node_id TEXT NOT NULL, node_addr TEXT NOT NULL,
  epoch BIGINT NOT NULL, expires_at BIGINT NOT NULL      -- 0 after release; epoch kept
);
CREATE INDEX partition_owners_node ON partition_owners(node_id);
CREATE TABLE session_gateways (
  session_id BLOB PRIMARY KEY, node_id TEXT NOT NULL, node_addr TEXT NOT NULL,
  attachment TEXT NOT NULL, expires_at BIGINT NOT NULL
);
CREATE INDEX session_gateways_node ON session_gateways(node_id);
CREATE TABLE push_registrations (
  session_id BLOB NOT NULL, backend INTEGER NOT NULL, registration BLOB NOT NULL,
  PRIMARY KEY (session_id, backend)
);
CREATE TABLE push_credentials (           -- revision history; survives unregister
  session_id BLOB NOT NULL, backend INTEGER NOT NULL, revision BIGINT NOT NULL,
  digest BLOB NOT NULL, registered BOOLEAN NOT NULL, invalidated BOOLEAN NOT NULL,
  PRIMARY KEY (session_id, backend)
);
CREATE TABLE snapshot_leases (
  token BLOB PRIMARY KEY, binding BLOB NOT NULL, room_id BLOB NOT NULL, session_id BLOB NOT NULL,
  expiry BIGINT NOT NULL, bytes BIGINT NOT NULL
);
CREATE INDEX snapshot_leases_expiry ON snapshot_leases(expiry);
CREATE INDEX snapshot_leases_room ON snapshot_leases(room_id);
CREATE INDEX snapshot_leases_session ON snapshot_leases(session_id);
CREATE TABLE snapshot_pages (
  token BLOB NOT NULL, page_index INTEGER NOT NULL, page BLOB NOT NULL,
  PRIMARY KEY (token, page_index)
);
```

## 4. Domain operations

Below, "fenced" means the op calls the fence check of §4.1 first, inside the transaction.

### 4.1 Fence check (inside `CommitBatch`, `ReplaceWriteOutcome`)

`Fence{Partition, Node, Epoch}`. `SELECT node_id, epoch, expires_at FROM partition_owners WHERE
partition=? FOR UPDATE` (PG); SQLite already holds the write lock.

- `Epoch == 0`: accepted only with `Config.AllowUnfenced` (single node). Otherwise `ErrEpochStale`.
- no row → `ErrNotOwner` (no owner to redirect to).
- row node ≠ fence node: unexpired → `ErrNotOwner{Owner}`; expired → `ErrEpochStale{Owner}`.
- same node but epoch ≠ fence epoch, or `expires_at <= now` → `ErrEpochStale{Owner}`.

Holding the owner row lock until commit means a concurrent `ClaimPartition` (which updates the same
row) either commits first, and this check fails, or waits until this commit is done. One check is
enough: Kotlin's check-before-and-after (`RoomMutationFence.kt:29-38`) existed because the advisory
key was not a row lock.

`ClaimPartition(p, node, addr, now, ttl)`: insert with epoch 1. If the caller is the unexpired
owner, renew and keep the epoch. If the row is expired or released (`expires_at <= now`), take it
over with epoch+1. Otherwise return the current owner unchanged, and the caller compares
`Owner.Node`. `RenewPartitions(node)` extends and returns the still-owned set (missing = lost →
demote). `ReleasePartition` sets `expires_at = 0` only for the owner and keeps the epoch, so no
old fencing token can become current again. Mirrors `JdbcRoomClaimStore` (`RoomClaimStore.kt`).

### 4.2 `CommitBatch` (fenced)

Input: room, partition, fence, actor, optional `Op` (16..64 B) with 32 B `RequestDigest` and
encoded `Outcome`, ≤1024 locker writes, ≤64 lock puts, ≤64 lock guards, ≤1024 events, ≤64 extra
work specs, `Now`.

Order of checks (first failure wins; nothing is applied):
1. shape → `ErrInvalid` (duplicate locker or lock scope or event id in the batch, bad ids,
   negative versions).
2. fence → `ErrNotOwner` / `ErrEpochStale`.
3. membership (`actor`) → `ErrNotMember`.
4. replay: an existing `(room, op)` outcome with equal digest returns `{Replayed: true, Outcome}`
   and applies nothing. A different digest → `ErrIdentityReuse`. Rejected batches record nothing,
   so a client may retry a corrected request under the same op id (Kotlin `BatchRejected` path).
5. lock guards: stored version (0 if absent) must equal the guard → `ConflictError{Lock}`.
6. lock puts: `Establish` on a locked scope → `LockHeldError`; version ≠ expected (or at max) →
   `ConflictError{Lock}`.
7. locker writes: stored version (0 if absent) ≠ expected, or at `MaxInt64` →
   `ConflictError{Locker, Current}`.
8. quotas: new locker identities (global, per room), new lock scopes, retained work per lane and
   global (Kotlin `retainedPerRoom` 4096 / `retainedGlobal` 1M) → `ErrQuota`.
9. apply: assign `seq+1…seq+n` to events. Write lockers at `expected+1` (a delete writes a
   tombstone: empty value, `deleted`). Write locks at `expected+1`. Enqueue one `delivery` work item
   per event (`work_id = event_id`, lane = room, `seq`, payload, `deadline = now + 30d`); event ids
   are global identities, and an existing one → `ErrIdentityReuse`. Enqueue extra work (lane
   defaults to the room). Store the outcome with `expires_at = now + 31d`. Update `rooms.seq`.

Invariants: a locker row is never removed (permanent version namespace). Lock rows are never removed
(retire = `Locked=false` at version+1). A room's seq increases by exactly the number of events.
Versions and seq are independent.

The room service keeps the Kotlin decision logic: signature checks, `alreadyDeleted` idempotence
(no write and no event, but still an outcome), and `UPDATE_LOCAL_VERSION` payloads. It reads lockers
and locks through `GetLockers` / `GetLocks` in the same `Tx`, then calls `CommitBatch` with guards
for every lock it verified against.

`ReplaceWriteOutcome(room, op, fence, outcome)` (fenced) rewrites the stored outcome. It's used when
agent work settles (Kotlin `RoomServiceImpl.kt:880`, `:971`).

### 4.3 Reads

`GetLockers(actor, room, keys≤1024)`, `ListLockers(actor, room, keyspace?, after, limit 1..1024)`
(tombstones included, `(keyspace, id)` order, exclusive cursor). Both check membership.
`GetLocks(room)` returns every scope row, or `ErrQuota` if the history exceeds `MaxLocksPerRoom`.
`RoomSeq(room)`. `GetWriteOutcome(room, op)`.

### 4.4 Subscriptions and membership

`ApplyIntent({session, room, revision, subscribed}, now)`, mirroring `SubscriptionIntents.apply`:
- the session must be live (`ErrRevoked` / `ErrUnknownSession`); revision < 0 → `ErrInvalid`.
- revision < stored floor → `{floor, Stale}` with no change.
- revision == floor > 0 with a different desired state → `ErrIdentityReuse`.
- revision > floor → store the intent (new identity counts against intent quotas).
- then apply: subscribe checks membership (`ErrNotMember`), subscription quotas (global, per
  session, per room) and records `since_seq = rooms.seq`. Re-subscribing an active subscription
  keeps the original `since_seq`. Unsubscribe deletes the row.
- revision 0 is the legacy path: no intent row, always applied while the floor is 0.

`ObserveIntent` is stale unless `revision == floor` and, for revision > 0, the intent is subscribed
and the subscription row exists. `ListSubscribers` / `ListSubscriptions` return `ErrQuota` above the
per-room / per-session limit.

Membership is optional per room (`SetRoomPolicy{EnforceMembership}`). Open rooms behave like Kotlin:
authority is cryptographic. In enforcing rooms, the actor (a session) must be a member for
`CommitBatch`, `GetLockers`, `ListLockers` and subscribe. `AcceptInboxBatch` skips non-members,
`ReplayInbox` filters them, and `ResolveGroups` excludes them. `RemoveMember` deletes the
subscription and purges the session's pending inbox rows for that room in the same transaction.
`SystemActor` (agents, workers, operators) bypasses membership.

### 4.5 Delivery: `ClaimDue` → `ResolveGroups` → `AcceptInboxBatch` → `AdvanceWork` / `CompleteWork`

The recommended single-DB flow runs one transaction per recipient page:

```
claims := ClaimDue({partition, kinds:[delivery], owner, now, leaseFor≤30s, maxLanes, perLane, maxBytes})
for each claim:
  InTx:
    res := ResolveGroups({claim, now, maxRecipients≤1024, maxExpansionBytes≤64MiB})
    AcceptInboxBatch(items for res.Groups…)        // same tx: acceptance and progress are atomic
    if res.Done { CompleteWork } else { AdvanceWork(claim, res.Cursor) }
  after commit: notify gateways in res.Groups (live push, best-effort; inbox is durable)
on failure: RetryWork(claim, now+backoff)          // persists concrete due time
```

`ResolveGroups` requires a live lease (`ErrLeaseLost`). It reads subscribers of the item's room with
`since_seq < item.seq`, live sessions only, members only (if enforced), and session id >
`item.cursor`, in session-id order. It returns at most `MaxRecipients`, and at most
`MaxExpansionBytes` of `RecipientExpansionBytes(len(payload), len(session))` (Kotlin
`InboxAdmission`). A single recipient over budget → `ErrQuota` (the worker parks). Recipients are
grouped by unexpired `session_gateways.node_id`. Offline sessions form the group `Node == ""`.
Work is bounded before expansion: the page bound is applied while reading.

A cross-node gateway (`PostEvents`) path is also supported: accept remotely, then `AdvanceWork`
after the RPC succeeds. A retry after an ambiguous RPC re-sends the same `(session, event_id)`,
which the inbox dedups.

**Room runs (batched delivery).** When a claim batch holds several events of one room (lane),
the worker delivers the longest prefix whose events each resolve in one recipient page and that
fit one inbox batch (`MaxBatchItems` rows, the expansion budget) in two transactions for the
whole run instead of two per event:

```
InTx: for each claim of the prefix: ResolveGroups (Done in one page)
      AcceptInboxBatch(items of every event of the run)    // recipients' ledger rows locked once
after commit: notify live streams in room order
InTx: CompleteWorks(prefix claims)                          // lane locked and head recomputed once
```

The recipients' `inbox_ledger` rows are the lock that serializes concurrent rooms delivering to
the same sessions, so taking them once per run instead of once per event is what removes the
convoy. Everything else (a cluster node with peer gateways, an event that needs recipient
paging, a rejected batch, any failure) goes through the per-event flow above unchanged. A crash
or failure between the two transactions re-delivers the run, which the inbox deduplicates.

### 4.6 Work queue

`EnqueueWork(spec)`: `(kind, id)` is the identity. Re-enqueue with identical payload (SHA-256) is a
no-op, even after completion while retained; a different payload → `ErrIdentityReuse`. Quota by
retained (non-done) items per lane and global.

`ClaimDue(req)`: bounds `LeaseFor 1..30000`, `MaxLanes 1..64`, `PerLane 1..64`, `MaxBytes` (0 =
16 MiB). It takes lane heads with `ready_at <= now` in `(ready_at, ord)` order (fair across lanes),
then walks each lane in `ord` order. It claims while items are eligible (`not_before <= now` and
not under an unexpired lease), stops the lane at the first ineligible item (per-lane order), and
counts up to `PerLane` claimed items. Inline parking: `now >= deadline` → "deadline exceeded";
`attempts >= max_attempts` → "attempts exhausted"; payload over the whole budget → "exceeds claim
byte budget". Parked items leave the lane so later items proceed (Kotlin `DeliveryOutboxStore.claim`).
A claim sets `state=leased`, a fresh `lease_token`, `lease_until = now+lease` and `attempts+1`. An
expired lease is reclaimable, and the old token then gets `ErrLeaseLost`.

`CompleteWorks(claims ≤1024)` settles a run all or nothing (every claim must hold its lease,
else `ErrLeaseLost` and nothing changes): each lane is locked once, the rows are deleted or kept
per chunk, and each lane's counter and head are updated once.

`RenewWork`, `CompleteWork` (delete, or keep as `done` for `retain_for` for dedup), `RetryWork(at,
reason)` (pending, `not_before = at`), `ParkWork(reason)`, `AdvanceWork(cursor)` and
`ReleaseWork` all require the current token. `ReleaseWork` returns a claimed item that was never
started to pending. It clears the lease, decrements `attempts` (the claim's attempt does not
count), and leaves `not_before`, `cursor` and `ord` unchanged. A worker uses it to hand back a
lane's followers after the head retried, so the followers stay behind the head (recompute the
lane head as for every lane change). `ReplayParked(kind, id, now, deadline)` is the explicit replay: it resets attempts,
sets due now, and the item rejoins its lane at its original order. `DiscardParked` settles without
running (Kotlin `resolveParked`). `ListParked(kind, after, ≤256)`.

`NextDue(partition, kinds)` returns the minimum due time over claimable lane heads (it may be
`<= now`). The scheduler arms exactly one timer per partition for it. It does not count expired
or due-in-the-past rows separately, so a woken worker always drains first and then re-reads.

### 4.7 Inbox

`AcceptInboxBatch(items≤1024, now)` is all-or-nothing:
- expansion over 64 MiB → `ErrQuota`. Any unknown session → `ErrUnknownSession`. Revoked sessions
  → `Skipped`. Non-members of enforcing rooms → `Skipped`.
- identity `(session, event_id)`, digest = `InboxDigest(room, seq, payload)`. A duplicate within
  the batch with the same digest → `Duplicates`, with a different digest → `ErrIdentityReuse`. An
  unexpired receipt (or a pending row) with the same digest → `Duplicates`, with a different
  digest → `ErrIdentityReuse`.
- quotas: events, bytes and receipts, global and per session → `ErrQuota`. A single row larger
  than the per-session byte cap → `ErrQuota`.
- inserts the row and the receipt (`expires_at = now + 31d`) together.

`Ack(session, ≤256 ids)` deletes the rows and keeps the receipts, ignoring unknown ids. A retried
delivery after ACK is a duplicate and is never resurrected.
`ReplayInbox(session, after, through, limit 1..64, maxBytes ≤8 MiB)` returns `(seq, event_id)`
order with exclusive `after` and inclusive `through`. Callers pin `through = InboxHighWater()` at
stream open, so newer events arrive live. `Next` is nil when the range is exhausted. A single entry
over `maxBytes` → `ErrQuota`.

### 4.8 Sessions, proofs, push, snapshots, retention

- `AdmitSession`: `Exists` if live or revoked. `NamespaceExhausted` if live + revoked ≥ reserved
  cap. `Exhausted` if live ≥ cap. Otherwise `Created`. `RotateSession(expected, next)` is CAS on
  both key fields.
- `DestroySession(id)`: reserves the id forever (remembering the last authorized key), then deletes
  the session row, subscriptions, intents, memberships, inbox rows, push registrations and
  credentials, session-tagged work, snapshot leases and the gateway row. Receipts and proofs stay
  until expiry.
- `ConsumeProof`: `ErrProofReplayed` while an unexpired row exists. Quotas on unexpired proofs.
- `ApplyPushCredential(session, backend 1..3, reg|nil, revision)` mirrors
  `PushSessionStoreImpl.applyCredential`. `InvalidatePushCredential` compares and deletes, then
  marks the revision invalidated.
- `PutSnapshot` / `GetSnapshotPage` are immutable leased pages. Leases are capped globally, per
  room and in bytes. Expired leases are purged on put and pruned daily.
- `PruneExpired(now, ≤4096)` deletes expired receipts, settled work past `retain_for`, outcomes,
  proofs and snapshots, set-based: one bounded `DELETE … WHERE key IN (SELECT key … WHERE
  expiry <= now ORDER BY expiry LIMIT n)` per table (row-value `IN` on both dialects; SQLite's
  composite-key tables have no rowid), sharing one budget in table order, with the receipts'
  per-session ledger charges released in multi-row statements. A full page makes the expiry
  drainer run again. `NextExpiry()` is the minimum expiry. The daily cleanup slot
  (`idle-quiescence.md` §C) arms one timer for it.

## 5. Kotlin → Go mapping

| Kotlin (file) | Go table | Go op(s) |
|---|---|---|
| `LockerStore` / `LockerStoreDefinitionV2` (`room/v1/LockerStore.kt`) | `lockers`, `rooms.locker_count` | `GetLockers`, `ListLockers`, `CommitBatch.Writes` |
| `LockStore` / `LockVerifier` persistence (`LockStore.kt`, `LockVerifier.kt:94-262`) | `locks` | `GetLocks`, `CommitBatch.Locks/Guards` |
| `SubscriptionStore` (`SubscriptionStore.kt`) | `subscriptions` | `ApplyIntent`, `ListSubscribers`, `ListSubscriptions` |
| `SubscriptionIntents` (`SubscriptionIntents.kt`) | `subscription_intents` | `ApplyIntent`, `ObserveIntent` |
| `SnapshotStore` (`SnapshotStore.kt`) | `snapshot_leases`, `snapshot_pages` | `PutSnapshot`, `GetSnapshotPage` |
| `DeliveryOutboxStore` intents + `OutboxEntries/Heads V3` (`DeliveryOutboxStore.kt`, `OutboxMetadataDefinitionsV3.kt`) | `work` (kind `delivery`, lane = room), `ready_at` replaces heads | `CommitBatch.Events`, `ClaimDue`, `RenewWork`, `RetryWork`, `CompleteWork`, `ParkWork`, `ListParked`, `DiscardParked`, `NextDue` |
| `RoomSequences` (`DeliveryOutboxStoreDefinitionsV1.kt`) | `rooms.seq` | `CommitBatch`, `RoomSeq` |
| `WriteReceipts` (`ServerWriteReceipt`) | `write_outcomes` | `CommitBatch` replay, `GetWriteOutcome`, `ReplaceWriteOutcome` |
| `AgentWorkStore` (`AgentWorkStore.kt`) | `work` (kind `agent`, lane = room) + `write_outcomes` | `CommitBatch.Work`, `ClaimDue`, `RetryWork`, `CompleteWork`, `ReplaceWriteOutcome` (agent states live in the payload) |
| `CapacityCounters` (`CapacityCounters.kt`) | counter columns + `capacity`, `work_lanes`, `inbox_ledger` | internal to each op |
| `RoomMutationFence`, `ClaimMutationFence`, `LeaseMutationFence` (`RoomMutationFence.kt`) | `partition_owners` row lock | `CommitBatch.Fence`, `ReplaceWriteOutcome` |
| `RoomClaimStore` (`claim/RoomClaimStore.kt`) | `partition_owners` | `ClaimPartition`, `RenewPartitions`, `ReleasePartition`, `LookupPartition` |
| `SessionGatewayStore` (`claim/SessionGatewayStore.kt`) | `session_gateways` | `PutGateway`, `RenewGateways`, `DeleteGateway`, `LookupGateway`, `ResolveGroups` grouping |
| `SessionStore` (`session/v1/SessionStore.kt`) | `sessions` | `AdmitSession`, `GetSession`, `RotateSession`, `DestroySession` |
| `RevokedSessionDefinitionV2`, `RevokedSessionAuthorityDefinitionV2` | `revoked_sessions` | `IsRevoked`, `RevokedKey`, `DestroySession` |
| `UsedSessionProofOwners` (`SessionProofVerifier.kt`) | `used_proofs` | `ConsumeProof` |
| `SessionInboxStore` + metadata V2 (`SessionInboxStore.kt`) | `inbox` | `AcceptInboxBatch`, `ReplayInbox`, `InboxHighWater`, `Ack` |
| `InboxDeliveryReceipt` (`InboxDeliveryReceiptDefinitionV2.kt`) | `inbox_receipts` | `AcceptInboxBatch`, `GetInboxReceipt`, `PruneExpired` |
| `InboxByteLedger` (`InboxByteLedgerDefinitionV2.kt`) | `inbox_ledger` | internal to accept/ack/destroy |
| `PushDeliveryStore` (`session/v1/PushDeliveryStore.kt`) | `work` (kind `push_delivery`) | same as delivery |
| `PushQueueStore`, `PushWorkDefinitionV3`, `PushRetentionDefinitionV3`, `PushDeadLetterStore` | `work` (kind `push`, `session_id` set, `retain_for` 31d) | `EnqueueWork`, `ClaimDue`, `RetryWork`, `ParkWork` (= dead letter), `ReplayParked`, `DiscardParked`, `PruneExpired` |
| `PushSessionStore`, `PushCredentialDefinitionV2` | `push_registrations`, `push_credentials` | `ApplyPushCredential`, `InvalidatePushCredential`, `GetPushRegistrations` |
| `DailyCleanup` / `nextExpiryAt` (`tools/DailyCleanup.kt`) | expiry indexes | `NextExpiry`, `PruneExpired` |
| `DueTimer` / `nextDueAt` (`tools/DueTimer.kt`) | `work_due` index | `NextDue` |
| (new) room membership | `room_members`, `rooms.enforce_membership` | `SetRoomPolicy`, `AddMember`, `RemoveMember`, `IsMember`, `Authorize` |

## 6. Intentionally dropped Kotlin behaviour

| Dropped | Why |
|---|---|
| ktstore KV encodings, frozen `*DefinitionV1/V2/V3` index layouts, protobuf row codecs | Go starts on a fresh relational schema (PLAN: no data import, no shared tables). Rows are columns, not encoded blobs. |
| Legacy migration and adoption passes (`DeliveryOutboxStore.initialize`, `initializeAgentReceipts`, `InboxByteLedger` backfill cursor, `CapacityCounters.reset` recounts, legacy `saveEvents` / `legacyClientEvent`) | There is no legacy data. Counters are maintained transactionally from the first row. |
| Separate `heads` table | Replaced by the `ready_at` lane-head column with a partial index. Same one-read claim and `NextDue`, one table fewer. |
| Recipient snapshot in the intent (`ServerDeliveryIntent.pending_sessions`) | Recipients resolve from `subscriptions` at expansion with `since_seq < seq`, so unsubscribe, revoke and removal are honoured. A cursor replaces the pending list. This also removes write amplification of up to 1024 session ids per event. |
| Every polling loop (`IDLE_POLL_*`, `CLAIM_POLL_*`, `MAINTENANCE_*`, `IDLE_SCAN_*`, `SESSION_WATCH_*`, prune-on-claim) | Already gone in Kotlin `b7c2f38`. Go never introduces them: `NextDue` + `NextExpiry` + wakes only. |
| Ring sharding, advisory-lock leases, `shard_map`, `LeaseMutationFence` | Fencing is a row-locked `partition_owners` epoch (claim design). The ring's partition function lives in `internal/ring`; the store only sees partition keys. |
| `getAllSessions()` (unbounded scan for broadcast-all) | Unbounded. A broadcast-to-all becomes paged extension work. |
| Unbounded `getAllLockers` / legacy whole-room snapshot | Replaced by `ListLockers` pages ≤1024 + snapshot leases. |
| Per-op `traceparent` / `enqueued_at` columns for metrics | Gauges come from in-memory counters (idle-quiescence §B). Tracing context stays in-process. |
| `revision == 0` "custom store does not support intent revisions" (`UNIMPLEMENTED`) | All Go stores support revisions. |
| Write receipts without digest (`postLockerChange` without `writeRequestId`) | The service generates a random op id (as Kotlin does at `RoomServiceImpl.kt:1093`), so every batch commit has an identity. `DeleteLocker` without an op id commits with `Op == nil`. |

## 7. Clock authority, wakes and cluster notes

- The store compares only the `now` values it is given. In single-node mode the host clock is the
  authority. In cluster mode the claim protocol requires a single clock: the cluster layer must take
  `now` for `ClaimPartition` / `RenewPartitions` / fence checks from the database
  (`SELECT (extract(epoch from clock_timestamp())*1000)::bigint` on PG), or the PG adapter may
  substitute `clock_timestamp()` for `now` in those three statements. Either way, the suite keeps
  passing because it only checks relative order.
- Wakes are not the store's job. The host fires `Wake(partition)` after a successful `InTx` (never
  inside it), using `NextDue` to arm one timer. PG `LISTEN/NOTIFY` lives in `internal/sched`. A
  rolled-back or uncertain commit sends no wake; uncertain commits are recovered by the startup
  drain and lease expiry.

## 8. Extensions

Implemented surface (`go/lockers/domain_ops.go`): `HostDeps.Domain` (also `HostDeps.Lockers`)
with `CommitBatch` (client authority, PostLockerChanges semantics), `CommitServerWrites`
(server-owned rooms: no client signature, refused under an effective client lock),
`GetLockers`, `ListLockers` and `RoomSeq`. Writes take the extension's `Tx` from
`HostDeps.DB.InTx`, run under a savepoint (a rejected write leaves the transaction usable),
check placement and the owner fence inside the commit (`ErrNotOwner` otherwise), and wake
delivery after the caller commits.

The public `lockers.HostDeps.DB` exposes `InTx` with this `store.Tx`, so Social composes domain ops
(`CommitBatch`, `ResolveGroups`, `AcceptInboxBatch`, `Ack`, `ClaimDue`) with its own writes in one
transaction. SQL adapters additionally implement an optional `SQLTx` interface (`ExecContext`,
`QueryContext` on the underlying `*sql.Tx`/`pgx.Tx`) for extension tables registered through
extension migration streams. memstore does not offer SQL; extensions that need a test double use
their own in-memory tables keyed off the same transaction callback.

## 9. Conformance suite

`storetest.Run(t, func(t, cfg store.Config) store.Store)`. Each subtest opens a fresh empty store
with its own limits (quota tests shrink them). Groups: sessions, write (CAS, tombstones, atomic
batch failure, savepoint atomicity, concurrent CAS with 16 goroutines, replay, crash-after-commit
in both directions, quotas, validation), fence (claim/renew/release epochs, deposed writer, stale
epoch, concurrent claims), locks, subscriptions (revisions, observe, since, quotas), membership,
work (lane order, in-flight follower blocking, fairness, retry due times, lease loss,
deadline/attempt/byte parking, explicit replay, dedup, concurrent claimers), delivery
(authoritative recipients across unsubscribe/destroy/late subscribe, bounded paging with durable
cursor, lease-loss resume), inbox (dedup, identity reuse, receipts across ACK, revoked skip, replay
order, paging bounds, quotas) and misc (read-only view, gateways, push revisions, snapshots,
retention, defensive copies). The suite is dialect-agnostic. It only needs `store.FaultInjector`,
which SQL adapters implement by wrapping `Commit()`: `applied=true` commits and then returns
`ErrCommitUncertain`, and `applied=false` rolls back and returns it.
