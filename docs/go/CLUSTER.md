# Cluster mode

Packages: `go/internal/cluster` (ownership, control, directory, peer transport) and the wiring in
`go/lockers/cluster.go`. Cluster mode needs PostgreSQL storage and a privileged listener. Several
`lockersd` processes share one database. Each process owns a subset of room partitions and of
session-ring shards, and the processes reach one another only over authenticated peer RPC.

PostgreSQL is the only authority. Redis/Valkey is an optional cache: if you remove it, the
cluster still works.

## Running

```
lockersd --storage postgres --dsn postgres://… \
  --listen 0.0.0.0:8080 --privileged-listen 10.0.0.1:9090 \
  --node-id a --peers a=10.0.0.1:9090,b=10.0.0.2:9090,c=10.0.0.3:9090 \
  --public-addr a.lockers.example.com:443 --peer-token "$LOCKERS_PEER_TOKEN" \
  [--redis redis://cache:6379/0] \
  [--lease-ttl 10s] [--renew-interval 3s] [--takeover-deadline 16s] \
  [--directory-ttl 10s] [--work-lease 30s] [--agent-work-lease 30s] \
  [--redis-max-staleness 5s] [--room-shards 64] [--session-shards 64]
```

Setting `--node-id` and `--peers` turns cluster mode on. Environment fallbacks are
`LOCKERS_NODE_ID`, `LOCKERS_PEERS`, `LOCKERS_PUBLIC_ADDR`, `LOCKERS_PEER_TOKEN` and
`LOCKERS_REDIS_URL`.

- `--peers` is the static roster. Each entry names a node's privileged listener. Peer RPC
  (forwarding and gateway delivery) goes only to roster addresses.
- `--public-addr` is the only address that clients are ever redirected to. It is validated with
  the Kotlin `PublicSessionAddresses` rules.
- Boot fails on a bad roster, a missing token or inconsistent deadlines, including
  `renew-interval × 2 ≥ lease-ttl` and a Redis staleness outside (0, `directory-ttl`].
  Boot logs a warning when the clock-skew budget (one renew interval, see below) is under 1s.
- Push configuration (providers, `SendConcurrencyPerBackend`, `WorkerDisabled`) must be
  identical on every node: it defines the push partitions, and each has one owner.

| Deadline | Default | Meaning |
|---|---|---|
| `lease-ttl` | 10s | Ownership and member lease TTL. A peer that cannot renew for this long is dead. |
| `renew-interval` | min(3s, TTL/4) | Liveness cadence. One transaction per tick. |
| `takeover-deadline` | TTL + 2·renew | Documented bound on a dead peer's unowned window. Must be ≥ TTL + renew. |
| control grace | TTL − renew | How long fenced local writes continue after the control channel is lost. |
| `directory-ttl` | TTL | Expiry of a session gateway claim. |
| `work-lease` | 30s (max) | Delivery work lease. A takeover voids a dead owner's leases, so this only bounds a claim that no takeover voids. Peer calls are capped at lease/3. |
| `agent-work-lease` | 30s (max) | Agent journal work lease, in [300ms, 30s]. Renewed every lease/3 while an agent runs; voided by a takeover like `work-lease`. |
| `redis-max-staleness` | min(5s, directory-ttl) | How long a Redis directory entry may outlive its last confirmation. |
| quiesce | 5s | Bound on waiting for in-flight work during a graceful handoff. |

**Clock skew.** Lease expiries are written with the renewing host's clock and judged by every
other host's clock. A node stops using its authority `lease-ttl − renew-interval` after its last
renewal began, and peers take over once their clock passes that renewal + `lease-ttl`. The margin
is one renew interval, so host clocks must agree well within `renew-interval` (keep NTP running).
`/readyz` names this requirement when the member lease is not confirmed.

## Rings and partitions

There are two independent rings, `room` and `session`. Each ring has a versioned shard map
(`MapSpec`: version, default shard count, per-keyspace counts, vnodes, drained nodes, and
`ks/shard → node` overrides). The maps live in `lockers_cluster_maps(ring, version, spec)`.
That table is a versioned migration of its own component, `lockers_cluster`, in
`go/internal/cluster/migrations/`. It is applied with `sqlstore.Migrate` and recorded in
`lockers_migrations`. It is kept apart from the domain schema because it exists only on
PostgreSQL clusters, and keeping it separate means its version numbers never collide with
domain migrations.

- Publishing a map is a compare-and-swap on `version+1` under an advisory transaction lock, plus
  `pg_notify('lockers_cluster')` in the same transaction.
- The effective assignment is a `RingAssignment` over (live roster − drained). Overrides apply
  only when they point at live nodes.
- Room authority partitions are `room/<ks>/<shard>`. Authority is resolved under keyspace 0, as
  in Kotlin, because agents and writes resolve keyspace 0. A room's commits, delivery work and
  agent work all share its partition.
- **Owned non-room partitions** use the same ownership rows, fences and handoff: every push
  shard (`push/<backend>/<shard>`), the retention-expiry partition (`lockers.expiry`) and the 16
  extension shards (`ext/<k>`). Each is owned by the owner of the room-ring keyspace-0 shard its
  name hashes to, so it moves with that shard (overrides, drains and peer loss included). Every
  node registers the same set; `/readyz` and *settled* cover them too.
- Room shard counts are fixed after the first publish. Changing the count would split a room's
  work lane across partitions, so a publish that changes it is rejected. You move shards with
  overrides or `Drained`.

## Ownership and fencing

Ownership rows are `partition_owners` (partition, node, addr, epoch, expires_at). The owner
identity is `<node>#<incarnation>`. A restarted process therefore never inherits its
predecessor's fence. Writes and the gateway identity both use this owner identity.

- `ClaimPartition` takes a free or expired row and returns the new epoch. Taking an expired row
  bumps the epoch.
- Every room `CommitBatch` carries `Fence{Partition, Node, Epoch}`. The store checks the fence
  inside the commit transaction by reading `partition_owners` `FOR SHARE`. A stale epoch or a
  foreign owner gets `EPOCH_STALE` / `NOT_OWNER`, and nothing is written.
- Cluster stores open with `AllowUnfenced=false`. That makes an unfenced room commit an error
  rather than a silent success.
- **Work claims are fenced too.** `ClaimRequest.Fence` makes `ClaimDue` check the partition
  row `FOR SHARE` in the claim transaction. Delivery, agent and push workers claim only with
  the fence of a partition this node holds (`Node.Fence`), so a deposed owner never claims. A
  refused claim is not a drain failure: the worker asks the node to re-verify the partition.
- **A new epoch voids prior work leases.** When `ClaimPartition` takes a new epoch (a free or
  expired row), the same transaction returns every leased item of that partition's lanes to
  pending and clears its token (the attempt stays counted). The new owner therefore claims
  in-flight work at once instead of waiting out the dead owner's lease. A deposed owner's late
  `Complete`, `Retry`, `Renew` or `Advance` carries the old token and fails with `ErrLeaseLost`;
  its fenced claims fail with `NOT_OWNER`/`EPOCH_STALE`. Renewing one's own live claim voids
  nothing. The void finds lanes through their leased heads (`work_due` index) and voids whole
  lanes through `work_lane`; no migration was needed.

## Liveness is not work discovery

Each node runs one renewal transaction per `renew-interval`:

1. `RenewPartitions(owner)` extends every lease the node holds.
2. It re-claims its member row (`member/<node>`) if the row is missing. The member row's addr
   encodes the peer addr and the public addr.
3. It reads every peer's member row. A row that has not expired means that peer is live.

That transaction is the only periodic work in cluster mode. It does no work discovery: it never
looks for due work, pending deliveries or idle rooms.

- **Work activation:** a commit enqueues work in its own transaction. PostgreSQL
  `NOTIFY lockers_work` carries the partition hint, and only the node that holds that partition
  acts on it.
- **Recovery:** happens only when ownership changes. `sched.Assign` recovers a partition from
  durable state. A claim left behind by a dead node is reclaimed when its work lease expires,
  using one due timer (`NextDue`).
- **Map changes:** arrive on the `lockers_cluster` notification.
- **Takeover:** a takeover after a crash needs no polling. The renew tick sees the peer's member
  row expire and reconciles. When a lease the node wants is still held by someone else, one timer
  is armed at that lease's `expires_at`.

So takeover happens within TTL + renew of the last successful renewal of the dead node. Because
the takeover voids the dead owner's work leases, rooms that had an event mid-delivery resume at
takeover (`sched.Assign` recovers them), not when `work-lease` expires.

- **Push:** each push partition is assigned to the push worker of its single owner only (no
  auto-assign in cluster mode). Enqueues on any node commit a NOTIFY hint that only the owner
  acts on. Takeover recovers the partition; graceful handoff waits for the in-flight send.
- **Retention expiry:** only the owner of `lockers.expiry` prunes. Every node's commits still
  report the earliest expiry they wrote. The owner moves its timer earlier, as before. A
  non-owner keeps one local forward timer at that (minute-rounded) time; when it fires it sends
  one `lockers.expiry` hint, the owner drains, and the owner re-arms from `NextExpiry`, which
  covers rows from every node. Non-owners never query for expiry.

## Handoff

A partition moves when a reshard, a drain or a peer joining or leaving changes the desired
owner. The move is always release-then-acquire.

**Moving out**, on the old owner:

1. Mark the partition draining. New writes get `NOT_OWNER` with the new owner's redirect.
2. Release the partition's delivery and agent scheduling (`sched.Release`).
3. Quiesce: wait, up to the quiesce bound, for the partition's in-flight work: delivery drains
   and lanes, agent drains, push sends, expiry drains or extension fns. Each wait is on a
   channel the last finishing drain or lane closes (`sched.Worker.Quiesce`,
   `WorkDrainer.WaitLanes`), bounded by a context deadline. Nothing polls.
4. `ReleasePartition`, which sets `expires_at = 0`. This revokes write authority.
5. `Notify`.

**Moving in**, on the new owner:

1. `ClaimPartition` gives a new epoch, which is the new fence.
2. Drop the cached routes and rebuild them from shared state.
3. The claim voided any prior owner's work leases (see Ownership and fencing).
4. The host routes the partition to its worker: room partitions to delivery and agents, push
   shards to push, `lockers.expiry` to the expiry runner, `ext/<k>` to `HostDeps.Owned`. The
   worker's `Assign` recovers pending work from durable state once.

A partition is held only after the claim commits. The node is *settled* when the partitions it
holds equal its desired set and its authority is certain.

**Readiness:** `/readyz` reports ready when the node has a valid authority (the last renew
succeeded within TTL − renew), a live control channel, and usable route maps.

## Uncertainty

When the control or listen connection drops, ownership that was tied to that connection is
invalid:

- `certain=false` and the route caches are cleared.
- Requests that would be routed to another node get `UNAVAILABLE` ("Room owner temporarily
  unavailable"). They never get a stale redirect.
- Session-ring ownership is reported only while the node is certain.
- Local writes keep going while the fence still holds, since the store checks it inside every
  commit. Once the control grace has passed, the node demotes all of its partitions and lets the
  leases lapse.
- On reconnect, the node reloads the maps and becomes certain again.

## Routing, redirects and forwarding

- **Rooms:** the room service resolves the owner. It claims inline on first contact if this node
  is the desired owner. Otherwise it forwards one hop over the peer pool, marked with
  `?fwd=1`. That mark is accepted only on the privileged listener with the peer token. A forwarded
  request is never forwarded again. Non-peer callers never see peer addresses.
- **Sessions:** session open, create and destroy run on the session-ring owner. Other nodes
  answer with a redirect to the owner's validated public addr, or `UNAVAILABLE` if it has none.
- Opening a session on a non-owner is rejected before its sequence key rotates.

## Session directory

When a stream attaches, the node claims `session → gateway` in the directory (`PutGateway`)
before it pins the inbox replay.

- **Claims:** each attachment gets a generation `owner/<seq>`. Claims are group-committed: one
  transaction carries up to 256 attaches, with no batching timer.
- **Renew:** claims are renewed by owner on the liveness tick. Claims that expired while still
  streaming are put back. Claims that another node replaced are dropped.
- **Release:** detach compares owner *and* generation. A delayed release from node A therefore
  never removes node B's newer claim.
- **Stale delivery:** a gateway that accepted an event checks `RemoteSessions`. If the session's
  current claim belongs to another node, the gateway answers `RETRY_ROUTING`, and the delivery
  worker re-resolves.
- **Late attach:** delivery accepts into the shared inbox. A session can attach elsewhere after
  delivery resolved its routes and before its acceptance commits. To cover this, the worker
  re-reads the directory after commit for the sessions it accepted locally that are not live
  here. It then posts the event again to their current gateway. The inbox deduplicates the
  repeat, and the receiving gateway catches the stream up. The attach claims the directory before
  it pins the replay, so the stream either replays the row or the re-read sees the claim.

### Redis/Valkey cache (optional)

`--redis` puts `CachedDirectory` in front of the PostgreSQL directory. It is off by default, uses
`github.com/redis/go-redis/v9`, and sits behind the replaceable `cluster.Directory` interface.

- **Writes:** claims go to PostgreSQL first, then write-through to the cache. Renew and release
  run Lua compare-generation scripts.
- **Reads:** reads are batched (MGET) and filled with NX on a miss. Entry TTL is
  min(claim expiry, MaxTTL = 5s).
- **Gateway check:** the gateway trusts the cache only when it confirms the local current
  generation. In every other case it confirms against PostgreSQL. An authoritative lookup evicts
  the cached keys it read, so stale routes bypass the cache.
- **Failure:** every cache operation is bounded (250ms, no retries, one dial attempt). A failure
  falls through to PostgreSQL and marks the cache dirty. Dirty claims are written back on the
  next renew tick after Redis returns. Losing Redis costs latency, not correctness.

## Extension contract: `HostDeps.Owned`

`HostDeps.Owned` is a `lockers.WorkScheduler` (the same interface as `HostDeps.Wake`) whose
partitions each have one owner node cluster-wide.

- A partition name hashes (FNV-32a) onto one of 16 ownership partitions `ext/<k>`. These are
  owned, fenced and handed off like any other partition, so the number of names an extension
  uses doesn't grow the ownership table.
- `Subscribe(p, fn)` registers fn on every node, but fn runs only on p's owner.
- **Recovery:** when a node acquires `ext/<k>`, at startup or on takeover, it runs fn once for
  every subscribed name in that shard. A subscription made while the shard is held also runs
  once. fn must re-read its durable state, handle what is due, and re-arm its next deadline
  with `Schedule`.
- **On a non-owner**, `Schedule`, `Wake` and `WakeAfterCommit` never run fn locally. They send
  the opaque hint `sched.Hint(p)` on the work channel. `WakeAfterCommit` sends it inside the
  transaction on PostgreSQL, so the hint is delivered only if the transaction commits. The owner's listener wakes p,
  and fn re-reads durable state. This means a deadline must be durable before it is scheduled;
  `Schedule`'s due time is not carried in the hint.
- **On the owner**, the calls behave as on `HostDeps.Wake`: one-shot timers, coalesced wakes and
  supervised retry.
- **Losing ownership** (handoff, demotion or a lost lease) releases the shard's names and
  cancels their timers on the old node. A graceful handoff waits, within the quiesce bound, for
  fns that are running.
- **Standalone hosts** (memory, SQLite, single-node PostgreSQL): `Owned` is the same scheduler
  as `Wake`.

Fn runs at least once per acquisition, and a wake can race a handoff, so fn must be idempotent
over durable state. If an fn needs a strict single-writer guarantee, it should also guard its
writes in the database.

## Peer transport

`PeerPool` is a ktbuf-compatible unary client. It sends `POST /api/<service>/<method>` with a
raw proto body and the `x-lockers-peer-token` header, and decodes `grpc-status` and
`grpc-status-details-bin`.

- It uses a pooled `http.Transport` and talks only to roster addresses.
- Delivery uses it as `gateway.RemoteGateway` (`SessionGateway.PostEvents`) behind delivery's
  per-destination limits.
- Rooms use it as `room.Forwarder`.

## Tests

`go/internal/cluster` runs on memstore and `MemControl`:

- three-node partition ownership;
- peer loss and takeover inside the deadline;
- a stale-epoch write rejected;
- a reshard with handoff;
- control loss withholding routes, then recovering;
- config validation;
- gateway migration with a delayed release, against both PostgreSQL and Redis;
- batched concurrent attaches;
- Redis interruption with fallback and repair.

`go/lockers/cluster_pg_test.go` runs three in-process hosts on one ephemeral PostgreSQL
(pgtest), with real listeners and peer RPC. Each scenario runs once without Redis and once with
Redis, killing redis-server mid-scenario and restarting it.

| Scenario | Test |
|---|---|
| Cross-node delivery with forwarded writes | `TestClusterCrossNodeDelivery` |
| Peer loss: takeover within deadline, no loss | `TestClusterPeerLossTakeover` |
| Stale epoch write rejected | `TestClusterStaleEpochRejected` |
| Gateway migration (late release from A doesn't clobber B) | `TestClusterGatewayMigration` |
| Offline delivery, then reopen | `TestClusterOfflineDelivery` |
| Reshard during writes, no loss or duplicates | `TestClusterReshardDuringWrites` |
| Listener disconnect and recovery | `TestClusterListenerDisconnectRecovery` |
| Owner killed mid-delivery: delivered within takeover deadline + 1.5s, exactly once, despite a 30s work lease; the deposed owner's late settle fails | `TestClusterCrashMidDeliveryTakeover` |
| Push partitions: one worker each; no push sent by two nodes at once; each sent once; pushes continue after peer loss | `TestClusterPushSingleWorker` |
| Retention expiry: single owner, non-owner forwards by hint, moves on takeover | `TestClusterExpirySingleOwner` |
| `HostDeps.Owned`: fns run only on the owner, deadlines fire once, the new owner recovers and fires them after the owner is killed | `TestClusterOwnedScheduler` |

Store conformance (`takeover voids prior work leases and fences claims`, on mem, SQLite and
PostgreSQL) covers voiding, fenced claims and late settles. `TestQuiesceWaitsForInFlightDrain`,
`TestWaitLanesAndFencedClaims` and `TestOwnedSchedulerRunsOnlyOnOwner` cover the event-driven
handoff waits and the owned scheduler.

Redis tests skip when neither `redis-server` nor `valkey-server` is on PATH.

## Known gaps

- **Clock skew:** fence expiry compares PostgreSQL rows against each host's clock. Skew between
  hosts must stay well below `renew-interval` (see Running).
- **Redis stale window:** after Redis recovers, the cache can serve an entry for at most
  `redis-max-staleness`, and the next renew repairs it. That entry can only point at a stream
  that ended. The gateway check catches it, so delivery retries routing; no event is lost.
- **Agent wake race:** an agent wake can race a reassignment. Fenced claims and lease voiding
  bound this: the deposed node cannot claim, and its settle fails.
- **Uniform configuration:** push providers and push concurrency must match on every node,
  because they define the push partitions.
- **At-least-once side effects:** a deposed owner that is still running (for example, frozen
  rather than dead) can finish an external effect it started, such as a push send or an agent
  call, before it learns it was deposed. Its settle fails and the new owner runs the work again.
  Graceful handoffs wait for in-flight work, so this happens only after a crash or a partition.
