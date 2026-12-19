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
  [--directory-ttl 10s] [--work-lease 30s] [--room-shards 64] [--session-shards 64]
```

Setting `--node-id` and `--peers` turns cluster mode on. Environment fallbacks are
`LOCKERS_NODE_ID`, `LOCKERS_PEERS`, `LOCKERS_PUBLIC_ADDR`, `LOCKERS_PEER_TOKEN` and
`LOCKERS_REDIS_URL`.

- `--peers` is the static roster. Each entry names a node's privileged listener. Peer RPC
  (forwarding and gateway delivery) goes only to roster addresses.
- `--public-addr` is the only address that clients are ever redirected to. It is validated with
  the Kotlin `PublicSessionAddresses` rules.
- Boot fails on a bad roster, a missing token or inconsistent deadlines.

| Deadline | Default | Meaning |
|---|---|---|
| `lease-ttl` | 10s | Ownership and member lease TTL. A peer that cannot renew for this long is dead. |
| `renew-interval` | min(3s, TTL/4) | Liveness cadence. One transaction per tick. |
| `takeover-deadline` | TTL + 2·renew | Documented bound on a dead peer's unowned window. Must be ≥ TTL + renew. |
| control grace | TTL − renew | How long fenced local writes continue after the control channel is lost. |
| `directory-ttl` | TTL | Expiry of a session gateway claim. |
| `work-lease` | 30s (max) | Delivery work lease. Bounds redelivery of a dead node's in-flight events. Peer calls are capped at lease/3. |
| quiesce | 5s | Bound on waiting for in-flight deliveries during a graceful handoff. |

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

So takeover happens within TTL + renew of the last successful renewal of the dead node. Rooms
that had an event mid-delivery at the time of the crash resume delivery when that event's work
lease (`work-lease`) expires.

## Handoff

A partition moves when a reshard, a drain or a peer joining or leaving changes the desired
owner. The move is always release-then-acquire.

**Moving out**, on the old owner:

1. Mark the partition draining. New writes get `NOT_OWNER` with the new owner's redirect.
2. Release the partition's delivery and agent scheduling (`sched.Release`).
3. Quiesce: wait, up to the quiesce bound, until in-flight deliveries reach 0.
4. `ReleasePartition`, which sets `expires_at = 0`. This revokes write authority.
5. `Notify`.

**Moving in**, on the new owner:

1. `ClaimPartition` gives a new epoch, which is the new fence.
2. Drop the cached routes and rebuild them from shared state.
3. `sched.Assign` recovers pending work: delivery cursors, retries and agent work.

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

Redis tests skip when neither `redis-server` nor `valkey-server` is on PATH.

## Known gaps

- **Clock skew:** fence expiry compares PostgreSQL rows against each host's clock. Skew between
  hosts must stay well below TTL − renew.
- **Work lease after a crash:** rooms that were mid-delivery wait up to `work-lease` after
  takeover. The new owner does not steal leases. Agent work keeps a fixed 30s lease, because
  agent handlers have no bounded duration.
- **Redis stale window:** after Redis recovers, the cache can serve an entry for at most
  MaxTTL, and the next renew repairs it. That entry can only point at a stream that ended. The
  gateway check catches it, so delivery retries routing; no event is lost.
- **Push workers:** push workers are not partitioned by ownership.
- **Agent wake race:** an agent wake can race a reassignment (`AutoAssign`). Work leases bound
  this.
- **Expiry partition:** every node runs the retention-expiry partition. Pruning is idempotent,
  so this is redundant work, not a correctness issue.
- **Polling:** quiesce polls in-flight counts, but only during a handoff.
- **Redis staleness setting:** `RedisMaxStaleness` is not exposed as a `lockersd` flag.
