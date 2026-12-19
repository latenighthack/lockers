package com.latenighthack.lockers.server.services.room.v1

import com.latenighthack.lockers.server.tools.CleanupSlot
import com.latenighthack.lockers.server.tools.DailyCleanup
import com.latenighthack.lockers.server.tools.DueTimer
import com.latenighthack.lockers.server.tools.DueWake
import com.latenighthack.lockers.server.tools.InProcessWakeSource
import com.latenighthack.lockers.server.tools.QueueMetrics
import com.latenighthack.lockers.server.tools.WakeKind
import com.latenighthack.lockers.server.tools.WakeSource
import com.latenighthack.lockers.server.tools.withCommitWakes
import com.latenighthack.lockers.server.tools.QueueSnapshot
import com.latenighthack.lockers.server.tools.producerTraceparent
import com.latenighthack.ktstore.*
import com.latenighthack.lockers.common.v1.*
import com.latenighthack.lockers.room.v1.fromByteArray
import com.latenighthack.lockers.server.storage.v1.*
import com.latenighthack.lockers.server.storage.v2.*
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.withContext
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.coroutineContext
import kotlinx.coroutines.sync.withLock

/**
 * Source writes, sequences, and indexed durable delivery commit on the same storage connection.
 *
 * Nothing polls this queue. Commits wake the workers through [wakes] (locally and on other
 * nodes, after commit); a single [dueTimer] holder waits for the earliest future due time
 * ([nextDueAt]: retries and leases); retention runs in [cleanup]'s daily slot.
 */
@Suppress("LongParameterList")
class DeliveryOutboxStore(private val delegate: Database, private val prefix: String = "delivery",
    private val policy: OutboxPolicy = OutboxPolicy(), private val clock: () -> Long = System::currentTimeMillis,
    val metrics: QueueMetrics? = null, val wakes: WakeSource = InProcessWakeSource(),
    private val cleanupSlot: CleanupSlot = CleanupSlot.DEFAULT,
) : Store<ServerDeliveryIntent>(delegate, DeliveryOutboxStoreDefinitionV1(prefix)) {
    /** The wake payload naming this queue on [WakeKind.DELIVERY]. */
    val queueName: String = if (prefix == "delivery") "room" else prefix
    private val available = kotlinx.coroutines.channels.Channel<Unit>(kotlinx.coroutines.channels.Channel.CONFLATED)
    /** The one coroutine per queue that waits for the earliest stored due time holds this timer. */
    val dueTimer = DueTimer(clock)
    private val subscription = wakes.subscribe(WakeKind.DELIVERY) { payload ->
        when (val wake = DueWake.parse(payload)) {
            null -> { available.trySend(Unit); dueTimer.signal() }
            else -> if (wake.target == queueName) {
                // A known future instant is pulled in without a query; plain wakes mean work now.
                if (wake.dueAt == null) available.trySend(Unit) else dueTimer.pullEarlier(wake.dueAt)
            }
        }
    }
    private val reconnect = wakes.onReconnect { available.trySend(Unit); dueTimer.signal() }
    /** Committed-work notices; the timer holder also selects on these. */
    internal val workSignals: kotlinx.coroutines.channels.ReceiveChannel<Unit> get() = available
    /** Waits, without a timeout, for committed work. */
    suspend fun awaitWork() { available.receive() }
    /** Waits for committed work for at most [timeoutMs]; false when it elapsed. */
    suspend fun awaitWork(timeoutMs: Long): Boolean = kotlinx.coroutines.withTimeoutOrNull(timeoutMs) { available.receive() } != null
    /** Hands a pending notice to another waiting worker lane. */
    fun signalWork() { available.trySend(Unit) }
    /** Stops routing wakes to this store. */
    fun closeWakes() { subscription.close(); reconnect.close() }
    private val definition = DeliveryOutboxStoreDefinitionV1(prefix)
    private val id = definition.id
    private val entriesDefinition = OutboxEntriesDefinitionV3(prefix)
    private val headsDefinition = OutboxHeadsDefinitionV3(prefix)
    private class Entries(db: Database,
        val definition: OutboxEntriesDefinitionV3) : Store<ServerOutboxEntry>(db, definition) {
        suspend fun find(id: ByteArray) = get(definition.id.eq(id))
        suspend fun findAny(ids: List<ByteArray>) = getMany(ids.map { definition.id.eq(it) })
        suspend fun put(row: ServerOutboxEntry) = save(row)
        suspend fun putAll(rows: List<ServerOutboxEntry>) = saveAll(rows)
        suspend fun remove(id: ByteArray) = delete(definition.id.eq(id))
    }
    private class Heads(db: Database, val definition: OutboxHeadsDefinitionV3) : Store<ServerOutboxHead>(db,
        definition) {
        suspend fun find(room: ByteArray) = get(definition.room.eq(room))
        suspend fun put(row: ServerOutboxHead) = save(row)
        suspend fun remove(room: ByteArray) = delete(definition.room.eq(room))
    }
    private val entries = Entries(delegate, entriesDefinition)
    private val heads = Heads(delegate, headsDefinition)
    private val sequences = RoomSequences(delegate, prefix)
    private val receipts = WriteReceipts(delegate, prefix)
    private val counters = CapacityCounters(delegate)
    private val family = CapacityCounters.outbox(prefix)
    // Retained = undelivered intents plus parked entries (room); plus resolved entries (global).
    private fun roomRetained(roomId: RoomId) = family.room(roomId.rawValue) {
        val canonicalRoom = ServerRoomId(roomId.rawValue).toByteArray()
        delegate.count(definition.storeName, definition.room.query(1, lower = canonicalRoom, upper = canonicalRoom)) +
            delegate.count(entriesDefinition.storeName, roomQuery(entriesDefinition.parkedRoom, roomId.rawValue, 1))
    }
    private fun globalRetained() = family.global {
        delegate.count(definition.storeName, id.query(1)) +
            delegate.count(entriesDefinition.storeName, entriesDefinition.parked.query(1)) +
            delegate.count(entriesDefinition.storeName, entriesDefinition.completed.query(1))
    }
    private val migration = Mutex()
    private var indexed = false
    private var migrationAfter: LocalContinuation? = null
    val agentWork = AgentWorkStore(delegate, clock = clock, wakes = wakes, onExpiry = { agentCleanup.expiresAt(it) })
    suspend fun prepareStores() { prepare(); sequences.prepare(); receipts.prepare(); entries.prepare(); heads.prepare(); agentWork.prepare() }
    /** Removes one page of settled agent work past retention, with its receipts; returns how many. */
    suspend fun pruneAgentReceipts(now: Long = clock()): Int =
        agentWork.prune(now) { room, id -> receipts.remove(ServerRoomId(room.rawValue), id) }
    /** Daily retention for agent receipts; started by the agent workflow. */
    val agentCleanup: DailyCleanup by lazy {
        DailyCleanup("agent_receipts", cleanupSlot, clock, agentWork::nextExpiryAt, { now -> pruneAgentReceipts(now) })
    }
    /**
     * Recounts every admission counter from its rows. A previous server version admits writes
     * without maintaining counters, so a rolling deployment schedules this after its overlap.
     */
    suspend fun recountCapacity() = CapacityCounters.families().forEach { counters.reset(it) }
    suspend fun receipt(room: RoomId, id: ByteArray) = receipts.find(ServerRoomId(room.rawValue), id)
    /** Saves a receipt; [journaled] skips adoption when the caller journaled it in this transaction. */
    suspend fun saveReceipt(receipt: ServerWriteReceipt, journaled: Boolean = false) {
        receipts.put(receipt)
        if (journaled) return
        val response = com.latenighthack.lockers.room.v1.PostLockerChangesResponse.fromByteArray(receipt.encodedOutcome)
        if (!response.agentPending && !response.agentIndeterminate) agentWork.adopt(receipt)
    }
    private val receiptMigration = Mutex()
    private var receiptAfter: LocalContinuation? = null
    private var receiptsIndexed = false
    suspend fun initializeAgentReceipts() = receiptMigration.withLock {
        while (!receiptsIndexed) {
            val definition = WriteReceiptsDefinitionV1(prefix)
            val page = delegate.query(definition.storeName, definition.request.query(128, after = receiptAfter))
            for (raw in page.records) {
                val snapshot = if (raw is ServerWriteReceipt) raw else ServerWriteReceipt.fromByteArray(raw as ByteArray)
                val room = RoomId(requireNotNull(snapshot.roomId).rawValue)
                atomic(room) {
                    val current = receipt(room, snapshot.requestId)
                    if (current != null && agentWork.find(room, snapshot.requestId) == null) agentWork.adopt(current)
                }
            }
            receiptAfter = page.continuation; receiptsIndexed = receiptAfter == null
        }
    }
    suspend fun <T> atomic(block: suspend () -> T): T = withCommitWakes { delegate.transaction(LOCK, block) }
    suspend fun <T> atomic(roomId: RoomId, block: suspend () -> T): T =
        withCommitWakes { delegate.transaction(roomMutationKey(ServerRoomId(roomId.rawValue)), block) }
    private suspend fun <T> mutateRoom(roomId: RoomId, block: suspend () -> T): T =
        atomic(roomId) { delegate.transaction(family.lockKey, block) }
    /** The room's sequence for the duration of one room commit, read at most once. */
    private class RoomCommit(val owner: DeliveryOutboxStore, val room: ByteArray) :
        AbstractCoroutineContextElement(Key) {
        companion object Key : CoroutineContext.Key<RoomCommit>
        var sequence: Long? = null
    }
    private suspend fun roomCommit(roomId: RoomId) =
        coroutineContext[RoomCommit]?.takeIf { it.owner === this && it.room.contentEquals(roomId.rawValue) }
    suspend fun watermark(roomId: RoomId): Long {
        val commit = roomCommit(roomId)
        return commit?.sequence ?: sequences.value(ServerRoomId(roomId.rawValue)).also { commit?.sequence = it }
    }
    private fun decodeEntry(raw: Any) = if (raw is ServerOutboxEntry) raw else ServerOutboxEntry.fromByteArray(raw as ByteArray)
    private fun decodeIntent(raw: Any) = if (raw is ServerDeliveryIntent) raw else ServerDeliveryIntent.fromByteArray(raw as ByteArray)
    private fun roomQuery(index: TypedIndex<ServerOutboxEntry, ByteArray>, room: ByteArray, limit: Int) = index.query(limit,
        lower = outboxRoomPrefix(room), upper = outboxRoomPrefix(room) + ByteArray(8) { -1 })
    private fun metadata(intent: ServerDeliveryIntent, new: Boolean = false): ServerOutboxEntry {
        val created = clock().coerceAtLeast(1)
        check(created <= Long.MAX_VALUE - policy.retryWindowMs) { "Outbox deadline exhausted" }
        return ServerOutboxEntry(eventId = requireNotNull(intent.eventId).rawValue, roomId = requireNotNull(intent.roomId).rawValue,
            sequence = intent.roomSequence, createdAt = created, deadline = created + policy.retryWindowMs,
            enqueuedAt = if (new) created else 0, traceparent = if (new) producerTraceparent() else "",
                recipients = intent.pendingSessions.size)
    }
    private suspend fun active(room: ByteArray, limit: Int): List<ServerOutboxEntry> =
        delegate.query(entriesDefinition.storeName, roomQuery(entriesDefinition.active, room, limit)).records.map(::decodeEntry)

    /** Canonical rows are rechecked; a migration snapshot cannot resurrect accepted delivery. */
    private suspend fun refreshHead(room: ByteArray) {
        repeat(128) {
            val first = active(room, 1).firstOrNull()
            if (first == null) { heads.remove(room); return }
            val canonical = get(id.eq(ServerEventId(first.eventId).toByteArray()))
            if (canonical == null) { entries.remove(first.eventId); return@repeat }
            heads.put(ServerOutboxHead(roomId = room, eventId = first.eventId, sequence = first.sequence,
                dueAt = maxOf(canonical.leaseUntil, canonical.retryAfter)))
            return
        }
        error("Too many orphan outbox index records")
    }

    /** Bounded adoption transactions complete before claims, so legacy prefixes cannot be skipped. */
    suspend fun initialize() = migration.withLock {
        while (!indexed) {
            val page = delegate.query(definition.storeName, id.query(128, after = migrationAfter))
            page.records.map(::decodeIntent).groupBy { requireNotNull(it.roomId) }.forEach { (room, rows) ->
                mutateRoom(RoomId(room.rawValue)) {
                    for (snapshot in rows) {
                        val event = requireNotNull(snapshot.eventId)
                        val current = get(id.eq(event.toByteArray())) ?: continue
                        val prior = entries.find(event.rawValue)
                        if (prior == null) entries.put(metadata(current))
                        else if (prior.recipients != current.pendingSessions.size) {
                            entries.put(prior.copy(recipients = current.pendingSessions.size))
                        }
                    }
                    refreshHead(room.rawValue)
                }
            }
            migrationAfter = page.continuation
            indexed = migrationAfter == null
        }
    }

    /**
     * Commits [mutation] and its delivery [events] in one room transaction. The room sequence is
     * read once (shared with [watermark] inside [mutation]) and admission counters are read and
     * written once for the whole transaction.
     */
    suspend fun <T> commit(roomId: RoomId, recipients: List<SessionId>, events: List<Event>, mutation: suspend () -> T): T {
        val result = mutateRoom(roomId) {
            val state = roomCommit(roomId) ?: RoomCommit(this, roomId.rawValue.copyOf())
            withContext(state) {
                counters.batched(CapacityCounters.roomScope(roomId.rawValue, prefix)) {
                    mutation().also { if (events.isNotEmpty()) enqueue(roomId, recipients, events, state) }
                }
            }
        }
        // Deferred until an enclosing transaction commits, so no worker reads before it is visible.
        if (events.isNotEmpty()) wakes.wake(WakeKind.DELIVERY, queueName)
        return result
    }

    private suspend fun enqueue(roomId: RoomId, recipients: List<SessionId>, events: List<Event>, state: RoomCommit) {
        val ids = events.map { requireNotNull(it.eventId).rawValue }
        check(ids.map { it.toList() }.toSet().size == events.size) { "Duplicate event identities in one commit" }
        val capacity = listOf(roomRetained(roomId), globalRetained())
        val (count, retained) = counters.read(capacity).let { it[0] to it[1] }
        check(count <= policy.retainedPerRoom - events.size.toLong()) { "Room delivery capacity exceeded" }
        check(retained <= policy.retainedGlobal - events.size.toLong()) { "Global delivery capacity exceeded" }
        counters.write(capacity, longArrayOf(count + events.size, retained + events.size))
        val serverRoom = ServerRoomId(roomId.rawValue)
        var sequence = watermark(roomId)
        check(sequence >= 0 && events.size.toLong() <= Long.MAX_VALUE - sequence) { "Outbox sequence exhausted" }
        check(entries.findAny(ids).isEmpty()) { "Delivery event identity reused" }
        val pending = recipients.distinct().map { ServerSessionId(it.rawValue) }
        val intents = events.map { event ->
            ServerDeliveryIntent(eventId = ServerEventId(requireNotNull(event.eventId).rawValue), roomId = serverRoom,
                roomSequence = ++sequence, encodedEvent = event.copy(roomSequence = sequence).toByteArray(),
                pendingSessions = pending)
        }
        sequences.set(serverRoom, sequence)
        state.sequence = sequence
        saveAll(intents)
        entries.putAll(intents.map { metadata(it, new = true) })
        // Appended entries sort after every active entry, so an existing head still names the
        // room's first undelivered event. Only a room without one gets a head (due immediately).
        if (heads.find(roomId.rawValue) == null) {
            val first = intents.first()
            heads.put(ServerOutboxHead(roomId = roomId.rawValue, eventId = requireNotNull(first.eventId).rawValue,
                sequence = first.roomSequence, dueAt = 0))
        }
    }

    private suspend fun park(intent: ServerDeliveryIntent, reason: String) {
        val key = requireNotNull(intent.eventId).rawValue
        val old = entries.find(key) ?: metadata(intent)
        entries.put(old.copy(parkedReason = reason, parkedIntent = intent.copy(leaseOwner = "", leaseUntil = 0).toByteArray()))
        delete(id.eq(requireNotNull(intent.eventId).toByteArray()))
    }

    suspend fun claim(owner: String, now: Long, leaseMs: Long = 30_000, limit: Int = 4, eventsPerRoom: Int = 1): List<ServerDeliveryIntent> {
        require(limit in 1..64 && eventsPerRoom in 1..64 && leaseMs in 1..30_000 && now >= 0 && now <= Long.MAX_VALUE - leaseMs)
        initialize()
        val candidates = delegate.query(headsDefinition.storeName, headsDefinition.due.query(limit,
            lower = OrderedKeyEncoding.long(0), upper = OrderedKeyEncoding.long(now))).records
            .map { if (it is ServerOutboxHead) it else ServerOutboxHead.fromByteArray(it as ByteArray) }
        var claimedBytes = 0L
        val byteLimit = 16L * 1024 * 1024
        val claims = candidates.flatMap { head -> mutateRoom(RoomId(head.roomId)) {
            val claimed = mutableListOf<ServerDeliveryIntent>()
            for (entry in active(head.roomId, eventsPerRoom)) {
                val current = get(id.eq(ServerEventId(entry.eventId).toByteArray()))
                if (current == null) { entries.remove(entry.eventId); continue }
                if (current.leaseUntil > now || current.retryAfter > now) break
                if (now >= entry.deadline) { park(current, "Automatic retry deadline exceeded"); continue }
                if (current.attempts == Int.MAX_VALUE) { park(current, "Attempt counter exhausted"); continue }
                val next = current.copy(leaseOwner = "$owner:${java.util.UUID.randomUUID()}", leaseUntil = now + leaseMs, attempts = current.attempts + 1)
                val bytes = next.toByteArray().size.toLong()
                if (bytes > byteLimit) { park(current, "Delivery intent exceeds the supported claim byte budget"); continue }
                if (claimedBytes > byteLimit - bytes) break
                save(next); claimed.add(next); claimedBytes += bytes
            }
            refreshHead(head.roomId)
            claimed
        } }
        // A lease is a future due time: other nodes arm a timer for it in case this one dies.
        if (claims.isNotEmpty()) wakes.wake(WakeKind.DELIVERY, DueWake.format(queueName, now + leaseMs))
        return claims
    }

    /** The earliest head due strictly after [now] (a retry or a lease), or null; one indexed read. */
    suspend fun nextDueAt(now: Long): Long? {
        if (now == Long.MAX_VALUE) return null
        return delegate.query(headsDefinition.storeName, headsDefinition.due.query(1,
            lower = OrderedKeyEncoding.long(now + 1))).records.firstOrNull()
            ?.let { if (it is ServerOutboxHead) it else ServerOutboxHead.fromByteArray(it as ByteArray) }?.dueAt
    }

    suspend fun accepted(intent: ServerDeliveryIntent, sessions: List<SessionId>) = mutateRoom(RoomId(requireNotNull(intent.roomId).rawValue)) {
        val current = get(id.eq(requireNotNull(intent.eventId).toByteArray())) ?: return@mutateRoom
        if (current.leaseOwner != intent.leaseOwner) return@mutateRoom
        val accepted = sessions.map { ServerSessionId(it.rawValue) }.toSet()
        val pending = current.pendingSessions.filterNot { it in accepted }
        if (pending.isEmpty()) {
            counters.adjust(listOf(roomRetained(RoomId(requireNotNull(current.roomId).rawValue)), globalRetained()), -1)
            delete(id.eq(requireNotNull(current.eventId).toByteArray()))
            entries.remove(requireNotNull(current.eventId).rawValue)
            metrics?.event("completion")
            metrics?.progress()
        } else {
            save(current.copy(pendingSessions = pending))
            entries.find(requireNotNull(current.eventId).rawValue)?.let { entries.put(it.copy(recipients =
                pending.size)) }
        }
        metrics?.event("accepted_recipient", (current.pendingSessions.size - pending.size).toDouble())
        refreshHead(requireNotNull(current.roomId).rawValue)
        com.latenighthack.lockers.server.tools.afterCommit { wakes.activity() }
    }

    suspend fun renew(intents: List<ServerDeliveryIntent>, now: Long, leaseMs: Long = 30_000) {
        require(leaseMs in 1..30_000 && now <= Long.MAX_VALUE - leaseMs)
        intents.groupBy { requireNotNull(it.roomId) }.forEach { (room, rows) -> mutateRoom(RoomId(room.rawValue)) {
            for (intent in rows) {
                val current = get(id.eq(requireNotNull(intent.eventId).toByteArray())) ?: continue
                if (current.leaseOwner == intent.leaseOwner) save(current.copy(leaseUntil = now + leaseMs))
            }
            refreshHead(room.rawValue)
        } }
    }
    suspend fun retry(intent: ServerDeliveryIntent, now: Long) { retryIfPending(intent, now) }
    suspend fun retryIfPending(intent: ServerDeliveryIntent, now: Long): Boolean = mutateRoom(RoomId(requireNotNull(intent.roomId).rawValue)) {
        val current = get(id.eq(requireNotNull(intent.eventId).toByteArray())) ?: return@mutateRoom false
        if (current.leaseOwner != intent.leaseOwner) return@mutateRoom false
        val delay = minOf(30_000L, 100L shl minOf(current.attempts, 8))
        check(now >= 0 && now <= Long.MAX_VALUE - delay)
        save(current.copy(leaseOwner = "", leaseUntil = 0, retryAfter = now + delay))
        refreshHead(requireNotNull(current.roomId).rawValue)
        metrics?.event("retry")
        // The retry is a future due time; the timer holder re-reads [nextDueAt].
        wakes.wake(WakeKind.DELIVERY, DueWake.format(queueName, now + delay))
        true
    }

    /** Trusted operator read. Parked records never expire or disappear automatically. */
    suspend fun parked(limit: Int = 128): List<ServerOutboxEntry> {
        require(limit in 1..256)
        return delegate.query(entriesDefinition.storeName, entriesDefinition.parked.query(limit)).records.map(::decodeEntry)
    }
    /** Trusted reconciliation; reissue delivery with a fresh event identity, never replay this one. */
    suspend fun resolveParked(eventId: ByteArray): Boolean {
        val entry = entries.find(eventId) ?: return false
        return mutateRoom<Long?>(RoomId(entry.roomId)) {
            val current = entries.find(eventId) ?: return@mutateRoom null
            if (current.parkedReason.isEmpty() || current.resolvedAt != 0L) return@mutateRoom null
            // Resolution moves the entry from the room's parked set to the global resolved set.
            counters.adjust(listOf(roomRetained(RoomId(entry.roomId))), -1)
            val resolvedAt = clock().coerceAtLeast(1)
            entries.put(current.copy(resolvedAt = resolvedAt))
            metrics?.event("resolve")
            resolvedAt
        }.let { resolvedAt ->
            // Computed in memory: the write path never queries for cleanup scheduling.
            if (resolvedAt != null) cleanup.expiresAt(resolvedAt + policy.completedRetentionMs)
            resolvedAt != null
        }
    }

    /** When the oldest resolved entry passes retention, or null; one indexed read. */
    suspend fun nextExpiryAt(): Long? = delegate.query(entriesDefinition.storeName, entriesDefinition.completed.query(1,
        lower = OrderedKeyEncoding.long(1))).records.firstOrNull()?.let(::decodeEntry)
        ?.resolvedAt?.let { resolvedAt ->
            if (resolvedAt > Long.MAX_VALUE - policy.completedRetentionMs) Long.MAX_VALUE
            else resolvedAt + policy.completedRetentionMs
        }

    /** Removes up to [limit] resolved entries past retention; returns how many it removed. */
    suspend fun pruneResolved(now: Long = clock(), limit: Int = DailyCleanup.PAGE_SIZE): Int {
        if (now <= policy.completedRetentionMs) return 0
        return delegate.transaction(family.lockKey) {
            val removed = delegate.deleteBatch(entriesDefinition.storeName, entriesDefinition.completed.query(limit,
                upper = OrderedKeyEncoding.long(now - policy.completedRetentionMs)))
            // An uninitialised counter recounts after this deletion, so only a stored one changes.
            val global = globalRetained()
            if (removed > 0) counters.stored(global)?.let { counters.write(listOf(global), longArrayOf(it - removed)) }
            if (removed > 0) metrics?.event("prune", removed.toDouble())
            removed
        }.also { if (it > 0) wakes.activity() }
    }

    /** Daily retention for operator-resolved parked entries; started by this queue's worker. */
    val cleanup = DailyCleanup("${queueName}_outbox_resolved", cleanupSlot, clock, ::nextExpiryAt,
        { now -> pruneResolved(now) })
    private suspend fun TransactionScope.recipientCount(): Long {
        var after: LocalContinuation? = null
        var result = 0L
        do {
            val page = query(entriesDefinition.storeName, entriesDefinition.age.query(256, after = after))
            result += page.records.sumOf { decodeEntry(it).recipients.toLong() }
            after = page.continuation
        } while (after != null)
        return result
    }
    internal suspend fun workMetadata(intents: List<ServerDeliveryIntent>): List<ServerOutboxEntry> =
        intents.mapNotNull { entries.find(requireNotNull(it.eventId).rawValue) }
    suspend fun snapshot(): QueueSnapshot {
        initialize()
        return delegate.transaction(setOf(entriesDefinition.storeName, headsDefinition.storeName),
            TransactionMode.READ_ONLY) {
            val oldest = query(entriesDefinition.storeName, entriesDefinition.age.query(1, lower =
                OrderedKeyEncoding.long(1))).records.firstOrNull()?.let(::decodeEntry)
            val ready = headsDefinition.due.query(1, upper = OrderedKeyEncoding.long(clock()))
            val first = query(headsDefinition.storeName, ready).records.firstOrNull()?.let {
                if (it is ServerOutboxHead) it else ServerOutboxHead.fromByteArray(it as ByteArray) }
            QueueSnapshot(count(entriesDefinition.storeName, entriesDefinition.age.query(1)),
                count(entriesDefinition.storeName, entriesDefinition.age.query(1, lower =
                    OrderedKeyEncoding.long(0), upper = OrderedKeyEncoding.long(0))), oldest?.enqueuedAt,
                recipientCount(),
                count(headsDefinition.storeName, ready), first?.let { head ->
                    val raw = get(entriesDefinition.storeName, entriesDefinition.id.eq(head.eventId))
                    raw?.let(::decodeEntry)?.enqueuedAt?.takeIf { it > 0 }?.let { maxOf(it, head.dueAt) }
                })
        }
    }
    suspend fun pendingReceipts() = agentWork.snapshot()
    suspend fun pendingCountLong(): Long = delegate.count(definition.storeName, id.query(1))
    suspend fun pendingCount(): Int = pendingCountLong().coerceAtMost(Int.MAX_VALUE.toLong()).toInt()

    private class WriteReceipts(delegate: Database, prefix: String) : Store<ServerWriteReceipt>(delegate, WriteReceiptsDefinitionV1(prefix)) {
        private val room = WriteReceiptsDefinitionV1(prefix).room
        private val request = WriteReceiptsDefinitionV1(prefix).request
        private val key = WriteReceiptsDefinitionV1(prefix).key
        suspend fun find(roomId: ServerRoomId, requestId: ByteArray) = get(key.eq(listOf(
            BoundStoreKey.SerializedKey(room.name.value, roomId.toByteArray()), BoundStoreKey.SerializedKey(request.name.value, requestId))))
        suspend fun put(receipt: ServerWriteReceipt) = save(receipt)
        suspend fun remove(roomId: ServerRoomId, requestId: ByteArray) = delete(key.eq(listOf(BoundStoreKey.SerializedKey(room.name.value, roomId.toByteArray()), BoundStoreKey.SerializedKey(request.name.value, requestId))))
    }
    private class RoomSequences(delegate: Database, prefix: String) : Store<ServerRoomSequence>(delegate, RoomSequencesDefinitionV1(prefix)) {
        private val room = RoomSequencesDefinitionV1(prefix).room
        suspend fun value(id: ServerRoomId) = get(room.eq(id.toByteArray()))?.sequence ?: 0L
        suspend fun set(id: ServerRoomId, sequence: Long) = save(ServerRoomSequence(id, sequence))
    }
    private val LOCK = "lockers.$prefix-outbox"
}
