package com.latenighthack.lockers.server.services.push.v1

import com.latenighthack.lockers.server.tools.CleanupSlot
import com.latenighthack.lockers.server.tools.DailyCleanup
import com.latenighthack.lockers.server.tools.DueWake
import com.latenighthack.lockers.server.tools.InProcessWakeSource
import com.latenighthack.lockers.server.tools.QueueSnapshot
import com.latenighthack.lockers.server.tools.WakeKind
import com.latenighthack.lockers.server.tools.WakeSource
import com.latenighthack.lockers.server.tools.withCommitWakes
import com.latenighthack.lockers.server.tools.producerTraceparent
import com.latenighthack.ktstore.*
import com.latenighthack.ktcrypto.SHA256
import com.latenighthack.ktcrypto.digest
import com.latenighthack.lockers.server.storage.v1.*
import com.latenighthack.lockers.server.storage.v2.*

/** A lease token fences completion/retry; holding a stale snapshot never permits deleting a new claim. */
data class PushClaim(val push: ServerPush, val work: ServerPushWork)

interface PushQueueStore {
    suspend fun snapshotsByBackend(): Map<Int, QueueSnapshot>? = null
    val supportsClaims: Boolean get() = false
    suspend fun <T> adminTransaction(block: suspend () -> T): T = throw UnsupportedOperationException("Atomic push administration required")
    suspend fun resolveParked(pushId: ServerPushId): Boolean = throw UnsupportedOperationException("Durable parked resolution required")
    suspend fun pendingCounts(): Map<Int, Long> = throw UnsupportedOperationException("Indexed queue counts required")
    suspend fun maintain(now: Long = System.currentTimeMillis()): Unit = throw UnsupportedOperationException("Bounded queue retention required")
    /** The earliest [backend] row due strictly after [now] (a retry or a lease), or null. */
    suspend fun nextDueAt(backend: Int, now: Long): Long? =
        throw UnsupportedOperationException("Indexed due times required")
    /** Wakes the push workers share with this store's writers. */
    val wakes: WakeSource get() = throw UnsupportedOperationException("Durable push queue requires wakes")
    /** Daily retention and expiry; null when the store keeps no retained rows. */
    val cleanup: DailyCleanup? get() = null
    suspend fun savePush(push: ServerPush)
    suspend fun getPendingPushes(): List<ServerPush>
    suspend fun clearPush(pushId: ServerPushId)
    suspend fun enqueue(push: ServerPush, stableIdentity: Boolean, maxPendingPerSession: Int = 1024): Boolean =
        throw UnsupportedOperationException("Durable push queue requires atomic enqueue and claims")
    suspend fun claim(backend: Int, owner: String, now: Long, limit: Int, leaseMs: Long = 30_000): List<PushClaim> =
        throw UnsupportedOperationException("Durable push queue requires atomic claims")
    suspend fun renew(claim: PushClaim, now: Long, leaseMs: Long = 30_000): Boolean =
        throw UnsupportedOperationException("Durable push queue requires leased completion")
    suspend fun finish(claim: PushClaim, parkedReason: String? = null, mutation: suspend () -> Unit = {}): Boolean =
        throw UnsupportedOperationException("Durable push queue requires leased completion")
    suspend fun retry(claim: PushClaim, nextAttempt: Int, retryAfter: Long): Boolean =
        throw UnsupportedOperationException("Durable push queue requires leased retries")
    suspend fun release(claim: PushClaim, retryAfter: Long): Boolean =
        throw UnsupportedOperationException("Durable push queue requires leased retries")
    suspend fun clearForSession(sessionId: ServerSessionId): Unit =
        throw UnsupportedOperationException("Durable push queue requires session cleanup")
}

/**
 * Durable push queue. Enqueues wake [WakeKind.PUSH] with the backend after commit; leases and
 * retries wake it with their due instant, so workers arm a timer rather than poll. Pending
 * pushes past [PushRetentionPolicy.retryWindowMs] and completions past their retention are
 * handled by [cleanup] in its daily slot.
 */
@Suppress("LongParameterList")
class PushQueueStoreImpl(private val database: Database, private val policy: PushRetentionPolicy = PushRetentionPolicy(),
    private val clock: () -> Long = System::currentTimeMillis, override val wakes: WakeSource = InProcessWakeSource(),
    cleanupSlot: CleanupSlot = CleanupSlot.DEFAULT,
): PushQueueStore, Store<ServerPush>(database, PushQueueStoreImplDefinitionV1) {
    override val supportsClaims = true
    override val cleanup = DailyCleanup("push_queue", cleanupSlot, clock, ::nextExpiryAt, { now -> maintainPage(now) })
    private suspend fun <T> tx(block: suspend () -> T): T = withCommitWakes { database.transaction(lock, block) }
    private suspend fun wake(backend: Int, dueAt: Long? = null) =
        wakes.wake(WakeKind.PUSH, DueWake.format(backend.toString(), dueAt))
    private suspend fun expires(at: Long, after: Long) {
        val expiry = if (at > Long.MAX_VALUE - after) Long.MAX_VALUE else at + after
        com.latenighthack.lockers.server.tools.afterCommit { cleanup.expiresAt(expiry) }
    }
    private val pushIdKey = PushQueueStoreImplDefinitionV1.pushIdKey
    private class WorkStore(database: Database) : Store<ServerPushWork>(database, PushWorkDefinitionV3) {
        suspend fun find(query: StoreRelation) = get(query)
        private class Retention(db: Database): Store<ServerPushWork>(db, PushRetentionDefinitionV3) {
            suspend fun put(row: ServerPushWork) = save(row)
            suspend fun remove(query: StoreRelation) = delete(query)
        }
        private val retention = Retention(database)
        suspend fun put(row: ServerPushWork) { save(row); retention.put(row) }
        suspend fun remove(query: StoreRelation) { delete(query); retention.remove(query) }
    }
    private val work = WorkStore(database)
    private var migrationAfter: LocalContinuation? = null
    @Volatile private var migrationDone = false
    private var retentionAfter: LocalContinuation? = null
    @Volatile private var retentionReady = false
    private val lock = "lockers.push-queue"

    private suspend fun metadata(push: ServerPush, stable: Boolean = false): ServerPushWork = ServerPushWork(
        pushId = requireNotNull(push.pushId).rawValue, sessionId = requireNotNull(push.sessionId).rawValue,
        backend = push.backend, payloadDigest = SHA256.digest(push.encodedPush), attempt = push.attempt,
        createdAt = clock().coerceAtLeast(1), deduplicated = stable, enqueuedAt = clock().coerceAtLeast(1),
        traceparent = producerTraceparent(),
    )
    private suspend fun find(id: ByteArray) = work.find(PushWorkDefinitionV3.id.eq(id))
    private fun active(current: ServerPushWork?, claim: PushClaim) = current != null && current.leaseOwner == claim.work.leaseOwner

    /** Admin retry explicitly resets a parked generation; ordinary gateway replay cannot do so. */
    override suspend fun savePush(push: ServerPush) = tx {
        val old = find(requireNotNull(push.pushId).rawValue)
        check(old == null || clock() - old.createdAt < policy.retryWindowMs) { "Expired push requires a new delivery identity" }
        if (old == null) check(database.count(PushWorkDefinitionV3.storeName,
            PushWorkDefinitionV3.id.query(1)) < policy.retainedGlobal) { "Push retained capacity exceeded" }
        save(push)
        val row = metadata(push, old?.deduplicated == true).copy(createdAt = old?.createdAt ?: clock().coerceAtLeast(1))
        work.put(row)
        expires(row.createdAt, policy.retryWindowMs)
        wake(push.backend)
    }

    override suspend fun enqueue(push: ServerPush, stableIdentity: Boolean, maxPendingPerSession: Int): Boolean {
        initialize()
        return tx {
        require(maxPendingPerSession > 0)
        val next = metadata(push, stableIdentity)
        val old = find(next.pushId)
        if (old != null) {
            require(old.payloadDigest.contentEquals(next.payloadDigest) && old.sessionId.contentEquals(next.sessionId) && old.backend == next.backend) { "Push delivery identity reused for different content" }
            return@tx false
        }
        // Completions past retention are removed by the daily cleanup, not on the write path.
        check(database.count(PushWorkDefinitionV3.storeName,
            PushWorkDefinitionV3.id.query(1)) < policy.retainedGlobal) { "Push retained capacity exceeded" }
        val prefix = pushSessionPrefix(next.sessionId)
        val count = database.count(PushWorkDefinitionV3.storeName,
            PushWorkDefinitionV3.pendingSession.query(1, lower = prefix, upper = prefix + ByteArray(128) { -1 }))
        check(count < maxPendingPerSession) { "Push queue session capacity exceeded" }
        save(push)
        work.put(next)
        expires(next.createdAt, policy.retryWindowMs)
        wake(next.backend)
        true
        }
    }

    override suspend fun getPendingPushes(): List<ServerPush> = getAll()
    override suspend fun clearPush(pushId: ServerPushId) = tx {
        delete(pushIdKey.eq(pushId.toByteArray()))
        work.remove(PushWorkDefinitionV3.id.eq(pushId.rawValue))
    }

    /** Backfill one bounded historical page. New enqueues always install their index atomically. */
    private suspend fun migratePage() {
        if (migrationDone) return
        val page = database.query(PushQueueStoreImplDefinitionV1.storeName, pushIdKey.query(128, after = migrationAfter))
        for (raw in page.records) {
            val push = if (raw is ServerPush) raw else ServerPush.fromByteArray(raw as ByteArray)
            val id = push.pushId ?: continue
            if (find(id.rawValue) == null && push.sessionId != null) work.put(metadata(push).copy(enqueuedAt =
                0, traceparent = ""))
        }
        migrationAfter = page.continuation
        migrationDone = migrationAfter == null
    }

    override suspend fun claim(backend: Int, owner: String, now: Long, limit: Int, leaseMs: Long): List<PushClaim> = tx {
        require(limit in 1..256 && leaseMs > 0)
        migratePage()
        val page = database.query(PushWorkDefinitionV3.storeName, PushWorkDefinitionV3.due.query(limit,
            lower = pushBackendTime(backend, 0), upper = pushBackendTime(backend, now)))
        val claimed = mutableListOf<PushClaim>()
        for (raw in page.records) {
            val row = if (raw is ServerPushWork) raw else ServerPushWork.fromByteArray(raw as ByteArray)
            val push = get(pushIdKey.eq(ServerPushId(row.pushId).toByteArray()))
            if (push == null) { work.remove(PushWorkDefinitionV3.id.eq(row.pushId)); continue }
            if (now - row.createdAt >= policy.retryWindowMs) { parkExpired(row, push, now); continue }
            val leased = row.copy(leaseOwner = "$owner:${java.util.UUID.randomUUID()}", leaseUntil = now + leaseMs)
            work.put(leased)
            claimed.add(PushClaim(push, leased))
        }
        // Other nodes arm a timer for these leases in case this one dies.
        if (claimed.isNotEmpty()) wake(backend, now + leaseMs)
        claimed
    }

    override suspend fun nextDueAt(backend: Int, now: Long): Long? {
        if (now >= Long.MAX_VALUE - 1) return null
        // Parked and completed rows sort at Long.MAX_VALUE and are never due.
        val range = PushWorkDefinitionV3.due.query(1, lower = pushBackendTime(backend, now + 1),
            upper = pushBackendTime(backend, Long.MAX_VALUE - 1))
        return database.query(PushWorkDefinitionV3.storeName, range).records.firstOrNull()
            ?.let(::decodeWork)?.let { maxOf(it.leaseUntil, it.retryAfter) }
    }

    override suspend fun renew(claim: PushClaim, now: Long, leaseMs: Long): Boolean = tx {
        val current = find(claim.work.pushId)
        if (!active(current, claim)) false else { work.put(current!!.copy(leaseUntil = now + leaseMs)); true }
    }
    override suspend fun finish(claim: PushClaim, parkedReason: String?, mutation: suspend () -> Unit): Boolean = tx {
        val current = find(claim.work.pushId)
        if (!active(current, claim)) return@tx false
        mutation()
        delete(pushIdKey.eq(ServerPushId(claim.work.pushId).toByteArray()))
        if (parkedReason != null) work.put(current!!.copy(leaseOwner = "", leaseUntil = 0, parkedReason = parkedReason, attempt = claim.push.attempt))
        else if (current!!.deduplicated) {
            val completedAt = clock().coerceAtLeast(1)
            work.put(current.copy(leaseOwner = "", leaseUntil = 0, completedAt = completedAt))
            expires(completedAt, policy.completedRetentionMs)
        }
        else work.remove(PushWorkDefinitionV3.id.eq(current.pushId))
        true
    }
    override suspend fun retry(claim: PushClaim, nextAttempt: Int, retryAfter: Long): Boolean = tx {
        val current = find(claim.work.pushId)
        if (!active(current, claim)) return@tx false
        save(claim.push.copy(attempt = nextAttempt))
        work.put(current!!.copy(leaseOwner = "", leaseUntil = 0, attempt = nextAttempt, retryAfter = retryAfter))
        wake(current.backend, retryAfter)
        true
    }
    override suspend fun release(claim: PushClaim, retryAfter: Long): Boolean = tx {
        val current = find(claim.work.pushId)
        if (!active(current, claim)) false else {
            val dueAt = maxOf(current!!.retryAfter, retryAfter)
            work.put(current.copy(leaseOwner = "", leaseUntil = 0, retryAfter = dueAt))
            wake(current.backend, dueAt)
            true
        }
    }
    private suspend fun initialize() {
        while (!migrationDone) database.transaction(lock) { migratePage() }
        while (!retentionReady) database.transaction(lock) {
            if (retentionReady) return@transaction
            val page = database.query(PushWorkDefinitionV3.storeName, PushWorkDefinitionV3.id.query(128,
                after = retentionAfter))
            page.records.forEach { raw ->
                val row = if (raw is ServerPushWork) raw else ServerPushWork.fromByteArray(raw as ByteArray)
                find(row.pushId)?.let { work.put(it) }
            }
            retentionAfter = page.continuation; retentionReady = retentionAfter == null
        }
    }
    override suspend fun <T> adminTransaction(block: suspend () -> T): T = database.transaction(lock, block)
    override suspend fun resolveParked(pushId: ServerPushId): Boolean = tx {
        val row = find(pushId.rawValue) ?: return@tx false
        if (row.parkedReason.isEmpty()) return@tx false
        val completedAt = clock().coerceAtLeast(1)
        work.put(row.copy(parkedReason = "", completedAt = completedAt, leaseOwner = "", leaseUntil = 0))
        expires(completedAt, policy.completedRetentionMs)
        true
    }
    override suspend fun snapshotsByBackend(): Map<Int, QueueSnapshot> {
        initialize()
        val schema = PushWorkDefinitionV3
        return database.transaction(setOf(schema.storeName), TransactionMode.READ_ONLY) {
            (0..3).associateWith { backend ->
                val lower = pushBackendTime(backend, 0)
                val upper = pushBackendTime(backend, Long.MAX_VALUE)
                val age = schema.backendAge.query(1, lower = lower, upper = upper)
                val oldest = query(schema.storeName, schema.backendAge.query(1, lower = pushBackendTime(backend,
                    1), upper = upper)).records.firstOrNull()
                    ?.let { if (it is ServerPushWork) it else ServerPushWork.fromByteArray(it as ByteArray) }
                val ready = schema.ready.query(1, lower = lower, upper = pushBackendTime(backend, clock()))
                val firstReady = query(schema.storeName, ready).records.firstOrNull()
                    ?.let { if (it is ServerPushWork) it else ServerPushWork.fromByteArray(it as ByteArray) }
                QueueSnapshot(count(schema.storeName, age),
                    count(schema.storeName, schema.backendAge.query(1, lower = lower, upper = lower)),
                        oldest?.enqueuedAt,
                    eligibleDepth = count(schema.storeName, ready),
                    eligibleAt = firstReady?.let { maxOf(it.enqueuedAt, it.retryAfter, it.leaseUntil).takeIf {
                        at -> at > 0 } })
            }
        }
    }
    override suspend fun pendingCounts(): Map<Int, Long> {
        initialize()
        return database.transaction(lock) { (0..3).associateWith {
            backend -> database.count(PushWorkDefinitionV3.storeName,
            PushWorkDefinitionV3.due.query(1, lower = pushBackendTime(backend, 0), upper =
                pushBackendTime(backend, Long.MAX_VALUE - 1))) } }
    }
    private suspend fun pruneCompleted(now: Long, limit: Int): Int {
        val rows = database.query(PushWorkDefinitionV3.storeName, PushWorkDefinitionV3.completed.query(limit,
            upper = OrderedKeyEncoding.long(now - policy.completedRetentionMs)))
        var removed = 0
        rows.records.forEach { raw ->
            val row = if (raw is ServerPushWork) raw else ServerPushWork.fromByteArray(raw as ByteArray)
            if (row.completedAt > 0 &&
                now - row.completedAt >= policy.completedRetentionMs) {
                work.remove(PushWorkDefinitionV3.id.eq(row.pushId)); removed++
            }
        }
        return removed
    }
    private fun decodeWork(raw: Any) =
        if (raw is ServerPushWork) raw else ServerPushWork.fromByteArray(raw as ByteArray)
    /** The earliest pending-push window expiry or completion retention expiry, or null. */
    suspend fun nextExpiryAt(): Long? {
        initialize()
        fun plus(at: Long, delta: Long) = if (at > Long.MAX_VALUE - delta) Long.MAX_VALUE else at + delta
        val pending = database.query(PushRetentionDefinitionV3.storeName, PushRetentionDefinitionV3.pendingCreated.query(1))
            .records.firstOrNull()?.let(::decodeWork)?.createdAt?.let { plus(it, policy.retryWindowMs) }
        val completed = database.query(PushWorkDefinitionV3.storeName, PushWorkDefinitionV3.completed.query(1,
            lower = OrderedKeyEncoding.long(1))).records.firstOrNull()?.let(::decodeWork)?.completedAt
            ?.let { plus(it, policy.completedRetentionMs) }
        return listOfNotNull(pending, completed).minOrNull()
    }
    private suspend fun parkExpired(row: ServerPushWork, push: ServerPush, now: Long) {
        val reason = "Automatic push retry window expired; reconciliation requires a fresh identity"
        PushDeadLetterStoreImpl(database).saveDeadLetter(ServerDeadLetter(pushId = push.pushId, sessionId = push.sessionId,
            backend = push.backend, encodedPush = push.encodedPush, attempts = push.attempt, reason = reason, deadLetteredAt = now))
        delete(pushIdKey.eq(requireNotNull(push.pushId).toByteArray()))
        work.put(row.copy(leaseOwner = "", leaseUntil = 0, parkedReason = reason))
    }
    /** Runs every cleanup page due at [now]. */
    override suspend fun maintain(now: Long) { cleanup.runOnce(now) }

    /**
     * One bounded cleanup page: prunes completions past retention and dead-letters pending pushes
     * past their retry window. Returns the larger of the two page counts (a short page ends the run).
     */
    suspend fun maintainPage(now: Long, limit: Int = DailyCleanup.PAGE_SIZE): Int {
        initialize()
        return database.transaction(lock) {
            val pruned = pruneCompleted(now, limit)
            var parked = 0
            val rows = database.query(PushRetentionDefinitionV3.storeName, PushRetentionDefinitionV3.pendingCreated.query(limit,
                upper = OrderedKeyEncoding.long(now - policy.retryWindowMs)))
            rows.records.forEach { raw ->
                val stale = if (raw is ServerPushWork) raw else ServerPushWork.fromByteArray(raw as ByteArray)
                val row = find(stale.pushId) ?: return@forEach
                if (row.completedAt != 0L || row.parkedReason.isNotEmpty() || row.leaseUntil > now) return@forEach
                val push = get(pushIdKey.eq(ServerPushId(row.pushId).toByteArray())) ?: return@forEach
                parkExpired(row, push, now); parked++
            }
            maxOf(pruned, parked)
        }
    }
    override suspend fun clearForSession(sessionId: ServerSessionId) {
        initialize()
        val prefix = pushSessionPrefix(sessionId.rawValue)
        while (true) {
            val deleted = database.transaction(lock) {
                val page = database.query(PushWorkDefinitionV3.storeName, PushWorkDefinitionV3.session.query(128,
                    lower = prefix, upper = prefix + ByteArray(128) { -1 }))
                for (raw in page.records) {
                    val row = if (raw is ServerPushWork) raw else ServerPushWork.fromByteArray(raw as ByteArray)
                    delete(pushIdKey.eq(ServerPushId(row.pushId).toByteArray()))
                    work.remove(PushWorkDefinitionV3.id.eq(row.pushId))
                }
                page.records.size
            }
            if (deleted == 0) break
        }
        PushDeadLetterStoreImpl(database).clearForSession(sessionId)
    }
}
