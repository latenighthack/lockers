package com.latenighthack.lockers.connector

import com.latenighthack.lockers.observability.*

import com.latenighthack.ktstore.*
import com.diamondedge.logging.KmLog
import com.diamondedge.logging.logging

import com.latenighthack.ktbuf.bytes.toBase64String
import com.latenighthack.ktbuf.net.RpcClient
import com.latenighthack.ktbuf.rpc.RetryLimitExceeded
import com.latenighthack.ktbuf.rpc.repeatWithBackoff
import com.latenighthack.ktcrypto.Secp256r1KeyPair
import com.latenighthack.ktcrypto.encode
import com.latenighthack.ktcrypto.SHA256
import com.latenighthack.ktcrypto.digest
import com.latenighthack.lockers.common.SessionSigning
import com.latenighthack.lockers.common.WatchChallengeSigning
import kotlinx.datetime.Clock
import com.latenighthack.lockers.connector.internal.longBytes
import com.latenighthack.lockers.session.v1.*
import kotlinx.coroutines.*
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.flow.*
import kotlinx.coroutines.sync.withLock
import kotlin.random.Random
import com.latenighthack.lockers.common.v1.*
import com.latenighthack.lockers.connector.internal.ConnectorEventJournal
import com.latenighthack.lockers.connector.internal.ConnectorJournalEntry
import com.latenighthack.lockers.connector.internal.encodeFrames
import com.latenighthack.lockers.connector.internal.OwnerReadAttestor
import com.latenighthack.lockers.connector.internal.ShardedRoomServiceRpc
import com.latenighthack.lockers.connector.internal.ShardedSessionServiceRpc
import com.latenighthack.lockers.connector.internal.signLowS
import com.latenighthack.lockers.connector.storage.v1.*
import com.latenighthack.lockers.room.v1.*

interface SessionStore {
    suspend fun receive(event: Event, accept: suspend () -> Boolean) {
        val ack = StoredAck(requireNotNull(event.roomId).rawValue, requireNotNull(event.eventId).rawValue)
        if (!hasReceived(ack)) { check(accept()); addAck(ack) }
    }
    fun eventsAfter(cursor: Long): Flow<ConnectorJournalEntry> = throw UnsupportedOperationException("Durable session event journal required")
    fun liveEvents(): Flow<ConnectorJournalEntry> = throw UnsupportedOperationException("Durable session event journal required")
    /** Events after [consumer]'s saved cursor; the store saves it as the collector handles them. */
    fun durableEvents(consumer: String): Flow<ConnectorJournalEntry> =
        throw UnsupportedOperationException("Durable session event journal required")

    suspend fun getSessionId(): SessionId?
    suspend fun updateSessionId(sessionId: SessionId?)

    suspend fun getNextSequenceBytes(): ByteArray?
    suspend fun updateNextSequenceBytes(rawBytes: ByteArray?)

    suspend fun hasReceived(ack: StoredAck): Boolean = getPendingAcks().any { it.roomIdRawValue.contentEquals(ack.roomIdRawValue) && it.eventIdRawValue.contentEquals(ack.eventIdRawValue) }
    fun pendingAckBatches(): Flow<List<StoredAck>> = flow { getPendingAcks().chunked(64).forEach { emit(it) } }
    suspend fun pruneEventsThrough(cursor: Long): Unit = throw UnsupportedOperationException("Application cursor retention required")
    /** Only prune confirmations older than the server's maximum replay horizon. Unknown legacy ages conservatively start retention when first maintained. */
    suspend fun pruneConfirmedAcksBefore(cutoffMillis: Long): Unit = throw UnsupportedOperationException("ACK age retention required")
    suspend fun getPendingAcks(): List<StoredAck>
    suspend fun addAcks(acks: List<StoredAck>) { acks.forEach { addAck(it) } }
    suspend fun addAck(ack: StoredAck)
    suspend fun clearAck(ack: StoredAck)
}

fun byteArrayIdentity(bytes: ByteArray): ByteArray {
    return bytes
}

class SessionStoreImpl(
    private val keyValueStore: KeyValueStore,
    private val database: Database,
    private val retentionPolicy: ConnectorRetentionPolicy = ConnectorRetentionPolicy(),
    /** Wall clock for acknowledgement confirmation ages. */
    private val clock: Clock = Clock.System,
) : Store<StoredAck>(database, SessionStoreImplDefinitionV2), SessionStore {
    /** The 0.1.22 constructor, kept for binary compatibility. */
    @Deprecated("Binary compatibility", level = DeprecationLevel.HIDDEN)
    constructor(keyValueStore: KeyValueStore, database: Database,
        retentionPolicy: ConnectorRetentionPolicy = ConnectorRetentionPolicy()) :
        this(keyValueStore, database, retentionPolicy, Clock.System)

    private val eventJournal = ConnectorEventJournal(database, retentionPolicy)
    private val ackAges = AckConfirmationAges(database)
    /** Ends this handle's journal readers; see [LockersClient.clearForAccountSwitch]. */
    internal fun retire() = eventJournal.retire()
    override suspend fun pruneEventsThrough(cursor: Long) = eventJournal.pruneThrough(cursor)
    override fun eventsAfter(cursor: Long) = eventJournal.after(cursor).filter { it.kind == 2 }
    override fun liveEvents() = eventJournal.live().filter { it.kind == 2 }
    override fun durableEvents(consumer: String) = eventJournal.durable(consumer, 2)
    override suspend fun receive(event: Event, accept: suspend () -> Boolean) {
        prepare()
        val ack = StoredAck(requireNotNull(event.roomId).rawValue, requireNotNull(event.eventId).rawValue)
        database.transaction("connector-accept") {
            if (!hasReceived(ack)) {
                check(accept()) { "Local event acceptance failed" }
                eventJournal.append(2, event.toByteArray(), encodeFrames(ack.roomIdRawValue, ack.eventIdRawValue))
                addAck(ack)
            }
        }
    }
    private val roomIdKey = SessionStoreImplDefinitionV2.roomIdKey
    private val eventIdKey = SessionStoreImplDefinitionV2.eventIdKey
    private val roomIdEventIdKey = SessionStoreImplDefinitionV2.roomIdEventIdKey

    companion object {
        private val SESSION_ID_KEY = "session_id"
        private val NEXT_SEQUENCE_KEY = "next_sequence_bytes"
    }

    override suspend fun getSessionId(): SessionId? = keyValueStore.get(SESSION_ID_KEY, SessionId.Companion::fromByteArray)
    override suspend fun updateSessionId(sessionId: SessionId?) = sessionId?.let {
        keyValueStore.save(SESSION_ID_KEY, sessionId, SessionId::toByteArray)
    } ?: keyValueStore.delete<SessionId>(SESSION_ID_KEY)

    override suspend fun getNextSequenceBytes(): ByteArray? = keyValueStore.get(NEXT_SEQUENCE_KEY, ::byteArrayIdentity)?.copyOf()
    override suspend fun updateNextSequenceBytes(rawBytes: ByteArray?) = rawBytes?.let {
        keyValueStore.save(NEXT_SEQUENCE_KEY, rawBytes.copyOf(), ::byteArrayIdentity)
    } ?: keyValueStore.delete<ByteArray>(NEXT_SEQUENCE_KEY)

    override fun pendingAckBatches(): Flow<List<StoredAck>> = flow {
        prepare()
        var continuation: LocalContinuation? = null
        do {
            val page = database.transaction(setOf(SessionStoreImplDefinitionV2.storeName), TransactionMode.READ_ONLY) {
                query(SessionStoreImplDefinitionV2.storeName, IndexedQuery(SessionStoreImplDefinitionV2.confirmed.key, 64,
                    lower = QueryBound(BoundStoreKey.IntegerKey(SessionStoreImplDefinitionV2.confirmed.name.value, 0)),
                    upper = QueryBound(BoundStoreKey.IntegerKey(SessionStoreImplDefinitionV2.confirmed.name.value, 0)), after = continuation))
            }
            val acks = page.records.map { if (it is StoredAck) StoredAck.fromByteArray(it.toByteArray()) else SessionStoreImplDefinitionV2.decode(it as ByteArray) }
            if (acks.isNotEmpty()) emit(acks)
            continuation = page.continuation
        } while (continuation != null)
    }
    override suspend fun getPendingAcks(): List<StoredAck> = pendingAckBatches().toList().flatten()
    override suspend fun hasReceived(ack: StoredAck): Boolean {
        val room = ack.roomIdRawValue.copyOf(); val event = ack.eventIdRawValue.copyOf()
        return get(roomIdEventIdKey.eq(listOf(BoundStoreKey.SerializedKey(roomIdKey.name.value, room),
            BoundStoreKey.SerializedKey(eventIdKey.name.value, event)))) != null
    }

    override suspend fun addAck(ack: StoredAck) {
        val ack = StoredAck.fromByteArray(ack.toByteArray())
        prepare(); database.transaction("connector-accept") {
            if (!hasReceived(ack) && database.count(SessionStoreImplDefinitionV2.storeName, IndexedQuery(SessionStoreImplDefinitionV2.confirmed.key, 1)) >= retentionPolicy.maxAcknowledgements)
                throw ConnectorRetentionExceededException("ACK deduplication store is full; prune confirmations beyond the server replay horizon")
            save(ack)
        }
    }
    override suspend fun addAcks(acks: List<StoredAck>) { acks.forEach { addAck(it) } }
    override suspend fun clearAck(ack: StoredAck) {
        val ack = StoredAck.fromByteArray(ack.toByteArray())
        prepare(); ackAges.prepare(); database.transaction("connector-accept") {
            val original = get(roomIdEventIdKey.eq(listOf(BoundStoreKey.SerializedKey(roomIdKey.name.value, ack.roomIdRawValue), BoundStoreKey.SerializedKey(eventIdKey.name.value, ack.eventIdRawValue))))
            if (original != null && !original.confirmed) {
                save(original.copy(confirmed = true))
                val confirmedAt = longBytes(clock.now().toEpochMilliseconds())
                ackAges.put(AckConfirmationAge(ack.roomIdRawValue, ack.eventIdRawValue, confirmedAt))
            }
        }
    }
    override suspend fun pruneConfirmedAcksBefore(cutoffMillis: Long) {
        require(cutoffMillis >= 0); prepare(); ackAges.prepare()
        // Unknown legacy confirmation ages begin a conservative retention clock when first maintained.
        val observedAt = longBytes(clock.now().toEpochMilliseconds())
        var continuation: LocalContinuation? = null
        do {
            val page = database.transaction("connector-accept") {
                val page = database.query(SessionStoreImplDefinitionV2.storeName, IndexedQuery(SessionStoreImplDefinitionV2.confirmed.key, 64,
                    lower = QueryBound(BoundStoreKey.IntegerKey(SessionStoreImplDefinitionV2.confirmed.name.value, 1)),
                    upper = QueryBound(BoundStoreKey.IntegerKey(SessionStoreImplDefinitionV2.confirmed.name.value, 1)), after = continuation))
                for (row in page.records) {
                    val ack = if (row is StoredAck) row else SessionStoreImplDefinitionV2.decode(row as ByteArray)
                    ackAges.markIfMissing(AckConfirmationAge(ack.roomIdRawValue, ack.eventIdRawValue, observedAt))
                }
                page
            }
            continuation = page.continuation
        } while (continuation != null)
        while (true) {
            val removed = database.transaction("connector-accept") {
                val page = database.query(AckConfirmationAgeDefinitionV1.storeName, IndexedQuery(AckConfirmationAgeDefinitionV1.at.key, 64,
                    upper = QueryBound(BoundStoreKey.SerializedKey(AckConfirmationAgeDefinitionV1.at.name.value, com.latenighthack.lockers.connector.internal.longBytes(cutoffMillis)), false)))
                for (row in page.records) {
                    val age = if (row is AckConfirmationAge) row else AckConfirmationAgeDefinitionV1.decode(row as ByteArray)
                    val identity = roomIdEventIdKey.eq(listOf(BoundStoreKey.SerializedKey(roomIdKey.name.value, age.room), BoundStoreKey.SerializedKey(eventIdKey.name.value, age.event)))
                    if (get(identity)?.confirmed == true) delete(identity)
                    ackAges.remove(AckConfirmationAgeDefinitionV1.identity.eq(listOf(BoundStoreKey.SerializedKey(AckConfirmationAgeDefinitionV1.room.name.value, age.room), BoundStoreKey.SerializedKey(AckConfirmationAgeDefinitionV1.event.name.value, age.event))))
                }
                page.records.size
            }
            if (removed < 64) return
        }
    }

}

/** Optional identity lifecycle signal; existing authentication key sources retain their ABI. */
interface AuthenticationSessionGeneration {
    /** Advances when the authentication identity is revoked. The stream cancels the old
     * connection and discards its persisted session before waiting for the replacement key. */
    val sessionGeneration: Flow<Long>
}

interface AuthenticationKeySource {
    suspend fun getSessionKeyPair(): Secp256r1KeyPair
    suspend fun hasSessionKeyPair(): Boolean
    suspend fun generateSessionKeyPair()
    suspend fun revokeKeys()
}

class SubscriptionCapacityException : IllegalStateException("Subscription intent capacity exceeded; remove an intent or increase the finite configured limit")

interface SubscriptionStore {
    val maxSubscriptions: Int get() = 1_024
    suspend fun restoreIntent(room: RoomId): SubscriptionIntentRevision? = throw UnsupportedOperationException("Atomic durable subscription restoration required")
    suspend fun confirmIntent(room: RoomId, revision: Long, subscribed: Boolean): Boolean = throw UnsupportedOperationException("Atomic durable subscription confirmation required")
    suspend fun ensureIntentRevision(room: RoomId, subscribed: Boolean): Long = throw UnsupportedOperationException("Durable subscription intent revisions required")
    suspend fun commitIntent(room: RoomId, subscribed: Boolean, expectedRevision: Long? = null, minimumRevision: Long = 0): Long = throw UnsupportedOperationException("Durable subscription intent revisions required")
    suspend fun intentRevision(room: RoomId): SubscriptionIntentRevision? = throw UnsupportedOperationException("Durable subscription intent revisions required")
    suspend fun getAllSubscriptions(): List<StoredSubscription>
    suspend fun updateSubscription(subscription: StoredSubscription)
    suspend fun getSubscription(roomId: RoomId): StoredSubscription?
    suspend fun deleteSubscription(roomId: RoomId)
}

class SubscriptionStoreImpl(private val database: Database, private val retentionPolicy: ConnectorRetentionPolicy = ConnectorRetentionPolicy()) : SubscriptionStore, Store<StoredSubscription>(database, SubscriptionStoreImplDefinitionV1) {
    override val maxSubscriptions: Int get() = retentionPolicy.maxSubscriptions
    private val roomIdKey = SubscriptionStoreImplDefinitionV1.roomIdKey
    private val revisions = SubscriptionIntentRevisions(database, retentionPolicy.maxSubscriptionHistories)
    override suspend fun intentRevision(room: RoomId): SubscriptionIntentRevision? {
        val room = room.canonical(); prepare(); revisions.prepare(); return revisions.find(room.rawValue)
    }
    override suspend fun restoreIntent(room: RoomId): SubscriptionIntentRevision? {
        val room = room.canonical(); prepare(); revisions.prepare()
        return database.transaction("connector-subscriptions") {
            val row = getSubscription(room) ?: return@transaction null
            revisions.find(room.rawValue) ?: SubscriptionIntentRevision(room.rawValue, 1, !row.isPendingRemove).also { revisions.put(it) }
        }
    }
    override suspend fun confirmIntent(room: RoomId, revision: Long, subscribed: Boolean): Boolean {
        val room = room.canonical(); require(revision > 0); prepare(); revisions.prepare()
        return database.transaction("connector-subscriptions") {
            val current = revisions.find(room.rawValue)
            if (current == null || current.revision != revision || current.subscribed != subscribed) return@transaction false
            if (subscribed) {
                val row = getSubscription(room)
                updateSubscription(row?.copy(isPendingAdd = false, isPendingRemove = false) ?: StoredSubscription(roomIdRawValue = room.rawValue))
            } else deleteSubscription(room)
            true
        }
    }
    override suspend fun ensureIntentRevision(room: RoomId, subscribed: Boolean): Long {
        val room = room.canonical(); prepare(); revisions.prepare()
        return database.transaction("connector-subscriptions") {
            val current = revisions.find(room.rawValue)
            if (current != null) {
                if (current.subscribed != subscribed) throw SubscriptionRevisionConflictException(current.revision)
                current.revision
            } else 1L.also { revisions.put(SubscriptionIntentRevision(room.rawValue, it, subscribed)) }
        }
    }
    override suspend fun commitIntent(room: RoomId, subscribed: Boolean, expectedRevision: Long?, minimumRevision: Long): Long {
        val room = room.canonical(); require(minimumRevision >= 0); prepare(); revisions.prepare()
        return database.transaction("connector-subscriptions") {
            val current = revisions.find(room.rawValue)
            if (expectedRevision != null && (current?.revision != expectedRevision || current.subscribed != subscribed))
                throw SubscriptionRevisionConflictException(current?.revision ?: 0)
            val previous = maxOf(current?.revision ?: 0, minimumRevision)
            if (previous == Long.MAX_VALUE) throw SubscriptionHistoryCapacityException()
            val next = previous + 1
            val original = getSubscription(room)
            updateSubscription(original?.copy(roomIdRawValue = room.rawValue, isPendingAdd = subscribed, isPendingRemove = !subscribed)
                ?: StoredSubscription(roomIdRawValue = room.rawValue, isPendingAdd = subscribed, isPendingRemove = !subscribed))
            revisions.put(SubscriptionIntentRevision(room.rawValue, next, subscribed))
            next
        }
    }

    override suspend fun getAllSubscriptions(): List<StoredSubscription> {
        prepare()
        val rows = database.query(SubscriptionStoreImplDefinitionV1.storeName, roomIdKey.query(maxSubscriptions + 1)).records
        if (rows.size > maxSubscriptions) throw SubscriptionCapacityException()
        return rows.map { StoredSubscription.fromByteArray(if (it is StoredSubscription) it.toByteArray() else it as ByteArray) }
    }

    override suspend fun updateSubscription(subscription: StoredSubscription) {
        val subscription = StoredSubscription.fromByteArray(subscription.toByteArray())
        prepare()
        require(subscription.roomIdRawValue.size in 1..128) { "Room identity must contain 1..128 bytes" }
        database.transaction("connector-subscriptions") {
            if (getSubscription(RoomId(subscription.roomIdRawValue)) == null &&
                database.count(SubscriptionStoreImplDefinitionV1.storeName, roomIdKey.query(1)) >= maxSubscriptions) throw SubscriptionCapacityException()
            save(subscription)
        }
    }

    override suspend fun getSubscription(roomId: RoomId): StoredSubscription? {
        val roomId = roomId.canonical(); prepare(); return get(roomIdKey.eq(roomId.rawValue))?.let { StoredSubscription.fromByteArray(it.toByteArray()) }
    }

    override suspend fun deleteSubscription(roomId: RoomId) {
        val roomId = roomId.canonical(); prepare()
        database.transaction("connector-subscriptions") { delete(roomIdKey.eq(roomId.rawValue)) }
    }
}

/** Occupied slots include canceled effects until their actual completion. Queued work is latest desired intent. */
data class SubscriptionWorkState(val occupiedEffects: Int = 0, val retiringEffects: Int = 0,
    val queuedRooms: Set<RoomId> = emptySet(), val maxEffects: Int = 0)

class SubscriptionController(
    private val rpcClient: RpcClient,
    private val subscriptionStore: SubscriptionStore,
    @Suppress("UNUSED_PARAMETER") sessionStore: SessionStore,
    sessionIdSource: Flow<SessionId?>,
    private val log: KmLog = logging(),
    private val telemetry: LockersTelemetry = LockersTelemetry.NONE,
    coroutineContext: kotlin.coroutines.CoroutineContext = Dispatchers.Default,
    private val connectionSource: StateFlow<StreamConnectionState>? = null,
    private val signRequest: (suspend (String, SessionId, ByteArray) -> SessionProof)? = null,
    supportsRevisions: (suspend () -> Boolean)? = null,
) {
    private val sessionIdSource = sessionIdSource.map { it?.canonical() }.distinctUntilChanged()
    private val controllerJob = SupervisorJob(coroutineContext[Job])
    private val controllerScope = CoroutineScope(coroutineContext + controllerJob)
    private val started = MutableStateFlow(false)
    /** Set by [Stream] when a [RoomReadAuthority] is configured. */
    internal var readAttestor: OwnerReadAttestor? = null
    private val roomService = ShardedRoomServiceRpc(rpcClient) { readAttestor }

    internal var hydrateSubscription: (suspend (RoomId, SessionId, Long) -> Unit)? = null
    internal var revisionSupport: (suspend () -> Boolean)? = supportsRevisions
    private val supportMutex = kotlinx.coroutines.sync.Mutex()
    private var supported = false
    private suspend fun requireRevisionSupport() = supportMutex.withLock {
        if (supported) return@withLock
        val available = revisionSupport?.invoke() ?: try {
            roomService.capabilities(CapabilitiesRequest()).subscriptionRevisions
        } catch (failure: com.latenighthack.ktbuf.net.RpcResponseException) {
            if (failure.code == com.latenighthack.ktbuf.proto.Codes.UNIMPLEMENTED) false else throw failure
        }
        if (!available) throw SubscriptionOrderingUnsupportedException()
        supported = true
    }

    // Persisted subscriptions describe intent, not confirmation for a particular session.
    // Serialize intent, session changes and acknowledgments so a late RPC cannot confirm
    // an obsolete session or overwrite a newer unsubscribe. RPCs still run per room.
    private sealed interface Change {
        data class Desired(val roomId: RoomId, val subscribed: Boolean, val applied: CompletableDeferred<Unit>) : Change
        data class Session(val sessionId: SessionId?) : Change
        data object Refresh : Change
        data class Finished(val generation: Long) : Change
        data class Confirmed(val roomId: RoomId, val sessionId: SessionId,
                             val generation: Long, val subscribed: Boolean, val revision: Long) : Change
        data class Stale(val roomId: RoomId, val sessionId: SessionId, val generation: Long, val revision: Long, val currentRevision: Long) : Change
        data class Failed(val roomId: RoomId, val sessionId: SessionId, val generation: Long, val cause: Throwable) : Change
    }

    private data class Confirmations(val sessionId: SessionId? = null, val rooms: Set<RoomId> = emptySet(), val failures: Map<RoomId, Throwable> = emptyMap())
    private val changes = kotlinx.coroutines.channels.Channel<Change>(64)
    private val confirmations = MutableStateFlow(Confirmations())
    private val closed = MutableStateFlow(false)
    private val controllerFailure = MutableStateFlow<Throwable?>(null)
    private val workState = MutableStateFlow(SubscriptionWorkState(maxEffects = subscriptionStore.maxSubscriptions.coerceIn(1, 100_000) * 2))
    val work: StateFlow<SubscriptionWorkState> = MappedStateFlow(workState) { snapshot ->
        snapshot.copy(queuedRooms = snapshot.queuedRooms.map { it.canonical() }.toSet())
    }
    /** Permanent room failures retain persisted intent until an explicit retry or new session. */
    val failures: StateFlow<Map<RoomId, Throwable>> = MappedStateFlow(confirmations) { state ->
        state.failures.mapKeys { (room, _) -> room.canonical() }
    }
    /** Storage/startup failures that prevent the reducer from running. */
    val failure: StateFlow<Throwable?> = controllerFailure.asStateFlow()
    init { controllerJob.invokeOnCompletion {
        workState.value = SubscriptionWorkState(maxEffects = workState.value.maxEffects)
        closed.value = true; changes.close(StreamClosedException())
    } }
    private val newSubscriptions = MutableSharedFlow<RoomId>(extraBufferCapacity = 64, onBufferOverflow = kotlinx.coroutines.channels.BufferOverflow.DROP_OLDEST)

    suspend fun resendSubscriptions() { changes.send(Change.Refresh) }

    suspend fun startWatchingSubscriptions() {
        controllerFailure.value?.let { throw it }
        check(controllerJob.isActive) { "SubscriptionController is closed" }
        if (!started.compareAndSet(false, true)) return
        val restored = try {
            val rows = subscriptionStore.getAllSubscriptions()
            if (rows.size > subscriptionStore.maxSubscriptions) throw SubscriptionCapacityException()
            // Row snapshots are discovery only. Re-read each membership and its current ledger
            // in one transaction; an opposite newer intent must never be inferred from old rows.
            rows.mapNotNull { subscriptionStore.restoreIntent(RoomId(it.roomIdRawValue)) }
        } catch (exhausted: RetryLimitExceeded) {
            currentCoroutineContext().ensureActive(); controllerFailure.value = exhausted; stop(); throw exhausted
        } catch (cancelled: CancellationException) { stop(); throw cancelled }
        catch (failure: Exception) { controllerFailure.value = retainedProtocolFailure(failure); stop(); throw failure }
        val desired = restored.associate { RoomId(it.room).canonical() to it.subscribed }.toMutableMap()
        val revisions = restored.associate { RoomId(it.room).canonical() to it.revision }.toMutableMap()
        controllerScope.launch {
            var sessionId: SessionId? = null
            var nextGeneration = 0L
            val generations = mutableMapOf<RoomId, Long>()
            data class Target(val room: RoomId, val session: SessionId, val generation: Long, val subscribed: Boolean, val revision: Long)
            val repairs = mutableMapOf<RoomId, Int>()
            val maxWork = subscriptionStore.maxSubscriptions.coerceIn(1, 100_000) * 2
            val jobs = mutableMapOf<Long, Pair<RoomId, Job>>() // Includes retiring canceled work until actual completion.
            val active = mutableMapOf<RoomId, Long>()
            val roomCounts = mutableMapOf<RoomId, Int>()
            val pending = mutableMapOf<RoomId, Target>() // Latest generation only, bounded by persisted intents.
            val completed = kotlinx.coroutines.channels.Channel<Long>(maxWork)

            fun launchTarget(target: Target) {
                val roomId = target.room; val subscribed = target.subscribed
                val generation = target.generation; val targetSession = target.session; val revision = target.revision
                val worker = controllerScope.launch(start = CoroutineStart.LAZY) {
                    try {
                        repeatWithBackoff(exceptionHandler = ::isRetryableProtocolFailure) {
                            requireRevisionSupport()
                            telemetry.observe(TelemetryOperation.CONNECTOR_SUBSCRIBE) {
                                val hydrate = hydrateSubscription
                                if (subscribed && hydrate != null) hydrate(roomId, targetSession, revision)
                                else {
                                    val unsigned = SubscriptionRequest {
                                        this.sessionId = targetSession; this.roomId = roomId; intentRevision = revision
                                        if (subscribed) kind.subscribe { } else kind.unsubscribe { }
                                    }
                                    val signed = unsigned.copy(proof = signRequest?.invoke(SessionSigning.SUBSCRIPTION, targetSession, unsigned.toByteArray()))
                                    val response = roomService.subscription(signed)
                                    if (response.result is SubscriptionResponse.Result.STALE_INTENT) throw SubscriptionIntentStaleException(response.currentRevision)
                                    require(response.result !is SubscriptionResponse.Result.INVALID_DATA) { "Subscription has invalid stored data; owner repair required" }
                                    check(response.result.isOk()) { "subscription rejected: ${response.result}" }
                                    require(response.currentRevision == revision) { "Subscription success did not echo the requested intent revision" }
                                }
                            }
                        }
                        currentCoroutineContext().ensureActive()
                        changes.send(Change.Confirmed(roomId, targetSession, generation, subscribed, revision))
                    } catch (stale: SubscriptionIntentStaleException) {
                        currentCoroutineContext().ensureActive()
                        changes.send(Change.Stale(roomId, targetSession, generation, revision, stale.currentRevision))
                    } catch (exhausted: RetryLimitExceeded) {
                        currentCoroutineContext().ensureActive()
                        changes.send(Change.Failed(roomId, targetSession, generation, exhausted))
                    } catch (cancelled: CancellationException) { throw cancelled }
                    catch (failure: Exception) {
                        currentCoroutineContext().ensureActive()
                        changes.send(Change.Failed(roomId, targetSession, generation, retainedProtocolFailure(failure)))
                    }
                }
                jobs[generation] = roomId to worker
                roomCounts[roomId] = (roomCounts[roomId] ?: 0) + 1
                active[roomId] = generation
                worker.invokeOnCompletion {
                    // One notification per still-accounted worker fits the dedicated bounded channel.
                    // Never share the user-command queue: a full command queue cannot lose slot release.
                    completed.trySend(generation)
                }
                worker.start()
            }
            fun publishWork() { workState.value = SubscriptionWorkState(jobs.size, jobs.size - active.size, pending.keys.toSet(), maxWork) }
            fun drain() {
                if (jobs.size >= maxWork) { publishWork(); return }
                for (room in pending.keys.toList()) {
                    if (jobs.size >= maxWork) break
                    if ((roomCounts[room] ?: 0) >= 2) continue
                    val target = pending.remove(room) ?: continue
                    if (desired[room] != target.subscribed || sessionId != target.session || generations[room] != target.generation) continue
                    launchTarget(target)
                }
                publishWork()
            }
            fun cancelActive(room: RoomId) { active.remove(room)?.let { jobs[it]?.second?.cancel() } }
            fun reconcile(roomId: RoomId, subscribed: Boolean, launch: Boolean = true) {
                cancelActive(roomId)
                check(nextGeneration < Long.MAX_VALUE) { "Subscription generation exhausted" }
                val generation = ++nextGeneration
                generations[roomId] = generation
                val targetSession = sessionId
                if (targetSession == null) pending.remove(roomId)
                else pending[roomId] = Target(roomId, targetSession, generation, subscribed, requireNotNull(revisions[roomId]))
                if (launch) drain()
            }

            try {
                while (currentCoroutineContext().isActive) {
                    val change = select<Change> {
                        completed.onReceive { Change.Finished(it) }
                        changes.onReceive { it }
                    }
                    try {
                        when (change) {
                            is Change.Desired -> {
                                if (desired[change.roomId] == change.subscribed && change.roomId !in confirmations.value.failures) {
                                    change.applied.complete(Unit); continue
                                }
                                // Durable intent precedes reducer changes; a storage rejection cannot erase the previous intent.
                                if (change.roomId !in desired && desired.size >= subscriptionStore.maxSubscriptions) throw SubscriptionCapacityException()
                                val revision = subscriptionStore.commitIntent(change.roomId, change.subscribed)
                                revisions[change.roomId] = revision; repairs.remove(change.roomId)
                                desired[change.roomId] = change.subscribed
                                confirmations.update { it.copy(rooms = it.rooms - change.roomId, failures = it.failures - change.roomId) }
                                reconcile(change.roomId, change.subscribed)
                                change.applied.complete(Unit)
                            }
                            is Change.Session, Change.Refresh -> {
                                if (change is Change.Session) {
                                    if (sessionId == change.sessionId) continue
                                    sessionId = change.sessionId
                                }
                                confirmations.value = Confirmations(sessionId); repairs.clear()
                                jobs.values.forEach { it.second.cancel() }; active.clear(); pending.clear()
                                desired.forEach { (room, subscribed) -> reconcile(room, subscribed, launch = false) }
                                drain()
                            }
                            is Change.Confirmed -> {
                                if (change.sessionId != sessionId || generations[change.roomId] != change.generation) continue
                                if (!subscriptionStore.confirmIntent(change.roomId, change.revision, change.subscribed))
                                    throw SubscriptionRevisionConflictException(subscriptionStore.intentRevision(change.roomId)?.revision ?: 0)
                                active.remove(change.roomId)
                                if (change.subscribed) {
                                    confirmations.update { it.copy(rooms = it.rooms + change.roomId, failures = it.failures - change.roomId) }
                                    newSubscriptions.tryEmit(change.roomId)
                                } else {
                                    desired.remove(change.roomId); generations.remove(change.roomId); pending.remove(change.roomId); revisions.remove(change.roomId); repairs.remove(change.roomId)
                                    confirmations.update { it.copy(failures = it.failures - change.roomId) }
                                }
                            }
                            is Change.Failed -> {
                                if (change.sessionId != sessionId || generations[change.roomId] != change.generation) continue
                                active.remove(change.roomId); pending.remove(change.roomId)
                                confirmations.update { it.copy(failures = it.failures + (change.roomId to change.cause)) }
                            }
                            is Change.Stale -> {
                                if (change.sessionId != sessionId || generations[change.roomId] != change.generation || revisions[change.roomId] != change.revision) continue
                                val subscribed = desired[change.roomId] ?: continue
                                val attempted = (repairs[change.roomId] ?: 0) + 1; repairs[change.roomId] = attempted
                                if (attempted > 3 || change.currentRevision < change.revision) throw SubscriptionRevisionConflictException(change.currentRevision)
                                revisions[change.roomId] = subscriptionStore.commitIntent(change.roomId, subscribed, change.revision, change.currentRevision)
                                confirmations.update { it.copy(rooms = it.rooms - change.roomId, failures = it.failures - change.roomId) }
                                reconcile(change.roomId, subscribed)
                            }
                            is Change.Finished -> {
                                val retired = jobs.remove(change.generation)
                                if (retired != null) {
                                    if (active[retired.first] == change.generation) active.remove(retired.first)
                                    val count = (roomCounts[retired.first] ?: 1) - 1
                                    if (count == 0) roomCounts.remove(retired.first) else roomCounts[retired.first] = count
                                }
                                drain()
                            }
                        }
                        publishWork()
                    } catch (failure: Exception) {
                        if (failure is CancellationException && failure !is RetryLimitExceeded) {
                            (change as? Change.Desired)?.applied?.completeExceptionally(failure)
                            throw failure
                        }
                        currentCoroutineContext().ensureActive()
                        val room = when (change) {
                            is Change.Desired -> change.roomId.also { change.applied.completeExceptionally(failure) }
                            is Change.Confirmed -> change.roomId
                            is Change.Failed -> change.roomId
                            is Change.Stale -> change.roomId
                            else -> null
                        }
                        if (room != null) {
                            cancelActive(room); pending.remove(room); publishWork()
                            // Do not retain failed new-room requests outside the bounded persisted intent set.
                            if (room in desired) confirmations.update { it.copy(failures = it.failures + (room to retainedProtocolFailure(failure))) }
                        } else { controllerFailure.value = retainedProtocolFailure(failure); stop(); return@launch }
                    }
                }
            } catch (cancelled: CancellationException) { throw cancelled }
            catch (failure: Exception) { controllerFailure.value = retainedProtocolFailure(failure); stop() }
            finally { completed.close(); jobs.values.forEach { it.second.cancel() } }
        }
        controllerScope.launch {
            try { sessionIdSource.distinctUntilChanged().collect { changes.send(Change.Session(it)) } }
            catch (cancelled: CancellationException) { throw cancelled }
            catch (failure: Exception) { controllerFailure.value = retainedProtocolFailure(failure); stop() }
        }
    }

    suspend fun awaitSubscription(roomId: RoomId) {
        val roomId = roomId.canonical()
        combine(sessionIdSource, confirmations, closed, connectionSource ?: MutableStateFlow<StreamConnectionState>(StreamConnectionState.Connecting), controllerFailure) { session, confirmed, isClosed, state, failure ->
            failure?.let { throw it }
            when (state) {
                is StreamConnectionState.Failed -> throw StreamFailedException(state.error)
                is StreamConnectionState.Closed -> throw StreamClosedException()
                else -> if (isClosed) throw StreamClosedException()
            }
            if (session == confirmed.sessionId) confirmed.failures[roomId]?.let { throw it }
            session != null && session == confirmed.sessionId && roomId in confirmed.rooms
        }.first { it }
    }

    fun watchNewSubscriptions(): Flow<RoomId> = newSubscriptions.map { it.canonical() }
    private suspend fun desired(room: RoomId, subscribed: Boolean) {
        require(room.rawValue.size in 1..128) { "Room identity must contain 1..128 bytes" }
        startWatchingSubscriptions()
        val applied = CompletableDeferred<Unit>()
        val completion = controllerJob.invokeOnCompletion { applied.completeExceptionally(controllerFailure.value ?: StreamClosedException()) }
        try { changes.send(Change.Desired(room.canonical(), subscribed, applied)); applied.await() }
        finally { completion.dispose() }
    }
    suspend fun ensureSubscribedRevision(roomId: RoomId): Long {
        val room = roomId.canonical(); desired(room, true)
        return requireNotNull(subscriptionStore.intentRevision(room)?.takeIf { it.subscribed }).revision
    }
    suspend fun subscribe(roomId: RoomId) = desired(roomId, true)
    suspend fun unsubscribe(roomId: RoomId) = desired(roomId, false)
    suspend fun closeAndJoin() { stop(); controllerJob.join() }
    fun stop() {
        workState.update { it.copy(retiringEffects = it.occupiedEffects, queuedRooms = emptySet()) }
        controllerJob.cancel(); changes.close()
    }
    /** After close: drop observable per-room outcomes so no previous account's rooms remain visible. */
    internal fun forget() {
        confirmations.value = Confirmations(); controllerFailure.value = null
        workState.value = SubscriptionWorkState(maxEffects = workState.value.maxEffects)
    }

}

/**
 * A terminal, non-retryable session-open failure. When one occurs the stream
 * stops reconnecting and surfaces the reason via [Stream.fatalError] so the app
 * can react (e.g. regenerate keys or prompt for an upgrade).
 */
sealed class StreamFatalError(val reason: String) {
    object NamespaceExhausted : StreamFatalError("session identity history is exhausted; trusted namespace maintenance is required")
    object InvalidRequest : StreamFatalError("session open request was rejected by the server")
    object InvalidPublicKey : StreamFatalError("session public key was rejected by the server")
    object InvalidSessionId : StreamFatalError("session id was rejected by the server")
    object UpgradeRequired : StreamFatalError("client version is no longer supported; upgrade required")
    object TransportExhausted : StreamFatalError("transport retries exhausted")
    class ProtocolRejected(val cause: Throwable) : StreamFatalError("session protocol was rejected: ${cause.message}")
}

private class FatalStreamException(val error: StreamFatalError) : CancellationException(error.reason)

private class RetryableStreamException(message: String) : Exception(message)

/**
 * Signs DestroySession for [session] with [keySource]'s current session key and sends it. Returns
 * whether the server confirmed. Servers also confirm a fresh proof for a session they already
 * destroyed, so a retry after a lost reply reports the committed destruction.
 */
private const val DESTROY_NONCE_BYTES = 32
private const val SESSION_SIGNING_VERSION = 2

internal suspend fun sendSignedDestroy(
    sessionService: ShardedSessionServiceRpc, keySource: AuthenticationKeySource, session: SessionId, clock: Clock,
): Boolean {
    val unsigned = DestroySessionRequest(sessionId = session.canonical())
    val key = keySource.getSessionKeyPair()
    val nonce = Random.nextBytes(DESTROY_NONCE_BYTES)
    val issued = clock.now().toEpochMilliseconds()
    val digest = SHA256.digest(unsigned.toByteArray())
    val context = SessionSigning.context(SessionSigning.DESTROY, session.canonical(), digest, issued, nonce)
    val signature = Signature(publicKey = Secp256R1Key.PublicKey(key.publicKey.encode()),
        signature = key.privateKey.signLowS(context), signingVersion = SESSION_SIGNING_VERSION)
    val proof = SessionProof(issuedAtMs = issued, nonce = nonce, signature = signature)
    return sessionService.destroySession(unsigned.copy(proof = proof)).result.isOk()
}

// Optional observation complements the existing client configuration.
@Suppress("LongParameterList")
class Stream(
    private val rpcClient: RpcClient,
    private val keySource: AuthenticationKeySource,
    private val sessionStore: SessionStore,
    private val subscriptionStore: SubscriptionStore,
    private val appVersion: Version,
    private val telemetry: LockersTelemetry = LockersTelemetry.NONE,
    coroutineContext: kotlin.coroutines.CoroutineContext = Dispatchers.Default,
    private val heartbeatIntervalMillis: Long = PING_TIMEOUT,
    private val heartbeatTimeoutMillis: Long = 2 * PING_TIMEOUT,
    private val observer: SyncObserver = SyncObserver.NONE,
    /** Optional owner-read hook (owner-only access policies); null leaves every request unchanged. */
    readAuthority: RoomReadAuthority? = null,
    /** Wall clock for session proof `issued_at_ms`; inject one that matches a test server's clock. */
    private val clock: Clock = Clock.System,
) {
    /** The 0.1.22 constructor, kept for binary compatibility. */
    @Deprecated("Binary compatibility", level = DeprecationLevel.HIDDEN)
    constructor(
        rpcClient: RpcClient,
        keySource: AuthenticationKeySource,
        sessionStore: SessionStore,
        subscriptionStore: SubscriptionStore,
        appVersion: Version,
        telemetry: LockersTelemetry = LockersTelemetry.NONE,
        coroutineContext: kotlin.coroutines.CoroutineContext = Dispatchers.Default,
        heartbeatIntervalMillis: Long = PING_TIMEOUT,
        heartbeatTimeoutMillis: Long = 2 * PING_TIMEOUT,
        observer: SyncObserver = SyncObserver.NONE,
    ) : this(rpcClient, keySource, sessionStore, subscriptionStore, appVersion, telemetry, coroutineContext,
        heartbeatIntervalMillis, heartbeatTimeoutMillis, observer, null, Clock.System)

    init { require(heartbeatIntervalMillis > 0 && heartbeatTimeoutMillis > heartbeatIntervalMillis) }
    private val log: KmLog = logging()
    companion object {
        val PING_TIMEOUT = 60_000L
        val RECONNECT_DELAY_MILLIS = 1_000L

        // Consecutive INVALID_SEQUENCE opens tolerated before abandoning the session and
        // re-creating. Re-creating orphans the old session's queued events, so it is a last
        // resort — but a permanent lockout is worse.
        const val INVALID_SEQUENCE_WIPE_THRESHOLD = 3
    }

    // Consecutive INVALID_SEQUENCE count across reconnects; reset by a successful open.
    private var invalidSequenceStreak = 0

    // WatchSession Open challenge negotiation (see WatchChallengeSigning). Read from Capabilities
    // before the first signed Open and re-read after an INVALID_SEQUENCE. Servers without the
    // field (the Kotlin server) report 0 and get the raw challenge signature they verify.
    private val challengeMutex = kotlinx.coroutines.sync.Mutex()
    private var challengeVersion: Int? = null
    private val capabilitiesService = ShardedRoomServiceRpc(rpcClient) { null }
    /** Test seam: replaces the Capabilities lookup for the challenge version. */
    internal var watchChallengeVersionSource: (suspend () -> Int)? = null

    /**
     * The negotiated challenge version (0 = raw, 1 = domain-prefixed); cached until
     * [forgetWatchChallengeVersion]. A server without Capabilities (UNIMPLEMENTED / NOT_FOUND) is
     * cached as raw. Any other lookup failure signs raw for this attempt only, uncached: the open
     * then behaves exactly as before negotiation existed, and a Go server's INVALID_SEQUENCE
     * makes the next attempt ask again.
     */
    internal suspend fun watchChallengeVersion(): Int = challengeMutex.withLock {
        challengeVersion?.let { return@withLock it }
        val negotiated: Int? = try {
            watchChallengeVersionSource?.invoke()
                ?: capabilitiesService.capabilities(CapabilitiesRequest()).watchChallengeVersion
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (failure: com.latenighthack.ktbuf.net.RpcResponseException) {
            val absent = failure.code == com.latenighthack.ktbuf.proto.Codes.UNIMPLEMENTED ||
                failure.code == com.latenighthack.ktbuf.proto.Codes.NOT_FOUND
            if (absent) WatchChallengeSigning.RAW else null
        } catch (@Suppress("TooGenericExceptionCaught") failure: Exception) {
            log.warn { "Challenge version lookup failed (${failure::class.simpleName}); signing raw" }
            null
        }
        negotiated?.also { challengeVersion = it } ?: WatchChallengeSigning.RAW
    }

    private suspend fun forgetWatchChallengeVersion() = challengeMutex.withLock { challengeVersion = null }

    private val streamJob = SupervisorJob(coroutineContext[Job])
    private val streamScope = CoroutineScope(coroutineContext + streamJob)
    private val started = MutableStateFlow(false)
    private val connectionState = MutableStateFlow<StreamConnectionState>(StreamConnectionState.Connecting)
    private var connectionEpoch = 0L
    val connection: StateFlow<StreamConnectionState> = MappedStateFlow(connectionState) {
        if (it is StreamConnectionState.Connected) it.copy(sessionId = it.sessionId.canonical()) else it
    }
    private val sessionIdSource = MappedStateFlow(connectionState) { (it as? StreamConnectionState.Connected)?.sessionId?.canonical() }
    private val sessionService = ShardedSessionServiceRpc(rpcClient)

    // When routing through a [RoutingRpcClient], an EPOCH_STALE + redirect on session open is
    // recorded here so the reconnect re-targets the owning node. A plain client (monolith) never
    // sees EPOCH_STALE, so this stays a no-op.
    private val routing = rpcClient as? RoutingRpcClient
    /** Attaches owner attestations to reads and subscribes when a [RoomReadAuthority] is configured. */
    internal val readAttestor: OwnerReadAttestor? = readAuthority?.let { authority ->
        OwnerReadAttestor(authority, { sessionIdSource.value }, { awaitSessionId() }) {
                operation, session, unsigned, nonce ->
            signSessionRequest(operation, session, unsigned, nonce)
        }
    }
    private val subscriptionController = SubscriptionController(rpcClient, subscriptionStore, sessionStore,
        sessionIdSource, telemetry = telemetry, coroutineContext = streamScope.coroutineContext,
        connectionSource = connectionState,
        signRequest = { op, session, unsigned -> signSessionRequest(op, session, unsigned) },
    ).also { it.readAttestor = readAttestor }
    private val outgoingAcks = MutableSharedFlow<List<StoredAck>>()

    internal var hydrateSubscription: (suspend (RoomId, SessionId, Long) -> Unit)?
        get() = subscriptionController.hydrateSubscription
        set(value) { subscriptionController.hydrateSubscription = value }
    internal var acceptEvent: (suspend (Event) -> Boolean)? = null
    internal var acceptanceBoundary: (suspend (suspend () -> Unit) -> Unit)? = null
    /** Live events; use eventsAfter with a persisted application cursor for restart recovery. */
    val events: Flow<Event> get() = sessionStore.liveEvents().map { Event.fromByteArray(it.payload) }
    suspend fun pruneConfirmedAcksBefore(cutoffMillis: Long) = sessionStore.pruneConfirmedAcksBefore(cutoffMillis)
    fun eventsAfter(cursor: Long): Flow<AcceptedSessionEvent> = sessionStore.eventsAfter(cursor).map {
        AcceptedSessionEvent(it.cursor, Event.fromByteArray(it.payload))
    }
    /** Live events with their journal cursors. */
    val acceptedEvents: Flow<AcceptedSessionEvent> get() = sessionStore.liveEvents().map {
        AcceptedSessionEvent(it.cursor, Event.fromByteArray(it.payload))
    }
    /** Events after [consumer]'s saved cursor, which advances as the collector handles each one. */
    fun durableEvents(consumer: String): Flow<AcceptedSessionEvent> = sessionStore.durableEvents(consumer).map {
        AcceptedSessionEvent(it.cursor, Event.fromByteArray(it.payload))
    }

    val isConnected: StateFlow<Boolean> = MappedStateFlow(connectionState) { it is StreamConnectionState.Connected }
    private val fatalErrorState = MappedStateFlow(connectionState) { when (it) {
        is StreamConnectionState.Failed -> it.error
        is StreamConnectionState.Closed -> it.error
        else -> null
    } }
    val fatalError: StateFlow<StreamFatalError?> get() = fatalErrorState
    init { streamJob.invokeOnCompletion { transition(StreamConnectionState.Closed(fatalErrorState.value)) } }

    private fun transition(next: StreamConnectionState) {
        connectionState.update { previous ->
            if (previous is StreamConnectionState.Closed || (previous is StreamConnectionState.Failed && next !is StreamConnectionState.Closed)) previous else next
        }
    }
    suspend fun awaitConnected() {
        when (val state = connection.first { it is StreamConnectionState.Connected || it is StreamConnectionState.Failed || it is StreamConnectionState.Closed }) {
            is StreamConnectionState.Failed -> throw StreamFailedException(state.error)
            is StreamConnectionState.Closed -> throw StreamClosedException()
            else -> Unit
        }
    }

    /**
     * Suspends until a session is open and returns its id. Throws [StreamFailedException] or
     * [StreamClosedException] if the stream fails or closes first; honours caller cancellation.
     */
    internal suspend fun awaitSessionId(): SessionId =
        when (val state = connectionState.first { it is StreamConnectionState.Connected || it is StreamConnectionState.Failed || it is StreamConnectionState.Closed }) {
            is StreamConnectionState.Connected -> state.sessionId.canonical()
            is StreamConnectionState.Failed -> throw StreamFailedException(state.error)
            else -> throw StreamClosedException()
        }

    /** The current session id once the session has opened, else null. */
    val sessionId: StateFlow<SessionId?>
        get() = sessionIdSource

    /** The 0.1.22 signature, kept for binary compatibility. */
    @Deprecated("Binary compatibility", level = DeprecationLevel.HIDDEN)
    suspend fun signSessionRequest(operation: String, session: SessionId, unsignedRequest: ByteArray): SessionProof =
        signSessionRequest(operation, session, unsignedRequest, Random.nextBytes(32))

    /** Sign an unsigned unary request for the currently connected session incarnation. */
    suspend fun signSessionRequest(operation: String, session: SessionId, unsignedRequest: ByteArray,
                                   nonce: ByteArray = Random.nextBytes(32)): SessionProof {
        currentCoroutineContext().ensureActive()
        if (sessionId.value?.canonical() != session.canonical()) throw RetryableStreamException("Session changed before unary proof")
        val key = keySource.getSessionKeyPair()
        val issued = clock.now().toEpochMilliseconds()
        val context = SessionSigning.context(operation, session, SHA256.digest(unsignedRequest), issued, nonce)
        val signature = key.privateKey.signLowS(context)
        if (sessionId.value?.canonical() != session.canonical()) throw RetryableStreamException("Session changed while signing unary proof")
        return SessionProof(issuedAtMs = issued, nonce = nonce, signature = Signature(
            publicKey = Secp256R1Key.PublicKey(key.publicKey.encode()), signature = signature, signingVersion = 2))
    }

    private val revocationMutex = kotlinx.coroutines.sync.Mutex()

    /**
     * Signs and sends DestroySession for [session], which this stream no longer holds: an account
     * clear retried after its first attempt removed the persisted id. Returns whether the server confirmed.
     */
    internal suspend fun destroyRecordedSession(session: SessionId): Boolean =
        sendSignedDestroy(sessionService, keySource, session, clock)

    /** Terminal locally before sending revocation. An uncertain attempt retains its identity for explicit retry. */
    suspend fun destroySession() = revocationMutex.withLock {
        currentCoroutineContext().ensureActive()
        val session = (sessionId.value ?: sessionStore.getSessionId())?.canonical() ?: throw StreamClosedException()
        // Join reconnect and reconciliation before contacting the server. Otherwise its close frame
        // can create a replacement while the unary reply is delayed or lost.
        withContext(NonCancellable) { closeAndJoin() }
        currentCoroutineContext().ensureActive()
        check(sessionStore.getSessionId()?.canonical() == session) { "Session changed before revocation" }
        check(sendSignedDestroy(sessionService, keySource, session, clock)) { "Session revocation rejected" }
        withContext(NonCancellable) {
            sessionStore.updateNextSequenceBytes(null)
            sessionStore.updateSessionId(null)
        }
    }

    private suspend fun connect() {
        // Outer loop: a stream that ends WITHOUT throwing (server closed the socket cleanly —
        // LB idle timeout, deploy, session takeover) must reconnect too; previously only
        // exceptions retried and a clean close ended the stream permanently. Each pass restarts
        // repeatWithBackoff with a fresh budget, so TransportExhausted still fires on
        // *consecutive* transport failures.
        while (true) {
            repeatWithBackoff(exceptionHandler = ::isRetryableProtocolFailure) {
                transition(StreamConnectionState.Connecting)
                try { telemetry.observe(TelemetryOperation.CONNECTOR_RECONNECT) { connectInternal() } }
                catch (failure: Throwable) {
                    transition(StreamConnectionState.Retrying(failure.message?.take(2_048)))
                    throw failure
                }
                finally {
                    if (connectionState.value is StreamConnectionState.Connected) transition(StreamConnectionState.Retrying("Transport closed"))
                }
            }

            // Clean close: brief pause so a same-session takeover fight can't tight-loop.
            delay(RECONNECT_DELAY_MILLIS)
        }
    }

    private fun failFatally(error: StreamFatalError): Nothing {
        telemetry.safeRecord(TelemetryOperation.CONNECTOR_TERMINAL, TelemetryOutcome.REJECTED)
        telemetry.safeEvent(TelemetryEvent(TelemetryOperation.CONNECTOR_TERMINAL, TelemetryOutcome.REJECTED))
        transition(StreamConnectionState.Failed(error))
        throw FatalStreamException(error)
    }

    fun watchNewSubscriptions(): Flow<RoomId> {
        return subscriptionController.watchNewSubscriptions()
    }

    internal var subscriptionRevisionSupport: (suspend () -> Boolean)?
        get() = subscriptionController.revisionSupport
        set(value) { subscriptionController.revisionSupport = value }
    internal suspend fun ensureSubscribedRevision(room: RoomId): Long = subscriptionController.ensureSubscribedRevision(room)
    val subscriptionWork: StateFlow<SubscriptionWorkState> get() = subscriptionController.work
    val subscriptionFailures: StateFlow<Map<RoomId, Throwable>> get() = subscriptionController.failures
    val subscriptionFailure: StateFlow<Throwable?> get() = subscriptionController.failure

    suspend fun start() {
        check(streamJob.isActive) { "Stream is closed" }
        if (!started.compareAndSet(false, true)) return
        try { subscriptionController.startWatchingSubscriptions() }
        catch (failure: Throwable) { stop(); throw failure }

        streamScope.launch {
            // connect() throws on fatal errors and on retry exhaustion; either way the
            // outcome belongs in fatalError, not an uncaught scope crash
            try {
                var previousGeneration: Long? = null
                val generations = (keySource as? AuthenticationSessionGeneration)?.sessionGeneration ?: flowOf(0L)
                generations.distinctUntilChanged().collectLatest { generation ->
                    if (previousGeneration != null) {
                        transition(StreamConnectionState.Connecting)
                        sessionStore.updateNextSequenceBytes(null)
                        sessionStore.updateSessionId(null)
                    }
                    previousGeneration = generation
                    connect()
                }
            } catch (ignoredRecordedFatal: FatalStreamException) {
                // fatalErrorState already set by failFatally
            } catch (e: RetryLimitExceeded) {
                // Keep transport diagnostics observable without logging endpoint credentials or payloads.
                log.warn { "Transport retry budget exhausted (${e::class.simpleName})" }
                transition(StreamConnectionState.Failed(StreamFatalError.TransportExhausted))
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                telemetry.safeEvent(TelemetryEvent(TelemetryOperation.CONNECTOR_TERMINAL, TelemetryOutcome.ERROR))
                transition(StreamConnectionState.Failed(if (isRetryableProtocolFailure(e)) StreamFatalError.TransportExhausted else StreamFatalError.ProtocolRejected(e)))
            }
        }
    }

    private suspend fun connectInternal() = coroutineScope {
        val lastReceive = MutableStateFlow(kotlin.time.TimeSource.Monotonic.markNow())
        val watchdog = launch {
            while (true) {
                delay(heartbeatIntervalMillis)
                if (lastReceive.value.elapsedNow().inWholeMilliseconds >= heartbeatTimeoutMillis)
                    throw RetryableStreamException("Session receive deadline expired")
            }
        }
        try {
        val (currentSessionId, isNew) = (
            sessionStore.getSessionId()?.let { Pair(it.canonical(), false) } ?: Pair(SessionId(Random.nextBytes(32)), true)
        )
        val nextSequenceBytes = sessionStore.getNextSequenceBytes()
        val keyPair = keySource.getSessionKeyPair()
        val encodedPublicKey = keyPair.publicKey.encode()
        // Open signs the server's challenge in the form the server negotiated (Capabilities
        // watch_challenge_version): raw bytes for the Kotlin server, the domain-prefixed preimage
        // for the Go server. Create signs nothing.
        val nextSequenceSignature = if (isNew) null else nextSequenceBytes?.let { material ->
            val challenge = WatchChallengeSigning.challenge(watchChallengeVersion(), currentSessionId, material)
            keyPair.privateKey.signLowS(challenge)
        }

        sessionService
            .watchSession(flow {
                emit(WatchSessionRequest {
                    if (isNew) {
                        request.create {
                            sessionId = currentSessionId
                            publicKey { rawValue = encodedPublicKey }
                        }
                    } else {
                        request.open {
                            sessionId = currentSessionId
                            sequenceKeySignature {
                                publicKey { rawValue = encodedPublicKey }
                                signature = nextSequenceSignature ?: byteArrayOf()
                            }
                        }
                    }
                })

                emitAll(
                    merge(outgoingAcks.batchedAcks()
                        .onStart {
                            emitAll(sessionStore.pendingAckBatches())
                        }
                        .filter { it.isNotEmpty() }
                        .map { acksToSend ->
                            WatchSessionRequest {
                                request.ack {
                                    acks {
                                        for (ack in acksToSend) {
                                            addEventAck {
                                                roomId { rawValue = ack.roomIdRawValue }
                                                eventId { rawValue = ack.eventIdRawValue }
                                            }
                                        }
                                    }
                                }
                            }
                        }, flow {
                            while (true) {
                                delay(heartbeatIntervalMillis)
                                emit(WatchSessionRequest {
                                    request.ping { }
                                })
                            }
                        }
                    )
                )

                awaitCancellation()
            })
            .collect { response ->
                lastReceive.value = kotlin.time.TimeSource.Monotonic.markNow()
                when (val oneOf = response.response) {
                    is WatchSessionResponse.OneOfResponse.open -> {
                        val open = oneOf.getOpen()!!

                        when (open.result) {
                            is WatchSessionResponse.Open.Result.OK -> {
                                invalidSequenceStreak = 0
                                sessionStore.updateNextSequenceBytes(open.nextSequenceKey)
                                sessionStore.updateSessionId(currentSessionId)

                                telemetry.safeRecord(TelemetryOperation.CONNECTOR_OPEN, TelemetryOutcome.OK)
                                val tracing = kotlinx.coroutines.currentCoroutineContext()[TelemetryContext]
                                telemetry.safeEvent(TelemetryEvent(TelemetryOperation.CONNECTOR_OPEN, TelemetryOutcome.OK, tracing?.traceId, tracing?.spanId))
                                currentCoroutineContext().ensureActive()
                                transition(StreamConnectionState.Connected(currentSessionId, ++connectionEpoch))

                                observer.measure("replay") { processIncomingEvents(open.queuedEvents) }
                            }
                            is WatchSessionResponse.Open.Result.INVALID_SEQUENCE -> {
                                // Sequence desync (e.g. killed between the server's key rotation and
                                // our persist). The server returns the material to re-sign; persist
                                // it and reconnect. NEVER store an empty key — doing so poisons every
                                // future open (we would sign empty bytes forever).
                                invalidSequenceStreak += 1
                                // The server may have changed challenge version (upgrade, or a
                                // different build behind the same endpoint): renegotiate.
                                forgetWatchChallengeVersion()
                                if (open.nextSequenceKey.isNotEmpty()) {
                                    sessionStore.updateNextSequenceBytes(open.nextSequenceKey)
                                }
                                if (invalidSequenceStreak >= INVALID_SEQUENCE_WIPE_THRESHOLD) {
                                    // Not converging (old server without recovery material, or a
                                    // key mismatch): abandon the session; the reconnect creates a
                                    // fresh one and resendSubscriptions restores its state.
                                    invalidSequenceStreak = 0
                                    sessionStore.updateSessionId(null)
                                    sessionStore.updateNextSequenceBytes(null)
                                }
                                throw RetryableStreamException("sequence desync; reconnecting")
                            }
                            is WatchSessionResponse.Open.Result.UNKNOWN_SESSION -> {
                                sessionStore.updateSessionId(null)
                                sessionStore.updateNextSequenceBytes(null)
                                throw RetryableStreamException("unknown session; re-creating")
                            }
                            is WatchSessionResponse.Open.Result.NAMESPACE_EXHAUSTED -> failFatally(StreamFatalError.NamespaceExhausted)
                            is WatchSessionResponse.Open.Result.INVALID_REQUEST -> failFatally(StreamFatalError.InvalidRequest)
                            is WatchSessionResponse.Open.Result.RESOURCE_EXHAUSTED -> throw RetryableStreamException("session capacity exhausted")
                            is WatchSessionResponse.Open.Result.SERVICE_UNAVAILABLE ->
                                throw RetryableStreamException("session service unavailable")
                            is WatchSessionResponse.Open.Result.EPOCH_STALE -> {
                                // The session's shard moved to another node. Cache the server's
                                // redirect toward the owner (keyed by this session's `s` metadata)
                                // then reconnect: the routing client re-targets the owner on the
                                // next open, and resendSubscriptions + inbox replay recover state.
                                routing?.recordSessionRedirect(
                                    currentSessionId.rawValue.toBase64String(),
                                    open.redirect?.ownerAddress ?: "",
                                    open.redirect?.epoch ?: 0L,
                                )
                                throw RetryableStreamException("session shard moved; reconnecting")
                            }
                            is WatchSessionResponse.Open.Result.UNKNOWN_ERROR ->
                                throw RetryableStreamException("unknown error opening session")
                            is WatchSessionResponse.Open.Result.SESSION_EXISTS -> {
                                // Our freshly generated session id collided; drop it so the
                                // next reconnect generates a new one.
                                sessionStore.updateSessionId(null)
                                throw RetryableStreamException("session already exists; regenerating id")
                            }
                            is WatchSessionResponse.Open.Result.INVALID_PUBLIC_KEY ->
                                failFatally(StreamFatalError.InvalidPublicKey)
                            is WatchSessionResponse.Open.Result.INVALID_SESSION_ID ->
                                failFatally(StreamFatalError.InvalidSessionId)
                            is WatchSessionResponse.Open.Result.UPGRADE_REQUIRED ->
                                failFatally(StreamFatalError.UpgradeRequired)
                            is WatchSessionResponse.Open.Result.UNKNOWN_ -> {
                                throw Exception("Failed to open session: ${open.result}")
                            }
                        }
                    }
                    is WatchSessionResponse.OneOfResponse.events -> {
                        val events = oneOf.getEvents()!!

                        processIncomingEvents(events.event)
                    }
                    is WatchSessionResponse.OneOfResponse.ack -> {
                        telemetry.safeRecord(TelemetryOperation.CONNECTOR_ACK, TelemetryOutcome.OK)
                        val ack = oneOf.getAck()!!

                        for (confirmedAck in ack.confirmedAcks) {
                            sessionStore.clearAck(
                                StoredAck(
                                confirmedAck.roomId!!.rawValue,
                                confirmedAck.eventId!!.rawValue,
                            )
                            )
                        }
                    }
                    is WatchSessionResponse.OneOfResponse.pong -> {
                    }
                    null -> {
                        throw Exception("Received null response")
                    }
                }
            }
        } finally { withContext(NonCancellable) { watchdog.cancelAndJoin() } }
    }

    private suspend fun processIncomingEvents(queuedEvents: List<Event>) {
        queuedEvents.forEach { event ->
            var accepted = false
            val accept: suspend () -> Unit = { observer.measure("persist") {
                sessionStore.receive(event) { accepted = true; observer.measure("accepted") {
                    acceptEvent?.invoke(event) != false } }
            } }
            acceptanceBoundary?.invoke(accept) ?: accept()
            if (!accepted) observer.record("duplicate")
        }
        val acks = queuedEvents.map { event -> StoredAck(requireNotNull(event.roomId).rawValue, requireNotNull(event.eventId).rawValue) }
        observer.measure("ack") { outgoingAcks.emit(acks) }
    }

    suspend fun subscribe(roomId: RoomId, waitForSubscription: Boolean = false) {
        subscriptionController.subscribe(roomId)

        if (waitForSubscription) {
            subscriptionController.awaitSubscription(roomId)
        }
    }

    suspend fun unsubscribe(roomId: RoomId) {
        subscriptionController.unsubscribe(roomId)
    }

    suspend fun closeAndJoin() { stop(); streamJob.join(); subscriptionController.closeAndJoin() }

    fun stop() {
        transition(StreamConnectionState.Closed(fatalErrorState.value))
        subscriptionController.stop()
        streamJob.cancel()
    }

    /** After [closeAndJoin]: drop in-memory per-account observations. */
    internal fun forget() = subscriptionController.forget()
}

/** Bounded batching without debounce: the oldest ACK waits at most 20 ms. */
private fun Flow<List<StoredAck>>.batchedAcks(): Flow<List<StoredAck>> = kotlinx.coroutines.flow.channelFlow {
    val pending = kotlinx.coroutines.channels.Channel<StoredAck>(64)
    val collector = launch {
        try { collect { batch -> batch.forEach { pending.send(it) } } }
        finally { pending.close() }
    }
    try {
        while (true) {
            val first = pending.receiveCatching().getOrNull() ?: break
            val batch = mutableListOf(first)
            kotlinx.coroutines.withTimeoutOrNull(20) {
                while (batch.size < 64) batch.add(pending.receiveCatching().getOrNull() ?: return@withTimeoutOrNull)
            }
            send(batch.distinct())
        }
    } finally { collector.cancel() }
}

/** Application delivery cursor is independent from transport ACKs. */
data class AcceptedSessionEvent(val cursor: Long, val event: Event)
