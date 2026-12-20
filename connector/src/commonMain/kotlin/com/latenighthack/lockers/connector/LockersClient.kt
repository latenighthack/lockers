package com.latenighthack.lockers.connector

import kotlinx.datetime.Clock
import com.latenighthack.lockers.observability.*

import com.latenighthack.ktbuf.net.RpcClient
import com.latenighthack.ktstore.KeyValueStore
import com.latenighthack.ktstore.Database
import com.latenighthack.lockers.common.v1.LockerKeyspace
import com.latenighthack.lockers.common.v1.SessionId
import com.latenighthack.lockers.common.v1.Version
import com.latenighthack.lockers.connector.internal.LockerStoreImpl
import com.latenighthack.lockers.push.v1.PushConfig
import com.latenighthack.lockers.push.v1.PushRegistration
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.sync.withLock
import kotlin.reflect.KFunction1

/**
 * The entry point for the lockers client. Assembles the persistent stores, the
 * session [Stream] and the [LockerClient], owning store-preparation order and the
 * start/close lifecycle so callers don't wire the parts together by hand.
 *
 * ```
 * val client = LockersClient.create(rpcClient, database, keyValueStore, keySource, appVersion)
 * client.awaitConnected()
 * val chat = client.typed(CHAT_KEYSPACE, ChatMessage::toByteArray, ChatMessage.Companion::fromByteArray)
 * ```
 */
@Suppress("LongParameterList") // Private: create() assembles the parts the account clear also needs.
class LockersClient private constructor(
    private val stream: Stream,
    val lockers: LockerClient,
    private val pushRegistrations: PushRegistrationController,
    private val clientJob: Job,
    private val database: Database,
    private val keyValueStore: KeyValueStore,
    private val sessionStore: SessionStoreImpl,
) {
    /** Emits `true` while the session stream is connected. */
    val isConnected: Flow<Boolean> get() = stream.isConnected
    val connection: StateFlow<StreamConnectionState> get() = stream.connection

    /** Emits a non-null value when the stream hits a terminal, non-retryable error. */
    val fatalError: Flow<StreamFatalError?> get() = stream.fatalError

    /** The current session id once the session has opened, else null. */
    val sessionId: StateFlow<SessionId?> get() = stream.sessionId

    val subscriptionWork: StateFlow<SubscriptionWorkState> get() = stream.subscriptionWork
    val subscriptionFailures: StateFlow<Map<com.latenighthack.lockers.common.v1.RoomId, Throwable>> get() = stream.subscriptionFailures
    val subscriptionFailure: StateFlow<Throwable?> get() = stream.subscriptionFailure

    val ratchetRecoveryFailures: StateFlow<List<RatchetRecoveryFailure>> get() = lockers.ratchetRecoveryFailures
    suspend fun acknowledgeRatchetSourceUncertainty(roomId: com.latenighthack.lockers.common.v1.RoomId,
        lockerId: com.latenighthack.lockers.common.v1.LockerId, writeRequestId: ByteArray) =
        lockers.acknowledgeRatchetSourceUncertainty(roomId, lockerId, writeRequestId)

    /** Suspends until the stream connects at least once. */
    suspend fun awaitConnected() {
        stream.awaitConnected()
    }

    /** Creates a keyspace-scoped, typed view over the shared [LockerClient]. */
    fun <V> typed(
        keyspace: LockerKeyspace,
        writer: KFunction1<V, ByteArray>,
        reader: KFunction1<ByteArray, V>,
    ): TypedLockerClient<V> = TypedLockerClient(lockers, keyspace, writer, reader)

    /** Every locker in the local cache, across all rooms and keyspaces (for introspection). */
    suspend fun getAllKnownLockers(): List<LockerClient.LockerUpdate> = lockers.getAllKnownLockers()

    /** The stream of locker changes (adds, updates, deletes) across every keyspace. */
    val lockerChanges: Flow<LockerClient.LockerUpdate> get() = lockers.changes

    /** Recover accepted changes after an application-owned persisted cursor. */
    fun lockerChangesAfter(cursor: Long): Flow<AcceptedLockerChange> = lockers.changesAfter(cursor)
    /** Raw accepted session events, including notification metadata, for durable consumption. */
    fun eventsAfter(cursor: Long): Flow<AcceptedSessionEvent> = stream.eventsAfter(cursor)
    /** Advance independent consumer cursors through every variant, including events they intentionally ignore. */
    fun acceptedEventsAfter(cursor: Long): Flow<AcceptedConnectorEvent> = lockers.acceptedEventsAfter(cursor)
    fun notificationsAfter(cursor: Long): Flow<AcceptedNotification> = lockers.notificationsAfter(cursor)
    val broadcasts: Flow<IncomingBroadcast> get() = lockers.broadcasts
    fun broadcastsAfter(cursor: Long): Flow<IncomingBroadcast> = lockers.broadcastsAfter(cursor)
    /** Advance only through the minimum persisted cursor of every independent application consumer. */
    suspend fun pruneAcceptedEventsThrough(cursor: Long) = lockers.pruneAcceptedEventsThrough(cursor)
    /** Cutoff must precede the server's maximum event replay horizon. Legacy confirmations start a conservative age on first maintenance. */
    suspend fun pruneConfirmedAcksBefore(cutoffMillis: Long) = stream.pruneConfirmedAcksBefore(cutoffMillis)

    fun writeOutcomes(roomId: com.latenighthack.lockers.common.v1.RoomId, writeRequestId: ByteArray, pollIntervalMillis: Long = 1_000, timeoutMillis: Long = 300_000): Flow<WriteOutcomeObservation> =
        lockers.writeOutcomes(roomId, writeRequestId, pollIntervalMillis, timeoutMillis)
    suspend fun awaitWriteOutcome(roomId: com.latenighthack.lockers.common.v1.RoomId, writeRequestId: ByteArray, timeoutMillis: Long = 300_000): WriteOutcomeObservation =
        lockers.awaitWriteOutcome(roomId, writeRequestId, timeoutMillis)

    /**
     * Registers (or rotates) this device's push credential for its backend. The
     * credential is persisted and re-sent automatically on every reconnect;
     * acquiring the token/subscription stays the app's responsibility. Build the
     * argument with [PushRegistrations].
     */
    suspend fun registerPush(registration: PushRegistration) = pushRegistrations.register(registration)

    /** Alias of [registerPush] for the key-rotation case (same upsert-by-backend semantics). */
    suspend fun updatePushKeys(registration: PushRegistration) = pushRegistrations.register(registration)

    /** Drops this device's credential for [backend] locally and on the server. */
    suspend fun unregisterPush(backend: PushBackendType) = pushRegistrations.unregister(backend)

    /** Suspends until [backend]'s credential has been acknowledged for the current session. */
    suspend fun awaitPushRegistered(backend: PushBackendType) = pushRegistrations.awaitRegistered(backend)
    suspend fun awaitPushUnregistered(backend: PushBackendType) = pushRegistrations.awaitUnregistered(backend)
    val pushRegistrationStates: StateFlow<Map<PushBackendType, PushRegistrationStatus>> get() = pushRegistrations.registrations

    /** Server push capabilities — notably the VAPID public key a web client needs to subscribe. */
    suspend fun getPushConfig(): PushConfig? = pushRegistrations.getPushConfig()

    /** Stops automatic replacement before authenticated revocation; failures stay closed and allow explicit retry. */
    suspend fun destroySession() {
        try { stream.destroySession() }
        finally { withContext(NonCancellable) { closeAndJoin() } }
    }

    /** Tears down the stream and background processing. */
    fun close() {
        pushRegistrations.stop()
        lockers.stop()
        stream.stop()
        clientJob.cancel()
    }

    /** Suspends until transports, reducers and pending owned work have stopped. */
    suspend fun closeAndJoin() { close(); clientJob.join() }

    private val clearMutex = kotlinx.coroutines.sync.Mutex()
    private var clearResult: AccountClearResult? = null
    private var clearStopped: AccountClearResult? = null

    /**
     * Ends this client and wipes every piece of connector-owned state for its account, so the next
     * client created on the same [Database] and [KeyValueStore] starts as on a fresh install.
     *
     * In order:
     * 1. Stops admitting writes. Unless [discardPending] is true, throws [PendingWritesException]
     *    while caller writes are in flight or ratchet writes are unresolved; then nothing has changed
     *    and the client keeps running. With [discardPending], in-flight writes are cancelled (their
     *    callers get [LockersClientClearedException]) and unresolved ratchet writes are dropped.
     * 2. Records a durable clear marker. From here a crash is finished by the next
     *    [LockersClient.create] (or [clearLocalState]) on this storage before anything is read.
     * 3. Ends every flow and observer of this client: none emits again, and flows collected later
     *    complete without emitting. In-memory caches and observable failure/push states are reset.
     * 4. Destroys the server session, best effort, within [destroyTimeoutMillis]. If that fails
     *    (offline, timeout, rejection) the session is revoked locally only: see [AccountClearResult].
     * 5. Stops the stream, subscriptions, push reconciliation and background work, and waits for them.
     * 6. In one database transaction, empties every connector store: acknowledgements and their ages,
     *    the accepted-event journal, its retention floor and named consumer cursors, subscription
     *    intents and revisions, cached lockers, pending and archived ratchets (lock authority keys),
     *    and push registrations and intents. Then removes the session id and sequence key.
     *
     * Application stores composed into the same database, and other key-value entries, are untouched.
     * The connector has no write outbox: a write either returned to its caller or is counted in step 1.
     * Write outcomes are server receipts and are not cached locally.
     *
     * Idempotent: calling again after success returns the same result; after a failure it retries the
     * remaining steps. The client cannot be restarted afterwards; reads and writes on it throw
     * [LockersClientClearedException]. Do not create the next client until this returns.
     *
     * Journal cursors restart at 1, as on a fresh database. An application that persists cursors from
     * [lockerChangesAfter], [eventsAfter], [acceptedEventsAfter], [notificationsAfter] or
     * [broadcastsAfter] must reset them with the account.
     *
     * Usage for an account switch (Social). Today Social stops the client and creates a new one on
     * the same storage, which keeps the previous account's cache, journal and session. Instead:
     * ```
     * // 1. Stop the domain managers (lifecycles.stop/stopAndJoin) so they stop writing and collecting.
     * // 2. Clear while the outgoing account's key source still signs, so the server session is destroyed.
     * //    On PendingWritesException, let the writes finish and retry, or pass discardPending = true.
     * val result = client.clearForAccountSwitch()
     * // 3. The old session may still hold this device's push registration until it expires.
     * if (!result.serverSessionDestroyed) { /* rotate the push token before registering it again */ }
     * // 4. Reset application cursors for the journal, switch the account, then start the next client
     * //    with LockersClient.create on the same database and key-value store.
     * ```
     * If the application records its own "switch in progress" and finds it on launch, it calls
     * [clearLocalState] before creating the client.
     */
    suspend fun clearForAccountSwitch(
        discardPending: Boolean = false,
        destroyTimeoutMillis: Long = 5_000,
    ): AccountClearResult {
        require(destroyTimeoutMillis >= 0)
        return clearMutex.withLock {
            clearResult?.let { return@withLock it }
            val stopped = clearStopped ?: run {
                lockers.closeWritesForClear(discardPending)
                withContext(NonCancellable) {
                    ConnectorStateWipe.begin(keyValueStore)
                    lockers.retire(); sessionStore.retire()
                    lockers.abandonWrites()
                    pushRegistrations.stop(); lockers.stop()
                }
                val session = stream.sessionId.value ?: sessionStore.getSessionId()
                val destroyed = session != null && destroyBounded(destroyTimeoutMillis)
                withContext(NonCancellable) {
                    closeAndJoin(); stream.closeAndJoin()
                    stream.forget(); pushRegistrations.forget()
                }
                AccountClearResult(session?.canonical(), destroyed).also { clearStopped = it }
            }
            withContext(NonCancellable) { ConnectorStateWipe.finish(database, keyValueStore) }
            stopped.also { clearResult = it }
        }
    }

    // Any failure, including a timeout, falls back to local revocation; the result reports it.
    @Suppress("TooGenericExceptionCaught", "SwallowedException")
    private suspend fun destroyBounded(timeoutMillis: Long): Boolean = try {
        withTimeoutOrNull(timeoutMillis) { stream.destroySession(); true } ?: false
    } catch (cancelled: CancellationException) {
        currentCoroutineContext().ensureActive(); false
    } catch (failure: Exception) {
        false
    }

    companion object {
        /**
         * Wipes connector-owned state from storage no client is using: the local half of
         * [clearForAccountSwitch], for a client that was already closed, or for an application that
         * finds its own account switch unfinished on launch. It cannot destroy the server session (it
         * holds no transport or key), so that session is revoked locally only and expires on the server.
         * Idempotent and crash-safe in the same way. Application stores and other keys are untouched.
         * Never call it while a client on this storage is running.
         */
        suspend fun clearLocalState(database: Database, keyValueStore: KeyValueStore) {
            database.open()
            ConnectorStateWipe.finish(database, keyValueStore)
        }

        /**
         * Builds and starts a client. The result is started but not necessarily
         * connected yet — call [awaitConnected] to wait for the first successful
         * session open. When ratchets are enabled, this database retains current authority private keys
         * for crash recovery. Use an application-trusted encrypted/secure delegate and restrict backups
         * and access; ordinary locker/watch/broadcast APIs never expose those keys. The latest key per
         * scope is retained until an authoritative newer epoch proves it obsolete.
         */
        /** The 0.1.22 signature, kept for binary compatibility. */
        @Deprecated("Binary compatibility", level = DeprecationLevel.HIDDEN)
        @Suppress("LongParameterList")
        suspend fun create(
            rpcClient: RpcClient,
            database: Database,
            keyValueStore: KeyValueStore,
            keySource: AuthenticationKeySource,
            appVersion: Version,
            lockKeySource: LockKeySource? = null,
            codecs: NotificationCodecs = NotificationCodecs.identity(),
            telemetry: LockersTelemetry = LockersTelemetry.NONE,
            coroutineContext: kotlin.coroutines.CoroutineContext = kotlin.coroutines.EmptyCoroutineContext,
            broadcastCodecs: BroadcastCodecs = BroadcastCodecs.identity(),
            retentionPolicy: ConnectorRetentionPolicy = ConnectorRetentionPolicy(),
            observer: SyncObserver = SyncObserver.NONE,
        ): LockersClient = create(rpcClient, database, keyValueStore, keySource, appVersion, lockKeySource, codecs,
            telemetry, coroutineContext, broadcastCodecs, retentionPolicy, observer, readAuthority = null)

        // Optional observation complements the existing client configuration.
        @Suppress("LongParameterList")
        suspend fun create(
            rpcClient: RpcClient,
            database: Database,
            keyValueStore: KeyValueStore,
            keySource: AuthenticationKeySource,
            appVersion: Version,
            lockKeySource: LockKeySource? = null,
            codecs: NotificationCodecs = NotificationCodecs.identity(),
            telemetry: LockersTelemetry = LockersTelemetry.NONE,
            coroutineContext: kotlin.coroutines.CoroutineContext = kotlin.coroutines.EmptyCoroutineContext,
            broadcastCodecs: BroadcastCodecs = BroadcastCodecs.identity(),
            retentionPolicy: ConnectorRetentionPolicy = ConnectorRetentionPolicy(),
            observer: SyncObserver = SyncObserver.NONE,
            /** Optional owner-read hook for owner-only access policies (Go server); null changes nothing. */
            readAuthority: RoomReadAuthority? = null,
            /**
             * Wall clock for session proof `issued_at_ms` and acknowledgement ages. Servers accept proofs
             * only near their own clock, so tests against a server with a fake clock inject the same one.
             */
            clock: Clock = Clock.System,
        ): LockersClient {
            database.open()
            // Finish an account clear that a crash interrupted before reading any connector state.
            ConnectorStateWipe.recover(database, keyValueStore)
            val sessionStore = SessionStoreImpl(keyValueStore, database, retentionPolicy, clock)
            val subscriptionStore = SubscriptionStoreImpl(database, retentionPolicy)
            val lockerStore = LockerStoreImpl(database, retentionPolicy)
            val pushRegistrationStore = PushRegistrationStoreImpl(database)

            sessionStore.prepare()
            subscriptionStore.prepare()
            lockerStore.prepare()
            pushRegistrationStore.prepare()

            val parentContext = currentCoroutineContext() + coroutineContext
            val clientJob = SupervisorJob(parentContext[Job])
            val ownedContext = parentContext + clientJob
            val stream = Stream(rpcClient, keySource, sessionStore, subscriptionStore, appVersion, telemetry,
                ownedContext, observer = observer, readAuthority = readAuthority, clock = clock)
            val lockerClient = LockerClient(rpcClient, stream, lockerStore, lockKeySource, codecs, telemetry =
                telemetry, coroutineContext = ownedContext, broadcastCodecs = broadcastCodecs, observer = observer)
            val pushRegistrations = PushRegistrationController(rpcClient, pushRegistrationStore, stream.sessionId,
                telemetry, ownedContext, stream.connection) { op, session, unsigned ->
                stream.signSessionRequest(op, session, unsigned)
            }
            try {
                lockerClient.start()
                stream.start()
                pushRegistrations.start()
                return LockersClient(stream, lockerClient, pushRegistrations, clientJob, database, keyValueStore,
                    sessionStore)
            } catch (failure: Throwable) {
                withContext(NonCancellable) {
                    pushRegistrations.stop(); lockerClient.stop(); stream.stop()
                    clientJob.cancelAndJoin()
                }
                throw failure
            }
        }
    }
}
