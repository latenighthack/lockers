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
import com.latenighthack.lockers.connector.internal.ShardedSessionServiceRpc
import com.latenighthack.lockers.push.v1.PushConfig
import com.latenighthack.lockers.push.v1.PushRegistration
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.sync.withLock
import kotlin.reflect.KFunction1
import kotlin.time.Duration.Companion.milliseconds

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

    /**
     * The writes that would make [clearForAccountSwitch] refuse with [PendingWritesException] right
     * now. Its counts come from the same sources the clear checks: the client's admission gate for
     * in-flight caller writes, and the durable ratchet journal for unresolved ratchet writes. It is
     * correct by the time [create] returns, including ratchet writes left unresolved by an earlier run.
     *
     * While it reports [PendingWrites.isSettled], a clear refuses only if a write starts after the
     * value was read: a write is counted from the moment it is admitted, before it does anything.
     * Stop the writers first (Social: stop the domain managers) so none can start, then clear.
     *
     * After [clearForAccountSwitch] succeeds it reports `PendingWrites(0, 0)` and stays constant: it
     * never changes again and, like every [StateFlow], never completes. A refused clear changes nothing
     * here except publishing the counts it checked.
     */
    val pendingWrites: StateFlow<PendingWrites> get() = lockers.pendingWrites

    /**
     * Suspends until [pendingWrites] is settled, returning true, or until [timeoutMillis] passes,
     * returning false. Returns true at once when nothing is pending. It does not stop new writes: a
     * write started after it returns true makes a following [clearForAccountSwitch] refuse, so stop the
     * writers first. Waiting for unresolved ratchet writes can take long or forever (offline, or a
     * write that needs [acknowledgeRatchetSourceUncertainty]); see [ratchetRecoveryFailures].
     */
    suspend fun awaitWritesSettled(timeoutMillis: Long): Boolean = lockers.awaitWritesSettled(timeoutMillis)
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
     * 1. Waits up to [awaitSettledMillis] for [pendingWrites] to settle, then stops admitting writes.
     *    Unless [discardPending] is true, throws [PendingWritesException] while caller writes are in
     *    flight or ratchet writes are unresolved (exactly when [pendingWrites] is not settled); then
     *    nothing has changed and the client keeps running. With [discardPending], in-flight writes are
     *    cancelled (their callers get [LockersClientClearedException]) and unresolved ratchet writes
     *    are dropped.
     * 2. Records a durable clear marker, with the session id. From here a crash is finished by the
     *    next [LockersClient.create] (or [clearLocalState]) on this storage before anything is read;
     *    the [clearLocalState] overload that takes a key source also destroys the recorded session.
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
     * //    Wait a bounded time for pending writes; on PendingWritesException, retry later or discard.
     * //    (pendingWrites / awaitWritesSettled tell the UI whether anything is pending, offline too.)
     * val result = client.clearForAccountSwitch(awaitSettledMillis = 10_000)
     * // 3. The old session may still hold this device's push registration until it expires.
     * if (!result.serverSessionDestroyed) { /* rotate the push token before registering it again */ }
     * // 4. Reset application cursors for the journal, switch the account, then start the next client
     * //    with LockersClient.create on the same database and key-value store.
     * ```
     * If the application records its own "switch in progress" and finds it on launch, it calls
     * [clearLocalState] (the overload with `rpcClient` and `keySource`, while the outgoing account's key
     * is still available) before creating the client; that also destroys the server session the
     * interrupted switch left behind.
     */
    suspend fun clearForAccountSwitch(
        discardPending: Boolean = false,
        destroyTimeoutMillis: Long = 5_000,
        /**
         * Up to this long, wait for [pendingWrites] to settle before deciding (default 0: decide at
         * once). If writes are still pending when it runs out, the clear refuses with
         * [PendingWritesException] as before, or with [discardPending] discards them.
         */
        awaitSettledMillis: Long = 0,
    ): AccountClearResult {
        require(destroyTimeoutMillis >= 0 && awaitSettledMillis >= 0)
        return clearMutex.withLock {
            clearResult?.let { return@withLock it }
            val stopped = clearStopped ?: stopAndDestroy(discardPending, destroyTimeoutMillis, awaitSettledMillis)
                .also { clearStopped = it }
            withContext(NonCancellable) { ConnectorStateWipe.finish(database, keyValueStore) }
            lockers.markCleared()
            stopped.also { clearResult = it }
        }
    }

    // Steps 1-5 of clearForAccountSwitch: everything before the storage wipe.
    private suspend fun stopAndDestroy(
        discardPending: Boolean, destroyTimeoutMillis: Long, awaitSettledMillis: Long,
    ): AccountClearResult {
        closeWrites(discardPending, awaitSettledMillis)
        // The marker records the session, so recovery can still destroy it after a crash. A retry
        // after a failed attempt keeps the session (and a confirmed destroy) the marker recorded.
        val prior = ConnectorStateWipe.marker(keyValueStore)
        val session = (stream.sessionId.value ?: sessionStore.getSessionId() ?: prior?.sessionId)?.canonical()
        val alreadyDestroyed = session != null && prior?.serverDestroyed == true &&
            prior.sessionId?.rawValue?.contentEquals(session.rawValue) == true
        if (!alreadyDestroyed) withContext(NonCancellable) { ConnectorStateWipe.begin(keyValueStore, session) }
        withContext(NonCancellable) {
            lockers.retire(); sessionStore.retire()
            lockers.abandonWrites()
            pushRegistrations.stop(); lockers.stop()
        }
        val destroyed = alreadyDestroyed || session != null && boundedDestroy(destroyTimeoutMillis) {
            if (stream.sessionId.value != null || sessionStore.getSessionId() != null) {
                stream.destroySession(); true
            } else {
                stream.destroyRecordedSession(session)
            }
        }
        withContext(NonCancellable) {
            if (destroyed && !alreadyDestroyed) {
                ConnectorStateWipe.markServerDestroyed(keyValueStore, requireNotNull(session))
            }
            closeAndJoin(); stream.closeAndJoin()
            stream.forget(); pushRegistrations.forget()
        }
        return AccountClearResult(session?.canonical(), destroyed)
    }

    /** The f5622fe signature, kept for binary compatibility. */
    @Deprecated("Binary compatibility", level = DeprecationLevel.HIDDEN)
    suspend fun clearForAccountSwitch(
        discardPending: Boolean = false,
        destroyTimeoutMillis: Long = 5_000,
    ): AccountClearResult = clearForAccountSwitch(discardPending, destroyTimeoutMillis, awaitSettledMillis = 0)

    // Waits up to awaitSettledMillis for the signal to settle, then closes admission. A write that
    // starts between the wait and the check is caught by the check, so it waits again while time remains.
    private suspend fun closeWrites(discardPending: Boolean, awaitSettledMillis: Long) {
        if (awaitSettledMillis == 0L) return lockers.closeWritesForClear(discardPending)
        val deadline = kotlin.time.TimeSource.Monotonic.markNow() + awaitSettledMillis.milliseconds
        while (true) {
            lockers.awaitWritesSettled((-deadline.elapsedNow().inWholeMilliseconds).coerceAtLeast(0))
            try { return lockers.closeWritesForClear(discardPending) } catch (refused: PendingWritesException) {
                if (deadline.hasPassedNow()) throw refused
            }
        }
    }

    companion object {
        // Any failure, including a timeout, falls back to local revocation; the result reports it.
        @Suppress("TooGenericExceptionCaught", "SwallowedException")
        private suspend fun boundedDestroy(timeoutMillis: Long, destroy: suspend () -> Boolean): Boolean = try {
            withTimeoutOrNull(timeoutMillis) { destroy() } ?: false
        } catch (cancelled: CancellationException) {
            currentCoroutineContext().ensureActive(); false
        } catch (failure: Exception) {
            false
        }

        /**
         * Launch recovery for an account switch: destroys the server session still recorded in this
         * storage, best effort and bounded, then wipes connector-owned state exactly like the
         * storage-only [clearLocalState]. Use it on launch when the application finds its own
         * sign-out or account switch unfinished, before revoking the outgoing account's key and before
         * creating the next client. Never call it while a client on this storage is running.
         *
         * Which session: the one recorded by an interrupted [clearForAccountSwitch] (its crash-safety
         * marker carries the session id, because the `session_id` key is deleted before the marker at
         * some crash points), otherwise the persisted `session_id`. Without either the result is
         * [ServerSessionOutcome.NONE_RECORDED] and nothing is sent. If the interrupted clear had already
         * had the destroy confirmed, the result is [ServerSessionOutcome.ALREADY_DESTROYED] and nothing
         * is sent. Otherwise it signs DestroySession with [keySource]'s current session key (the
         * outgoing account's, the same source [create] was given) and sends it through [rpcClient]
         * within [destroyTimeoutMillis]: [ServerSessionOutcome.DESTROYED] on confirmation, else
         * [ServerSessionOutcome.REVOKED_LOCALLY] (offline, timeout, rejection, or the key source failed),
         * in which case the server keeps the session and its push registration until expiry.
         * A zero [destroyTimeoutMillis] skips the server and always revokes locally.
         *
         * Crash-safe and idempotent: the session to destroy is recorded in the marker before anything
         * is sent, so a crash during this call is retried by the next call. A confirmed destroy is
         * recorded too. A crash after the destroy but before the wipe is finished by [create] or either
         * clearLocalState; this variant then reports [ServerSessionOutcome.ALREADY_DESTROYED]. Servers
         * confirm a repeated destroy of a session they already destroyed, so a lost reply is not a
         * failure on retry. Application stores and other keys are untouched.
         *
         * [create] itself still finishes an interrupted clear locally, without contacting the server,
         * and that drops the recorded session. Call this before [create] to destroy it.
         *
         * @param clock stamps the destroy proof's `issued_at_ms`; pass the same clock as [create].
         */
        @Suppress("LongParameterList")
        suspend fun clearLocalState(
            database: Database,
            keyValueStore: KeyValueStore,
            rpcClient: RpcClient,
            keySource: AuthenticationKeySource,
            destroyTimeoutMillis: Long = 5_000,
            clock: Clock = Clock.System,
        ): LocalStateClearResult {
            require(destroyTimeoutMillis >= 0)
            database.open()
            val marker = ConnectorStateWipe.marker(keyValueStore)
            val session = (marker?.sessionId ?: ConnectorStateWipe.storedSessionId(keyValueStore))?.canonical()
            val outcome = when {
                session == null -> ServerSessionOutcome.NONE_RECORDED
                marker?.serverDestroyed == true -> ServerSessionOutcome.ALREADY_DESTROYED
                else -> {
                    // Recorded before anything is sent, so a crash from here retries this session.
                    withContext(NonCancellable) { ConnectorStateWipe.begin(keyValueStore, session) }
                    val destroyed = boundedDestroy(destroyTimeoutMillis) {
                        sendSignedDestroy(ShardedSessionServiceRpc(rpcClient), keySource, session, clock)
                    }
                    if (destroyed) {
                        withContext(NonCancellable) { ConnectorStateWipe.markServerDestroyed(keyValueStore, session) }
                        ServerSessionOutcome.DESTROYED
                    } else {
                        ServerSessionOutcome.REVOKED_LOCALLY
                    }
                }
            }
            withContext(NonCancellable) { ConnectorStateWipe.finish(database, keyValueStore) }
            return LocalStateClearResult(session, outcome)
        }

        /**
         * Wipes connector-owned state from storage no client is using: the local half of
         * [clearForAccountSwitch], for a client that was already closed, or for an application that
         * finds its own account switch unfinished on launch. It cannot destroy the server session (it
         * holds no transport or key), so that session is revoked locally only and expires on the server.
         * Idempotent and crash-safe in the same way. Application stores and other keys are untouched.
         * Never call it while a client on this storage is running. To destroy the server session too,
         * use the overload that takes a transport and key source.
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
