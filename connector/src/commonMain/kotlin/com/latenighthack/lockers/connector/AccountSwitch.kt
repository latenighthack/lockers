package com.latenighthack.lockers.connector

import com.latenighthack.ktstore.Database
import com.latenighthack.ktstore.KeyValueStore
import com.latenighthack.ktstore.StoreName
import com.latenighthack.ktstore.TransactionMode
import com.latenighthack.lockers.common.v1.SessionId
import com.latenighthack.lockers.common.v1.fromByteArray
import com.latenighthack.lockers.common.v1.toByteArray

/**
 * Thrown by [LockersClient.clearForAccountSwitch] when clearing would silently lose writes, and
 * `discardPending` is false. Nothing was cleared or stopped; the client keeps running.
 *
 * - [inFlightWrites]: caller writes (update, delete, batch, lock, unlock, ratchet acknowledgement)
 *   that have not returned yet. Await them, then clear again.
 * - [unresolvedWrites]: ratchet writes whose server outcome or key adoption is still unresolved
 *   (see [LockersClient.ratchetRecoveryFailures]). Clearing drops the only copy of their new key.
 */
class PendingWritesException(val inFlightWrites: Int, val unresolvedWrites: Int) : IllegalStateException(
    "Account clear refused: $inFlightWrites write(s) in flight and $unresolvedWrites unresolved ratchet write(s); " +
        "await them or pass discardPending = true")

/** Thrown by a client, or a write it admitted, after [LockersClient.clearForAccountSwitch] began clearing it. */
class LockersClientClearedException(cause: Throwable? = null) :
    IllegalStateException("This LockersClient was cleared for an account switch; create a new client", cause)

/** What [LockersClient.clearForAccountSwitch] did with the server session. */
data class AccountClearResult(
    /** The session that was open or persisted when the clear began, or null when there was none. */
    val sessionId: SessionId?,
    /**
     * True when the server confirmed the session destroyed. False when there was no session, or the
     * bounded attempt failed (offline, timeout, rejection): the session was then revoked locally only.
     * Its credentials are gone from this device, so it can never be reopened, but the server keeps it
     * (including any push registration it carries) until its own expiry.
     */
    val serverSessionDestroyed: Boolean,
)

/**
 * A snapshot of the writes that would make [LockersClient.clearForAccountSwitch] refuse with
 * [PendingWritesException]. The two counts come from the same sources the clear checks.
 */
data class PendingWrites(
    /**
     * Caller writes (update, delete, batch, lock, unlock, ratchet acknowledgement) admitted by the
     * client that have not returned yet. Equals [PendingWritesException.inFlightWrites].
     */
    val inFlightWrites: Int,
    /**
     * Ratchet writes in the durable ratchet journal: their server outcome or key adoption is not
     * resolved yet, including ones left by an earlier run that background recovery is still working
     * on, and ones whose source uncertainty was acknowledged. Equals
     * [PendingWritesException.unresolvedWrites].
     */
    val unresolvedWrites: Int,
) {
    /** True when nothing is pending, so a clear started now would not refuse (unless a write starts first). */
    val isSettled: Boolean get() = inFlightWrites == 0 && unresolvedWrites == 0
}

/** What [LockersClient.clearLocalState] (the variant with a transport and key source) did with the server session. */
enum class ServerSessionOutcome {
    /** This call sent DestroySession for the recorded session and the server confirmed it. */
    DESTROYED,

    /**
     * An interrupted [LockersClient.clearForAccountSwitch] had already had the destroy confirmed and
     * recorded that before the crash. Nothing was sent.
     */
    ALREADY_DESTROYED,

    /**
     * Storage records no session: none was ever opened, or an earlier clear or
     * [LockersClient.destroySession] already removed it. Nothing was sent. The connector cannot tell
     * whether a session that was removed without a confirmed destroy still exists on the server.
     */
    NONE_RECORDED,

    /**
     * The bounded destroy failed (offline, timeout, rejection, or the key source could not sign). The
     * session was revoked locally only: its credentials are gone from this device, but the server keeps
     * it, with any push registration it carries, until its own expiry.
     */
    REVOKED_LOCALLY,
}

/** What [LockersClient.clearLocalState] (the variant with a transport and key source) did. */
data class LocalStateClearResult(
    /** The session recorded in storage when the call began, or null when there was none. */
    val sessionId: SessionId?,
    /** What happened to that session on the server. */
    val serverSession: ServerSessionOutcome,
) {
    /**
     * True when the server session is known to be destroyed: [ServerSessionOutcome.DESTROYED] or
     * [ServerSessionOutcome.ALREADY_DESTROYED].
     */
    val serverSessionDestroyed: Boolean
        get() = serverSession == ServerSessionOutcome.DESTROYED ||
            serverSession == ServerSessionOutcome.ALREADY_DESTROYED
}

/**
 * Durable wipe of every connector-owned store and key. A marker in the key-value store is written
 * before anything is removed and deleted only after everything is, so a crash mid-clear is
 * finished by the next [LockersClient.create] or [LockersClient.clearLocalState] before any store is read.
 *
 * The marker also carries the session being cleared, because the `session_id` key does not survive
 * every crash point: a confirmed destroy deletes it before the wipe, and the wipe deletes it before
 * the marker. Format: one state byte ([PENDING] or [SERVER_DESTROYED]) then the encoded session id,
 * which may be empty. A bare `[1]` (written before the session was recorded) reads as pending with no
 * session, and recovery then falls back to the `session_id` key.
 */
internal object ConnectorStateWipe {
    internal const val MARKER_KEY = "connector_clear_pending"
    internal const val SESSION_ID_KEY = "session_id"
    internal val KEY_VALUE_KEYS = listOf(SESSION_ID_KEY, "next_sequence_bytes")
    private const val PENDING: Byte = 1
    private const val SERVER_DESTROYED: Byte = 2

    /** A decoded marker: the session being cleared (if recorded) and whether its destroy was confirmed. */
    internal class Marker(val sessionId: SessionId?, val serverDestroyed: Boolean)

    /** Every store the connector has ever declared, including archived schema generations. */
    internal val storeNames: Set<StoreName>
        get() = (ConnectorStorage.definitionsV3 + ConnectorStorage.definitions).map { it.storeName }.toSet()

    private suspend fun write(keyValueStore: KeyValueStore, state: Byte, sessionId: SessionId?) {
        val session = sessionId?.toByteArray() ?: byteArrayOf()
        keyValueStore.save(MARKER_KEY, byteArrayOf(state) + session, ::byteArrayIdentity)
    }

    /** Records a clear of [sessionId] (null when there is none or it is unknown), replacing any marker. */
    suspend fun begin(keyValueStore: KeyValueStore, sessionId: SessionId? = null) =
        write(keyValueStore, PENDING, sessionId)

    /** Records that the server confirmed [sessionId] destroyed, so recovery does not send it again. */
    suspend fun markServerDestroyed(keyValueStore: KeyValueStore, sessionId: SessionId) =
        write(keyValueStore, SERVER_DESTROYED, sessionId)

    suspend fun marker(keyValueStore: KeyValueStore): Marker? {
        val bytes = keyValueStore.get(MARKER_KEY, ::byteArrayIdentity) ?: return null
        val session = bytes.takeIf { it.size > 1 }?.let {
            runCatching { SessionId.fromByteArray(it.copyOfRange(1, it.size)) }.getOrNull()
        }?.takeIf { it.rawValue.isNotEmpty() }
        return Marker(session, bytes.firstOrNull() == SERVER_DESTROYED && session != null)
    }

    suspend fun isPending(keyValueStore: KeyValueStore): Boolean =
        keyValueStore.get(MARKER_KEY, ::byteArrayIdentity) != null

    /** The session id the connector persisted for reopening, if any. */
    suspend fun storedSessionId(keyValueStore: KeyValueStore): SessionId? =
        keyValueStore.get(SESSION_ID_KEY, SessionId.Companion::fromByteArray)

    /**
     * Idempotent. Leaves application stores in the same database, and other keys, untouched. Keeps an
     * existing marker (and the session it records); otherwise records the stored session first.
     */
    suspend fun finish(database: Database, keyValueStore: KeyValueStore) {
        if (!isPending(keyValueStore)) begin(keyValueStore, storedSessionId(keyValueStore))
        val declared = database.configuration.stores.map { it.name }.toSet()
        val stores = storeNames.filter { it in declared }.toSet()
        // One transaction: either every connector store is empty or none changed.
        if (stores.isNotEmpty()) {
            database.transaction(stores, TransactionMode.READ_WRITE) { stores.forEach { clear(it) } }
        }
        KEY_VALUE_KEYS.forEach { keyValueStore.delete<ByteArray>(it) }
        keyValueStore.delete<ByteArray>(MARKER_KEY)
    }

    /** Completes a clear interrupted by a crash; a no-op otherwise. */
    suspend fun recover(database: Database, keyValueStore: KeyValueStore) {
        if (isPending(keyValueStore)) finish(database, keyValueStore)
    }
}
