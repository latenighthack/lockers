package com.latenighthack.lockers.connector

import com.latenighthack.ktstore.Database
import com.latenighthack.ktstore.KeyValueStore
import com.latenighthack.ktstore.StoreName
import com.latenighthack.ktstore.TransactionMode
import com.latenighthack.lockers.common.v1.SessionId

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
 * Durable wipe of every connector-owned store and key. A marker in the key-value store is written
 * before anything is removed and deleted only after everything is, so a crash mid-clear is
 * finished by the next [LockersClient.create] or [LockersClient.clearLocalState] before any store is read.
 */
internal object ConnectorStateWipe {
    internal const val MARKER_KEY = "connector_clear_pending"
    internal val KEY_VALUE_KEYS = listOf("session_id", "next_sequence_bytes")

    /** Every store the connector has ever declared, including archived schema generations. */
    internal val storeNames: Set<StoreName>
        get() = (ConnectorStorage.definitionsV3 + ConnectorStorage.definitions).map { it.storeName }.toSet()

    suspend fun begin(keyValueStore: KeyValueStore) {
        keyValueStore.save(MARKER_KEY, byteArrayOf(1), ::byteArrayIdentity)
    }

    suspend fun isPending(keyValueStore: KeyValueStore): Boolean =
        keyValueStore.get(MARKER_KEY, ::byteArrayIdentity) != null

    /** Idempotent. Leaves application stores in the same database, and other keys, untouched. */
    suspend fun finish(database: Database, keyValueStore: KeyValueStore) {
        begin(keyValueStore)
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
