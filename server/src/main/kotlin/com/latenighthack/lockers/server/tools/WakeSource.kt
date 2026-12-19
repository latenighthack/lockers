package com.latenighthack.lockers.server.tools

import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.withContext
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext

/** A kind of committed work, and the Postgres channel that carries it between nodes. */
enum class WakeKind(val channel: String) {
    /** Payload: the delivery queue name (`room`, `push_delivery`). */
    DELIVERY("lockers_delivery"),
    /** Payload: the push backend number. */
    PUSH("lockers_push"),
    /** Payload: empty. */
    AGENT("lockers_agent"),
    /** Payload: the destroyed session id (hex). */
    SESSION("lockers_session"),
    ;
    companion object { fun ofChannel(channel: String) = entries.firstOrNull { it.channel == channel } }
}

/**
 * Wakes the workers that act on committed writes, on this node and (for a shared database) on
 * every other node. Every write that creates or reschedules work calls [wake] after its
 * transaction commits; inside an open Lockers transaction scope (see [withCommitWakes]) the
 * wake is deferred until that scope commits and dropped if it rolls back.
 *
 * Listeners run on the caller's thread for local wakes and on the listener thread for remote
 * ones; they must only signal (never block or suspend).
 */
interface WakeSource {
    /** Registers [listener] for [kind]; it receives the payload of every local and remote wake. */
    fun subscribe(kind: WakeKind, listener: (String) -> Unit): AutoCloseable

    /**
     * Registers [listener] for (re)connection of the cross-node channel. It must re-read every
     * locally armed due time, since wakes sent while disconnected are lost.
     */
    fun onReconnect(listener: () -> Unit): AutoCloseable

    /** Fires [kind] now, locally and to other nodes. Callers must have committed. */
    fun wakeNow(kind: WakeKind, payload: String = "")

    /** Fires [kind] after the enclosing Lockers transaction scope commits (now when there is none). */
    suspend fun wake(kind: WakeKind, payload: String = "") = afterCommit { wakeNow(kind, payload) }

    /** Signals every local listener of every kind, without notifying other nodes. Recovery hook. */
    fun wakeAllLocal()

    /**
     * Registers [listener] for queue activity: every local or remote wake, plus [activity]. Gauge
     * refreshers use it so operator snapshots follow writes instead of a timer.
     */
    fun onActivity(listener: () -> Unit): AutoCloseable

    /** Reports a committed queue change that wakes no worker (an acceptance, ACK or prune). */
    fun activity()

    /** Starts any cross-node machinery. Idempotent. */
    suspend fun start() {}

    suspend fun closeAndJoin() {}
}

/** Local-only wakes: tests, in-memory backends, and the local half of [PostgresNotifyWakeSource]. */
open class InProcessWakeSource : WakeSource {
    private val listeners = WakeKind.entries.associateWith { CopyOnWriteArrayList<(String) -> Unit>() }
    private val reconnects = CopyOnWriteArrayList<() -> Unit>()
    private val activities = CopyOnWriteArrayList<() -> Unit>()

    override fun onActivity(listener: () -> Unit): AutoCloseable {
        activities.add(listener)
        return AutoCloseable { activities.remove(listener) }
    }

    override fun activity() {
        for (listener in activities) {
            try { listener() } catch (_: Exception) { /* listeners only signal */ }
        }
    }

    override fun subscribe(kind: WakeKind, listener: (String) -> Unit): AutoCloseable {
        listeners.getValue(kind).add(listener)
        return AutoCloseable { listeners.getValue(kind).remove(listener) }
    }

    override fun onReconnect(listener: () -> Unit): AutoCloseable {
        reconnects.add(listener)
        return AutoCloseable { reconnects.remove(listener) }
    }

    override fun wakeNow(kind: WakeKind, payload: String) = deliverLocal(kind, payload)

    override fun wakeAllLocal() {
        for (kind in WakeKind.entries) listeners.getValue(kind).forEach { it("") }
        reconnects.forEach { it() }
    }

    /** Delivers to local listeners only; an empty payload addresses every listener of [kind]. */
    protected fun deliverLocal(kind: WakeKind, payload: String) {
        for (listener in listeners.getValue(kind)) {
            try { listener(payload) } catch (_: Exception) { /* listeners only signal */ }
        }
        activity()
    }

    protected fun notifyReconnected() {
        for (listener in reconnects) {
            try { listener() } catch (_: Exception) { /* listeners only signal */ }
        }
    }
}

/**
 * Wakes queued until the outermost Lockers transaction scope commits. Nested scopes join the
 * outer one, so a wake fired from a store called inside another store's transaction is held
 * until the whole write is durable.
 */
internal class CommitWakes : AbstractCoroutineContextElement(Key) {
    companion object Key : CoroutineContext.Key<CommitWakes>
    private val pending = mutableListOf<() -> Unit>()
    fun add(action: () -> Unit) = synchronized(pending) { pending.add(action) }
    fun flush() {
        val actions = synchronized(pending) { pending.toList().also { pending.clear() } }
        actions.forEach { it() }
    }
}

/**
 * Runs [block] (which opens a database transaction) as a commit scope: wakes fired inside it run
 * once [block] returns normally, and are dropped when it throws. Joins an enclosing scope.
 */
suspend fun <T> withCommitWakes(block: suspend () -> T): T {
    if (currentCoroutineContext()[CommitWakes] != null) return block()
    val wakes = CommitWakes()
    val result = withContext(wakes) { block() }
    wakes.flush()
    return result
}

/** Runs [action] when the enclosing commit scope commits, or immediately outside one. */
suspend fun afterCommit(action: () -> Unit) {
    val scope = currentCoroutineContext()[CommitWakes]
    if (scope == null) action() else scope.add(action)
}

/**
 * A wake payload: `target` means work is due now; `target@instant` means a write set a future
 * due time, which a receiver pulls its timer in to without a query. An empty payload (recovery,
 * reconnect) addresses every target and parses to null.
 */
data class DueWake(val target: String, val dueAt: Long?) {
    companion object {
        fun format(target: String, dueAt: Long? = null) = if (dueAt == null) target else "$target@$dueAt"
        fun parse(payload: String): DueWake? {
            if (payload.isEmpty()) return null
            val at = payload.lastIndexOf('@')
            val dueAt = if (at < 0) null else payload.substring(at + 1).toLongOrNull()
            return if (dueAt == null) DueWake(payload, null) else DueWake(payload.substring(0, at), dueAt)
        }
    }
}

internal fun ByteArray.toHex(): String = joinToString("") { "%02x".format(it) }

private const val HEX_RADIX = 16

/** Decodes [toHex] output; null when [hex] is malformed. */
internal fun hexToBytes(hex: String): ByteArray? =
    if (hex.length % 2 != 0) null
    else runCatching { hex.chunked(2).map { it.toInt(HEX_RADIX).toByte() }.toByteArray() }.getOrNull()
