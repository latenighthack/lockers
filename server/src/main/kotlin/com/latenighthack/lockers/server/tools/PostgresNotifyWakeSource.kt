package com.latenighthack.lockers.server.tools

import com.latenighthack.ktstore.PostgresJdbcLimits
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withContext
import org.postgresql.PGConnection
import org.postgresql.PGNotification
import org.slf4j.LoggerFactory
import java.net.URLDecoder
import java.net.URLEncoder
import java.sql.Connection
import java.sql.DriverManager
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random

/**
 * Cross-node wakes over Postgres `LISTEN/NOTIFY`. Local listeners are woken directly (exactly as
 * [InProcessWakeSource]); every wake is also sent with `pg_notify` so other nodes sharing the
 * database wake within one round trip instead of polling.
 *
 * Two dedicated connections live outside any pool, with autocommit on:
 * - the sender runs `SELECT pg_notify(?, ?)` from a conflated per-(channel, payload) buffer, off
 *   the write path. A failed send is logged and counted and never fails the write.
 * - the listener runs `LISTEN` on every channel and then blocks in `getNotifications(0)` (wait
 *   indefinitely) on its own thread. It has no socket timeout and no application ping; TCP
 *   keepalive detects a dead peer. Never route it through a transaction-mode pooler.
 *
 * Postgres does not queue notifications for a disconnected listener, so after every (re)connect
 * the listener runs `LISTEN` first and then signals every local queue to re-read its due times.
 * Reconnects back off from 250 ms to 30 s with jitter, and that loop runs only while Postgres is
 * unreachable. While it is down, other nodes' wakes may arrive late, but nothing is lost: rows
 * stay durable and local due times are still honored.
 */
class PostgresNotifyWakeSource(
    jdbcUrl: String,
    private val meters: MeterRegistry? = null,
    private val limits: PostgresJdbcLimits = PostgresJdbcLimits(),
) : InProcessWakeSource() {
    private val logger = LoggerFactory.getLogger(PostgresNotifyWakeSource::class.java)
    private val senderUrl = limits.boundedUrl(jdbcUrl)
    private val listenerUrl = listenerUrl(jdbcUrl)
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val pending = ConcurrentHashMap.newKeySet<Pair<WakeKind, String>>()
    private val outbox = Channel<Pair<WakeKind, String>>(Channel.UNLIMITED)
    private val connectedGauge = AtomicInteger(0)
    private val started = java.util.concurrent.atomic.AtomicBoolean(false)
    @Volatile private var closed = false
    @Volatile private var sender: Connection? = null
    @Volatile private var senderPid = -1
    @Volatile private var listener: Connection? = null
    @Volatile private var listenerThread: Thread? = null
    private var senderJob: Job? = null
    private val connectedOnce = kotlinx.coroutines.CompletableDeferred<Unit>()

    /** The listener connection's backend pid while connected (tests terminate it). */
    @Volatile var listenerPid: Int = -1
        private set
    val connected: Boolean get() = connectedGauge.get() == 1

    init {
        meters?.safeMeters {
            gauge("lockers.wake.listener.connected", connectedGauge) { it.get().toDouble() }
            counter("lockers.wake.listener.reconnects"); counter("lockers.wake.notify.failures")
        }
    }

    override fun wakeNow(kind: WakeKind, payload: String) {
        deliverLocal(kind, payload)
        if (closed) return
        val key = kind to payload
        // A burst of commits sends one notification per channel and payload.
        if (pending.add(key)) outbox.trySend(key)
    }

    override suspend fun start() {
        if (!started.compareAndSet(false, true)) return
        senderJob = scope.launch { sendLoop() }
        listenerThread = Thread({ listenLoop() }, "lockers-wake-listener").apply { isDaemon = true; start() }
    }

    /** Suspends until the listener has connected at least once (tests and readiness). */
    suspend fun awaitConnected() = connectedOnce.await()

    override suspend fun closeAndJoin() {
        if (closed) return
        closed = true
        outbox.close()
        senderJob?.cancelAndJoin()
        scope.coroutineContext[Job]?.cancelAndJoin()
        listener?.let { runCatching { it.close() } }
        // Ends a reconnect backoff sleep; a blocked read already ended with the closed socket.
        listenerThread?.interrupt()
        withContext(Dispatchers.IO) { runInterruptible { listenerThread?.join(JOIN_TIMEOUT_MS) } }
        sender?.let { runCatching { it.close() } }
        connectedGauge.set(0)
    }

    @Suppress("TooGenericExceptionCaught")
    private suspend fun sendLoop() {
        for (key in outbox) {
            pending.remove(key)
            try { runInterruptible { send(key.first.channel, key.second) } }
            catch (cancelled: CancellationException) { throw cancelled }
            catch (error: Exception) {
                meters?.safeMeters { counter("lockers.wake.notify.failures").increment() }
                logger.warn("pg_notify {} failed; other nodes recover through their own triggers",
                    key.first.channel, error)
                sender?.let { runCatching { it.close() } }; sender = null; senderPid = -1
            }
        }
    }

    private fun send(channel: String, payload: String) {
        val connection = sender ?: openSender().also { sender = it }
        connection.prepareStatement("SELECT pg_notify(?, ?)").use { statement ->
            statement.setString(1, channel); statement.setString(2, payload); statement.execute()
        }
    }

    @Suppress("TooGenericExceptionCaught")
    private fun openSender(): Connection {
        val connection = DriverManager.getConnection(senderUrl)
        try {
            limits.initialize(connection)
            connection.autoCommit = true
            senderPid = backendPid(connection)
            return connection
        } catch (failure: Throwable) {
            runCatching { connection.close() }; throw failure
        }
    }

    @Suppress("TooGenericExceptionCaught")
    private fun listenLoop() {
        var backoff = MIN_BACKOFF_MS
        var connectedBefore = false
        while (!closed) {
            try {
                listenOnce(reconnect = connectedBefore) { backoff = MIN_BACKOFF_MS; connectedBefore = true }
            } catch (error: Exception) {
                if (!closed) logger.warn("Wake listener disconnected; reconnecting in {} ms", backoff, error)
            }
            if (closed || !sleepQuietly(backoff + Random.nextLong(backoff / 2 + 1))) break
            backoff = minOf(backoff * 2, MAX_BACKOFF_MS)
        }
    }

    /** One listener session: connect, LISTEN, re-read local due times, then block on notifications. */
    private fun listenOnce(reconnect: Boolean, onConnected: () -> Unit) {
        val connection = DriverManager.getConnection(listenerUrl)
        listener = connection
        try {
            connection.autoCommit = true
            connection.createStatement().use { statement ->
                for (kind in WakeKind.entries) statement.execute("LISTEN ${kind.channel}")
            }
            listenerPid = backendPid(connection)
            connectedGauge.set(1)
            if (reconnect) meters?.safeMeters { counter("lockers.wake.listener.reconnects").increment() }
            onConnected()
            connectedOnce.complete(Unit)
            // LISTEN is active, so nothing committed from here on is missed. Re-read every
            // local due time to cover wakes sent while this listener was down.
            notifyReconnected()
            for (kind in WakeKind.entries) deliverLocal(kind, "")
            val pg = connection.unwrap(PGConnection::class.java)
            while (!closed) {
                // 0 waits indefinitely; never pass a polling timeout.
                pg.getNotifications(0)?.let(::deliverRemote)
            }
        } finally {
            connectedGauge.set(0); listenerPid = -1; listener = null
            runCatching { connection.close() }
        }
    }

    private fun deliverRemote(notifications: Array<PGNotification>) {
        val self = senderPid
        for (notification in notifications) {
            val kind = WakeKind.ofChannel(notification.name)
            if (notification.pid != self && kind != null) deliverLocal(kind, notification.parameter.orEmpty())
        }
    }

    companion object {
        private const val MIN_BACKOFF_MS = 250L
        private const val MAX_BACKOFF_MS = 30_000L
        private const val JOIN_TIMEOUT_MS = 5_000L
        private val LISTENER_OWNED = setOf("socketTimeout", "tcpKeepAlive", "connectTimeout")

        /** No socket read timeout (the listener blocks by design) and TCP keepalive on. */
        internal fun listenerUrl(url: String): String {
            require(url.startsWith("jdbc:postgresql:"))
            val parameters = url.substringAfter('?', "").split('&').filter { it.isNotEmpty() }.map {
                decode(it.substringBefore('=')) to decode(it.substringAfter('=', ""))
            }.filterNot { it.first in LISTENER_OWNED } +
                listOf("socketTimeout" to "0", "tcpKeepAlive" to "true", "connectTimeout" to "10")
            return url.substringBefore('?') + "?" + parameters.joinToString("&") {
                URLEncoder.encode(it.first, "UTF-8") + "=" + URLEncoder.encode(it.second, "UTF-8")
            }
        }

        private fun decode(value: String): String = URLDecoder.decode(value, "UTF-8")
    }
}

/** Sleeps on the listener thread; false when interrupted by close. */
private fun sleepQuietly(millis: Long): Boolean = try {
    Thread.sleep(millis); true
} catch (_: InterruptedException) {
    false
}

private fun backendPid(connection: Connection): Int = connection.createStatement().use { statement ->
    statement.executeQuery("SELECT pg_backend_pid()").use { rows -> rows.next(); rows.getInt(1) }
}
