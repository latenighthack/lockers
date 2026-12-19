package com.latenighthack.lockers.server.tools

import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.selects.onTimeout
import kotlinx.coroutines.selects.select
import java.util.concurrent.atomic.AtomicLong

/**
 * One armed instant plus a conflated wake channel. Exactly one coroutine (the holder) waits in
 * [await]; any other code may [signal] it to re-read its due time, or [pullEarlier] the armed
 * instant without a query. Nothing runs while the timer is disarmed and unsignalled.
 *
 * The holder disarms before reading its stored due time and re-arms with [arm] afterwards, so a
 * [pullEarlier] that lands during the read is kept (the earlier instant wins) and its signal
 * makes the next [await] return at once.
 */
class DueTimer(private val clock: () -> Long = System::currentTimeMillis) {
    private val armed = AtomicLong(NONE)
    private val wakes = Channel<Unit>(Channel.CONFLATED)
    private val reread = java.util.concurrent.atomic.AtomicBoolean(false)

    /** The armed wall-clock instant, or null when disarmed. */
    val armedAt: Long? get() = armed.get().takeIf { it != NONE }

    /** Holder only: forget the armed instant before re-reading the store. */
    fun disarm() = armed.set(NONE)

    /** Holder only: arms [at] unless a concurrent [pullEarlier] already armed an earlier instant. */
    fun arm(at: Long?) {
        val target = at ?: NONE
        while (true) {
            val current = armed.get()
            if (current <= target || armed.compareAndSet(current, target)) return
        }
    }

    /** Moves the armed instant earlier (never later) and wakes the holder; false when unchanged. */
    fun pullEarlier(at: Long): Boolean {
        while (true) {
            val current = armed.get()
            if (at >= current) return false
            if (armed.compareAndSet(current, at)) { wakes.trySend(Unit); return true }
        }
    }

    /** Wakes the holder so it re-reads its due time. */
    fun signal() { reread.set(true); wakes.trySend(Unit) }

    /** Why [await] returned. */
    enum class Wake {
        /** The armed instant has been reached by the wall clock. */
        DUE,
        /** Ordinary committed work arrived on the holder's work channel. */
        WORK,
        /** [signal]: the stored due time may have changed; re-read it. */
        REREAD,
        /** Only the armed instant moved ([pullEarlier]) or the clock disagreed; wait again. */
        WAIT,
    }

    /**
     * Holder only: suspends until the armed instant passes, a signal arrives, or (when given)
     * [work] delivers. A timer that fires before the wall clock reaches the armed instant (a
     * backward clock step) returns [Wake.WAIT], so the holder re-arms without running.
     */
    @OptIn(kotlinx.coroutines.ExperimentalCoroutinesApi::class)
    suspend fun await(work: ReceiveChannel<Unit>? = null): Wake {
        val at = armed.get()
        val wait = if (at == NONE) null else at - clock()
        if (wait != null && wait <= 0) return Wake.DUE
        val woken = select {
            wakes.onReceive { Wake.WAIT }
            work?.onReceive { Wake.WORK }
            if (wait != null) onTimeout(wait) { Wake.WAIT }
        }
        val rereadRequested = reread.getAndSet(false)
        return when {
            due() -> Wake.DUE
            rereadRequested -> Wake.REREAD
            else -> woken
        }
    }

    /** Whether the wall clock has reached the armed instant. */
    fun due(): Boolean = armed.get().let { it != NONE && clock() >= it }

    private companion object { const val NONE = Long.MAX_VALUE }
}
