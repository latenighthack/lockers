package com.latenighthack.lockers.server.tools

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory

/** The daily UTC slot in which retention and expiry work may run. */
data class CleanupSlot(val minuteOfDayUtc: Int = DEFAULT_MINUTE) {
    init { require(minuteOfDayUtc in 0 until MINUTES_PER_DAY) { "Cleanup slot must be a UTC time of day" } }

    /** The first slot instant at or after [at]. */
    fun onOrAfter(at: Long): Long {
        val offset = minuteOfDayUtc * MINUTE_MS
        val day = Math.floorDiv(at - offset, DAY_MS)
        val slot = day * DAY_MS + offset
        return if (slot >= at) slot else slot + DAY_MS
    }

    companion object {
        const val DAY_MS = 24L * 60 * 60 * 1000
        private const val MINUTE_MS = 60_000L
        private const val HOURS_PER_DAY = 24
        private const val MINUTES_PER_HOUR = 60
        private const val MINUTES_PER_DAY = HOURS_PER_DAY * MINUTES_PER_HOUR
        private const val DEFAULT_MINUTE = 4 * MINUTES_PER_HOUR
        val DEFAULT = CleanupSlot()

        /** Parses `HH:MM` (UTC). */
        fun parse(value: String): CleanupSlot {
            val parts = value.trim().split(':')
            require(parts.size == 2) { "Cleanup slot must be HH:MM (UTC)" }
            val hours = parts[0].toInt(); val minutes = parts[1].toInt()
            require(hours in 0 until HOURS_PER_DAY && minutes in 0 until MINUTES_PER_HOUR) {
                "Cleanup slot must be HH:MM (UTC)"
            }
            return CleanupSlot(hours * MINUTES_PER_HOUR + minutes)
        }
    }
}

/**
 * Runs one store's retention routine at most once per day, in [slot], and only when something
 * has expired. The only live state is a [DueTimer] armed for a slot instant: the first slot on or
 * after the store's next expiry, or, when nothing is waiting to expire, the next slot (a single
 * daily re-read that also covers rows other nodes created). Writes that create rows needing
 * cleanup call [expiresAt] with the row's expiry, which can only move the timer earlier and never
 * issues a query.
 */
@Suppress("LongParameterList")
class DailyCleanup(
    private val name: String,
    private val slot: CleanupSlot,
    private val clock: () -> Long = System::currentTimeMillis,
    /** Earliest instant at which some row becomes eligible for cleanup; null when none. */
    private val nextExpiryAt: suspend () -> Long?,
    /** One bounded page of cleanup; returns the rows it removed or parked (a short page ends the run). */
    private val page: suspend (now: Long) -> Int,
    private val pageSize: Int = PAGE_SIZE,
    private val onRun: (rows: Long) -> Unit = {},
) {
    private val logger = LoggerFactory.getLogger(DailyCleanup::class.java)
    val timer = DueTimer(clock)
    private var job: Job? = null
    @Volatile private var lastSlot = Long.MIN_VALUE
    /** Slots that fired with nothing expired (a re-read only, no cleanup run). */
    @Volatile var skipped = 0
        private set
    /** Cleanup runs (slots that found expired rows). */
    @Volatile var runs = 0
        private set

    /** The slot instant this cleanup is armed for, or null when nothing is waiting to expire. */
    val armedAt: Long? get() = timer.armedAt

    /** Records that a row will need cleanup at [expiry]; pulls the timer earlier only. */
    fun expiresAt(expiry: Long) { timer.pullEarlier(slotFor(expiry)) }

    private fun slotFor(expiry: Long): Long = slot.onOrAfter(maxOf(expiry, lastSlot + 1))

    fun start(scope: CoroutineScope) {
        if (job?.isActive == true) return
        job = scope.launch { run() }
    }

    suspend fun closeAndJoin() { job?.cancelAndJoin(); job = null }

    private suspend fun rearm() {
        timer.disarm()
        timer.arm(slotFor(nextExpiryAt() ?: (clock() + 1)))
    }

    private suspend fun run() {
        rearmOrNextSlot(clock())
        while (currentCoroutineContext().isActive) {
            // A pulled-earlier instant or a clock step is re-evaluated against the wall clock.
            when (timer.await()) {
                DueTimer.Wake.DUE -> fireIfDue()
                DueTimer.Wake.REREAD -> guarded("could not read its next expiry") { rearm() }
                else -> Unit
            }
        }
    }

    private suspend fun fireIfDue() {
        val now = clock()
        val due = timer.armedAt ?: return
        if (now < due) return
        // The slot that has most recently begun; rows expiring after it wait for the next one.
        lastSlot = slot.onOrAfter(now).let { if (it > now) it - CleanupSlot.DAY_MS else it }
        guarded("failed; retrying at the next slot") {
            if (nextExpiryAt()?.let { it <= now } == true) runOnce(now) else skipped++
        }
        rearmOrNextSlot(now)
    }

    private suspend fun rearmOrNextSlot(now: Long) {
        if (!guarded("could not read its next expiry; retrying at the next slot") { rearm() }) {
            timer.disarm(); timer.arm(slot.onOrAfter(now + 1))
        }
    }

    /** Runs [block], logging a failure; cleanup never ends its loop over one bad read. */
    @Suppress("TooGenericExceptionCaught")
    private suspend fun guarded(what: String, block: suspend () -> Unit): Boolean = try {
        block(); true
    } catch (cancelled: CancellationException) {
        throw cancelled
    } catch (error: Exception) {
        logger.warn("Cleanup {} {}", name, what, error); false
    }

    /** Runs bounded pages until one comes back short; rows a page skips wait for the next slot. */
    suspend fun runOnce(now: Long = clock()): Long {
        var total = 0L
        while (true) {
            val handled = page(now)
            total += handled
            if (handled < pageSize) break
        }
        runs++
        onRun(total)
        logger.debug("cleanup {} removed_or_parked={}", name, total)
        return total
    }

    companion object { const val PAGE_SIZE = 128 }
}
