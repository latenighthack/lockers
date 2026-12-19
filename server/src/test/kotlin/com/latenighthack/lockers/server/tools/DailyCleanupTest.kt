package com.latenighthack.lockers.server.tools

import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** Daily cleanup scheduling and the due-time timer, on a virtual clock. */
@OptIn(ExperimentalCoroutinesApi::class)
class DailyCleanupTest {
    private val day = CleanupSlot.DAY_MS
    private val hour = 60 * 60 * 1000L
    // 2026-12-02T00:00Z: slots at 04:00Z.
    private val midnight = 1_796_169_600_000L.also { require(it % day == 0L) }

    private class Fixture(val scope: TestScope, val base: Long) {
        var offset = 0L
        val clock = { base + scope.testScheduler.currentTime + offset }
        /** Expiry instants of rows that exist; a page removes those at or before `now`. */
        val expiries = mutableListOf<Long>()
        var reads = 0
        var pages = 0
        val cleanup = DailyCleanup("test", CleanupSlot.DEFAULT, clock,
            nextExpiryAt = { reads++; expiries.minOrNull() },
            page = { now ->
                pages++
                val due = expiries.filter { it <= now }.take(DailyCleanup.PAGE_SIZE)
                due.forEach { expiries.remove(it) }
                due.size
            })
    }

    private fun TestScope.fixture(at: Long = midnight) = Fixture(this, at)

    @Test fun `slots fall on the configured UTC minute`() {
        val slot = CleanupSlot.DEFAULT
        assertEquals(midnight + 4 * hour, slot.onOrAfter(midnight))
        assertEquals(midnight + 4 * hour, slot.onOrAfter(midnight + 4 * hour))
        assertEquals(midnight + day + 4 * hour, slot.onOrAfter(midnight + 4 * hour + 1))
        assertEquals(CleanupSlot(23 * 60 + 30), CleanupSlot.parse("23:30"))
    }

    @Test fun `an empty store arms only the next slot and fires no run there`() = runTest {
        val f = fixture()
        f.cleanup.start(backgroundScope); runCurrent()
        assertEquals(midnight + 4 * hour, f.cleanup.armedAt)
        assertEquals(1, f.reads)
        advanceTimeBy(10 * day); runCurrent()
        // One re-read per slot, never a cleanup page.
        assertEquals(0, f.pages)
        assertEquals(0, f.cleanup.runs)
        assertEquals(10, f.cleanup.skipped)
        assertEquals(midnight + 10 * day + 4 * hour, f.cleanup.armedAt)
    }

    @Test fun `expired rows are removed at the first slot after expiry with no traffic`() = runTest {
        val f = fixture()
        // 300 rows expire at 10:00 on day 3: two and a half pages, cleared in one run.
        repeat(300) { f.expiries.add(midnight + 3 * day + 10 * hour) }
        f.cleanup.start(backgroundScope); runCurrent()
        assertEquals(midnight + 4 * day + 4 * hour, f.cleanup.armedAt)
        advanceTimeBy(4 * day + 4 * hour - 1); runCurrent()
        assertEquals(0, f.pages, "no cleanup query outside the slot")
        advanceTimeBy(2); runCurrent()
        assertTrue(f.expiries.isEmpty())
        assertEquals(1, f.cleanup.runs)
        assertEquals(3, f.pages)
    }

    @Test fun `steady completions across a day run cleanup once per day`() = runTest {
        val f = fixture()
        f.cleanup.start(backgroundScope); runCurrent()
        // A completion every hour for three days, each expiring a day later.
        repeat(72) { n ->
            val expiry = f.clock() + day
            f.expiries.add(expiry)
            val reads = f.reads
            f.cleanup.expiresAt(expiry)
            assertEquals(reads, f.reads, "a completion never queries")
            advanceTimeBy(hour); runCurrent()
        }
        advanceTimeBy(2 * day); runCurrent()
        assertTrue(f.expiries.isEmpty())
        // Completions span days 0-2 and expire a day later: one run per slot, days 1 through 4.
        assertEquals(4, f.cleanup.runs)
    }

    @Test fun `a completion only moves the timer earlier`() = runTest {
        val f = fixture()
        f.expiries.add(midnight + 5 * day)
        f.cleanup.start(backgroundScope); runCurrent()
        val armed = f.cleanup.armedAt
        assertEquals(midnight + 5 * day + 4 * hour, armed)
        f.cleanup.expiresAt(midnight + 9 * day); runCurrent()
        assertEquals(armed, f.cleanup.armedAt)
        f.cleanup.expiresAt(midnight + 2 * day); runCurrent()
        assertEquals(midnight + 2 * day + 4 * hour, f.cleanup.armedAt)
        assertEquals(1, f.reads, "moving the timer issues no query")
    }

    @Test fun `a forward clock step runs overdue cleanup at the next check`() = runTest {
        val f = fixture()
        f.expiries.add(midnight + hour)
        f.cleanup.start(backgroundScope); runCurrent()
        assertEquals(midnight + 4 * hour, f.cleanup.armedAt)
        f.offset = 2 * day // the wall clock jumps; the monotonic timer still waits
        runCurrent()
        assertEquals(0, f.cleanup.runs)
        f.cleanup.timer.signal(); runCurrent()
        assertEquals(1, f.cleanup.runs)
        assertTrue(f.expiries.isEmpty())
    }

    @Test fun `a backward clock step re-arms without running`() = runTest {
        val f = fixture()
        f.expiries.add(midnight + hour)
        f.cleanup.start(backgroundScope); runCurrent()
        f.offset = -6 * hour // the timer fires, but the wall clock has not reached the slot
        advanceTimeBy(4 * hour + 1); runCurrent()
        assertEquals(0, f.cleanup.runs)
        assertEquals(midnight + 4 * hour, f.cleanup.armedAt)
        assertEquals(1, f.expiries.size)
        advanceTimeBy(6 * hour); runCurrent()
        assertEquals(1, f.cleanup.runs)
    }

    @Test fun `a pulled-in instant wins over a concurrent re-arm`() {
        val timer = DueTimer { 0 }
        timer.disarm()
        assertTrue(timer.pullEarlier(100))
        timer.arm(500) // the holder's read did not see the pulled-in write
        assertEquals(100, timer.armedAt)
        assertFalse(timer.pullEarlier(200))
        timer.arm(null)
        assertEquals(100, timer.armedAt)
    }
}
