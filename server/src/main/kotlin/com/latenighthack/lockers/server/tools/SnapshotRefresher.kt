package com.latenighthack.lockers.server.tools

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory

/**
 * Keeps operator gauges current without a timer. [refresh] reads the shared-store snapshots once
 * at start and then once after queue activity ([touch]), at most every [minIntervalMs]; a burst
 * of writes during that interval costs one more read. Gauges are computed from the cached
 * snapshot (time-based ages from cached instants), so a metrics scrape never does I/O, and an
 * idle database is never read.
 *
 * Activity includes wakes from other nodes, so the shared counts stay accurate in a cluster.
 */
class SnapshotRefresher(
    private val name: String,
    private val minIntervalMs: Long = MIN_INTERVAL_MS,
    private val refresh: suspend () -> Unit,
) {
    private val logger = LoggerFactory.getLogger(SnapshotRefresher::class.java)
    private val dirty = Channel<Unit>(Channel.CONFLATED)
    private var job: Job? = null

    /** Requests a refresh after a committed queue change. */
    fun touch() { dirty.trySend(Unit) }

    @Suppress("TooGenericExceptionCaught")
    fun start(scope: CoroutineScope): Job = scope.launch {
        while (true) {
            try { refresh() }
            catch (cancelled: CancellationException) { throw cancelled }
            catch (error: Exception) { logger.debug("{} gauge refresh failed", name, error) }
            // Writes during the interval are conflated into one more refresh; idle waits forever.
            delay(minIntervalMs)
            dirty.receive()
        }
    }.also { job = it }

    companion object { const val MIN_INTERVAL_MS = 5_000L }
}
