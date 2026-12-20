package com.latenighthack.lockers.connector.internal

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/**
 * Completes this flow once [retired] becomes true, including while upstream is suspended. Nothing
 * is emitted after [retired] is observed, and a flow collected after retirement completes empty.
 *
 * Upstream runs inline in the collector, so an emission still returns only after the collector has
 * handled the value (durable readers save their cursor after that). Retirement never cancels a
 * collector in the middle of handling a value: it waits for that emission to return.
 */
internal fun <T> Flow<T>.endWhenRetired(retired: StateFlow<Boolean>): Flow<T> {
    val upstream = this
    return flow {
        if (retired.value) return@flow
        val emission = Mutex()
        try {
            coroutineScope {
                val scope = this
                val stopper = launch { retired.first { it }; emission.withLock { scope.cancel() } }
                upstream.collect { value ->
                    emission.withLock { if (!retired.value) emit(value) }
                    if (retired.value) scope.cancel()
                }
                stopper.cancel()
            }
        } catch (cancelled: CancellationException) {
            currentCoroutineContext().ensureActive()
            if (!retired.value) throw cancelled
        }
    }
}
