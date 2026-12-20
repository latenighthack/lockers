package com.latenighthack.lockers.connector.internal

import com.latenighthack.lockers.connector.LockersClientClearedException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.job
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext

/**
 * Admits caller-owned writes until an account clear closes it. Each write runs in its own scope
 * under its caller, so a discarding clear can cancel it without cancelling the caller, then wait
 * until no write can touch local storage again.
 */
internal class ClientWriteGate(
    /**
     * Receives the number of admitted writes that have not returned, each time it changes. It is
     * called under the lock that admits and releases writes, so the last value it received always
     * equals what [close] passes to its check.
     */
    private val onInFlightChanged: (Int) -> Unit = {},
) {
    private val mutex = Mutex()
    private var closed = false
    private val active = LinkedHashSet<Job>()
    private class Discarded : CancellationException("Write discarded by an account clear")

    suspend fun <T> run(block: suspend () -> T): T = admitted(block).getOrThrow()

    // The write runs inline in a scope the gate can cancel without cancelling its caller. Its own
    // outcome leaves the scope as a value, so a failure reaches the caller as the same instance.
    private suspend fun <T> admitted(block: suspend () -> T): Result<T> = try {
        coroutineScope {
            val job = coroutineContext.job
            mutex.withLock {
                if (closed) throw LockersClientClearedException()
                active += job
                onInFlightChanged(active.size)
            }
            try { capture(block) } finally {
                withContext(NonCancellable) { mutex.withLock { active -= job; onInFlightChanged(active.size) } }
            }
        }
    } catch (cancelled: CancellationException) {
        currentCoroutineContext().ensureActive()
        Result.failure(if (isDiscard(cancelled)) LockersClientClearedException(cancelled) else cancelled)
    }

    @Suppress("TooGenericExceptionCaught") // Every outcome is carried out of the scope and rethrown unchanged.
    private suspend fun <T> capture(block: suspend () -> T): Result<T> =
        try { Result.success(block()) } catch (failure: Throwable) { Result.failure(failure) }

    private fun isDiscard(failure: Throwable) = failure is Discarded || failure.cause is Discarded

    /** Closes admission, then runs [check] with the in-flight count; a throwing check reopens it. */
    suspend fun close(check: suspend (inFlight: Int) -> Unit) = mutex.withLock {
        if (!closed) {
            closed = true
            var accepted = false
            try { check(active.size); accepted = true } finally { if (!accepted) closed = false }
        }
    }

    suspend fun cancelAndJoin() {
        val writes = mutex.withLock { active.toList() }
        writes.forEach { it.cancel(Discarded()) }
        writes.joinAll()
    }
}
