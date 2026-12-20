package com.latenighthack.lockers.server.services.push.v1

import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.GlobalOpenTelemetry
import com.latenighthack.ktbuf.net.GrpcRequestContext
import com.latenighthack.ktcrypto.digest
import com.latenighthack.ktbuf.net.ServerDescriptor
import com.latenighthack.lockers.common.v1.Push
import com.latenighthack.lockers.common.v1.fromByteArray
import com.latenighthack.lockers.common.v1.toByteArray
import com.latenighthack.lockers.push.v1.*
import com.latenighthack.lockers.server.ServerCore
import com.latenighthack.lockers.server.services.push.v1.providers.PushBackendKind
import com.latenighthack.lockers.server.services.push.v1.providers.PushProvider
import com.latenighthack.lockers.server.services.push.v1.providers.PushResult
import com.latenighthack.lockers.server.services.push.v1.providers.WebPushProvider
import com.latenighthack.lockers.server.storage.v1.*
import com.latenighthack.lockers.server.tools.*
import com.latenighthack.lockers.server.tools.DueTimer
import io.micrometer.core.instrument.MeterRegistry
import com.latenighthack.lockers.observability.*
import io.micrometer.core.instrument.Tag
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.sync.withLock
import me.tatarka.inject.annotations.Component
import me.tatarka.inject.annotations.Inject
import org.slf4j.LoggerFactory
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random

@ServiceScope
@Component
abstract class PushServiceModule(@Component val serverCore: ServerCore) : GrpcRouteProvider<PushServer> {
    abstract val serverImpl: PushServiceImpl

    override val server: PushServer get() = com.latenighthack.lockers.server.services.session.v1.AuthorizedPushServer(serverImpl, serverCore.sessionProofVerifier)
    override val descriptor: ServerDescriptor = PushServer.Descriptor

    suspend fun start() {
        serverImpl.start()
    }

    fun stop() {
        serverImpl.stop()
    }
}

@Component
abstract class PushGatewayServiceModule(
    @Component val serverCore: ServerCore,
    @Component val pushServiceModule: PushServiceModule,
) : GrpcRouteProvider<PushGatewayServer> {
    override val server: PushGatewayServer get() = pushServiceModule.serverImpl
    override val descriptor: ServerDescriptor = PushGatewayServer.Descriptor
}

@Component
abstract class PushAdminServiceModule(
    @Component val serverCore: ServerCore,
    @Component val pushServiceModule: PushServiceModule,
) : GrpcRouteProvider<PushAdminServer> {
    override val server: PushAdminServer get() = pushServiceModule.serverImpl
    override val descriptor: ServerDescriptor = PushAdminServer.Descriptor
}

interface PushGatewayDiscovery {
    suspend fun findServer(sessionId: com.latenighthack.lockers.common.v1.SessionId): PushGatewayService?
}

class LocalPushGatewayDiscovery(private val pushGatewayServer: PushGatewayServer) : PushGatewayDiscovery {
    override suspend fun findServer(sessionId: com.latenighthack.lockers.common.v1.SessionId): PushGatewayService {
        return LocalPushGatewayServiceRpc(pushGatewayServer)
    }
}

/**
 * Backend-agnostic push service. It owns a durable per-(session, backend) queue
 * with retry/backoff and dispatches each row to the matching [PushProvider].
 * Registrations are stored per session as a list of backend credentials, so a
 * client can register (and rotate) an APNS token, an FCM token and a web-push
 * subscription independently.
 *
 * A push that exhausts its (persisted) attempt budget or is permanently rejected
 * is moved to a dead-letter store rather than retried forever, so one poison push
 * never starves the queue. The [PushAdminServer] surface exposes queue/dead-letter
 * depths and lets an operator drain, retry or purge.
 */
private const val LAST_BACKEND_VALUE = 3
private const val MILLIS_PER_SECOND = 1000.0
private const val OPERATIONS_TIMEOUT_MILLIS = 4_000L
private const val CLAIM_RETRY_MS = 250L

@ServiceScope
@Inject
// Composition keeps optional instrumentation alongside existing injected dependencies.
@Suppress("LongParameterList")
class PushServiceImpl(
    private val pushSessionStore: PushSessionStore,
    private val pushQueueStore: PushQueueStore,
    private val pushDeadLetterStore: PushDeadLetterStore,
    private val meterRegistry: MeterRegistry,
    private val pushProviders: List<PushProvider>,
    private val dispatch: PushDispatchConfig = PushDispatchConfig.DEFAULT,
    private val telemetry: LockersTelemetry = LockersTelemetry.NONE,
    private val coroutineContext: kotlin.coroutines.CoroutineContext = kotlin.coroutines.EmptyCoroutineContext,
    private val workTelemetry: OpenTelemetry = GlobalOpenTelemetry.get(),
) : BaseServiceImpl(), PushServer, PushGatewayServer, PushAdminServer {
    private val logger = LoggerFactory.getLogger(PushServiceImpl::class.java)

    private val providersByBackend = pushProviders.associateBy { it.backend }
    private val webPushProvider = pushProviders.filterIsInstance<WebPushProvider>().firstOrNull()

    // Caps concurrent sends per backend so a backlog burst can't open thousands of
    // simultaneous vendor calls, and one backend can't monopolize send capacity.
    private val sendSemaphores = PushBackendKind.entries.associateWith {
        Semaphore(dispatch.sendConcurrencyPerBackend.coerceAtLeast(1))
    }

    /** Committed-work notices per backend; enqueues and other nodes' wakes land here. */
    private val workAvailable = (0..LAST_BACKEND_VALUE).associateWith { Channel<Unit>(Channel.CONFLATED) }
    /** One due-time timer per backend lane: retries, leases left by a dead worker. */
    private val dueTimers = (0..LAST_BACKEND_VALUE).associateWith { DueTimer() }
    private fun signalAll() {
        workAvailable.values.forEach { it.trySend(Unit) }; dueTimers.values.forEach { it.signal() }
    }
    private val wakeSubscriptions = if (!pushQueueStore.supportsClaims) emptyList() else listOf(
        pushQueueStore.wakes.subscribe(WakeKind.PUSH) { payload ->
            val wake = DueWake.parse(payload)
            val backend = wake?.target?.toIntOrNull()
            when {
                wake == null -> signalAll()
                backend == null || backend !in 0..LAST_BACKEND_VALUE -> {}
                wake.dueAt == null -> workAvailable.getValue(backend).trySend(Unit)
                else -> dueTimers.getValue(backend).pullEarlier(wake.dueAt)
            }
        },
        pushQueueStore.wakes.onReconnect { signalAll() },
    )
    private val gauges = SnapshotRefresher("push") { collectOperations(); seedGauges() }
    private val activity =
        if (!pushQueueStore.supportsClaims) null else pushQueueStore.wakes.onActivity { gauges.touch() }
    private val processorScope = CoroutineScope(coroutineContext + Dispatchers.IO + SupervisorJob(coroutineContext[Job]) + ServiceLifecycle.context)
    private val closing = kotlinx.coroutines.sync.Mutex()
    private var closed = false
    private var started = false
    private val workerId = java.util.UUID.randomUUID().toString()
    private val localClaims = java.util.concurrent.ConcurrentHashMap<ServerPushId, PushClaim>()
    private var processorJob: Job? = null

    private val queueMetrics = QueueMetrics(meterRegistry, "provider_push")
    private val operationSnapshots = java.util.concurrent.atomic.AtomicReference<Map<Int, QueueSnapshot>>(emptyMap())
    init {
        meterRegistry.safeMeters {
            for (value in 0..LAST_BACKEND_VALUE) {
                val backend = PushBackendKind.entries.firstOrNull { it.protoValue == value }?.tag ?: "legacy"
                fun gauge(name: String, read: (QueueSnapshot) -> Double) {
                    io.micrometer.core.instrument.Gauge.builder("lockers.push.queue.$name") {
                        operationSnapshots.get()[value]?.let(read) ?: Double.NaN }
                        .tag("backend", backend).tag("scope", "shared").register(this)
                }
                fun age(at: Long?) = at?.let { maxOf(0.0,
                    (System.currentTimeMillis() - it) / MILLIS_PER_SECOND) } ?: Double.NaN
                gauge("oldest.age.seconds") { if (it.depth == 0L) 0.0 else age(it.oldestAt) }
                gauge("unknown.age") { it.unknownAge.toDouble() }
                gauge("eligible.depth") { it.eligibleDepth?.toDouble() ?: Double.NaN }
                gauge("eligible.oldest.age.seconds") { if (it.eligibleDepth == 0L) 0.0 else age(it.eligibleAt) }
            }
        }
    }
    private suspend fun collectOperations() {
        try {
            val snapshots = withTimeout(OPERATIONS_TIMEOUT_MILLIS) { pushQueueStore.snapshotsByBackend() } ?: return
            operationSnapshots.set(snapshots)
            queueMetrics.update(QueueSnapshot(snapshots.values.sumOf { it.depth }, snapshots.values.sumOf {
                it.unknownAge },
                snapshots.values.mapNotNull { it.oldestAt }.minOrNull(),
                eligibleDepth = snapshots.values.sumOf { it.eligibleDepth ?: 0 }, eligibleAt =
                    snapshots.values.mapNotNull { it.eligibleAt }.minOrNull()))
        } catch (_: TimeoutCancellationException) { meterRegistry.safeMeters {
            queueMetrics.collectionFailures.increment() } }
        catch (cancelled: CancellationException) { throw cancelled }
        catch (_: Exception) { meterRegistry.safeMeters { queueMetrics.collectionFailures.increment() } }
    }
    private val totalQueueGauge = AtomicInteger(0)
    private val queueDepth = PushBackendKind.entries.associateWith { AtomicInteger(0) }
    private val deadLetterDepth = PushBackendKind.entries.associateWith { AtomicInteger(0) }

    init {
        for (backend in PushBackendKind.entries) {
            meterRegistry.gauge("lockers.push.provider.configured", listOf(Tag.of("backend", backend.tag)), providersByBackend[backend]?.isConfigured == true) { if (it) 1.0 else 0.0 }
        }
        meterRegistry.gauge("lockers.push.queue.size", totalQueueGauge) { it.get().toDouble() }
        for ((backend, gauge) in queueDepth) {
            meterRegistry.gauge("lockers.push.queue.depth", listOf(Tag.of("backend", backend.tag)), gauge) { it.get().toDouble() }
        }
        for ((backend, gauge) in deadLetterDepth) {
            meterRegistry.gauge("lockers.push.deadletter.depth", listOf(Tag.of("backend", backend.tag)), gauge) { it.get().toDouble() }
        }
    }

    private val PushBackendKind.tag: String get() = name.lowercase()

    private fun counter(name: String, backend: PushBackendKind) =
        meterRegistry.counter(name, "backend", backend.tag)

    fun start() {
        synchronized(this) { check(!closed && !started) { "Push service already started or closed" }; started = true }
        queueMetrics.enabled.set(if (dispatch.workerEnabled) 1 else 0)
        queueMetrics.capacity.set(if (dispatch.workerEnabled) dispatch.sendConcurrencyPerBackend.coerceIn(1,
            256) * pushProviders.filter { it.isConfigured }.map { it.backend }.distinct().size + 1 else 0)
        // Gauges follow queue activity (local and other nodes' wakes); an idle queue is never read.
        gauges.start(processorScope)
        if (!dispatch.workerEnabled) {
            // API-only replica: still report depths from the shared stores, but do
            // not drain. Enabled replicas coordinate through durable claims.
            logger.info("Push worker disabled on this replica; queue drain not started")
            return
        }
        logger.info("Starting push service processor")
        check(pushQueueStore.supportsClaims) { "Push workers require a durable queue with atomic claims" }
        check(processorJob == null) { "Push processor already started" }
        // Expired pending pushes and completed-push retention run in the daily cleanup slot.
        pushQueueStore.cleanup?.start(processorScope)
        processorJob = processorScope.launch {
            coroutineScope {
                for (backend in listOf(0) + pushProviders.filter { it.isConfigured }.map { it.backend.protoValue }.distinct()) {
                    val count = if (backend == 0) 1 else dispatch.sendConcurrencyPerBackend.coerceIn(1, 256)
                    val slots = Semaphore(count)
                    val freed = Channel<Unit>(Channel.CONFLATED)
                    val claimed = Channel<PushClaim>(count)
                    repeat(count) { launch {
                        for (claim in claimed) {
                            try {
                                supervisorScope {
                                    val task = async { processPush(claim) }
                                    try { task.await() }
                                    catch (cancelled: CancellationException) { if (!currentCoroutineContext().isActive) throw cancelled }
                                    catch (error: Exception) { logger.warn("push attempt failed; claim remains recoverable", error) }
                                }
                            } finally { slots.release(); freed.trySend(Unit) }
                        }
                    } }
                    launch { claimLoop(backend, count, slots, freed, claimed) }
                }
            }
        }
    }

    /**
     * Claims while there is free capacity and due work. When a claim comes back empty, waits for a
     * wake or the earliest stored due time (a retry or a lease). Nothing polls.
     */
    @Suppress("TooGenericExceptionCaught")
    private suspend fun claimLoop(backend: Int, count: Int, slots: Semaphore, freed: Channel<Unit>,
        claimed: Channel<PushClaim>) {
        val work = workAvailable.getValue(backend)
        val timer = dueTimers.getValue(backend)
        while (currentCoroutineContext().isActive) {
            var available = 0
            repeat(count) { if (slots.tryAcquire()) available++ }
            if (available == 0) { freed.receive(); continue }
            queueMetrics.heartbeat()
            val claiming = System.nanoTime()
            val claimedAt = System.currentTimeMillis()
            val batch = try { pushQueueStore.claim(backend, workerId, claimedAt, available) }
                catch (cancelled: CancellationException) { repeat(available) { slots.release() }; throw cancelled }
                catch (error: Exception) {
                    repeat(available) { slots.release() }
                    logger.warn("push claim failed; retrying durable queue", error); delay(CLAIM_RETRY_MS); continue
                }
            meterRegistry.safeMeters { queueMetrics.claim.record(System.nanoTime() - claiming,
                TimeUnit.NANOSECONDS) }
            repeat(available - batch.size) { slots.release() }
            batch.forEach { claim -> localClaims[requireNotNull(claim.push.pushId)] = claim; claimed.send(claim) }
            if (batch.isNotEmpty()) continue
            armNextDue(backend, timer, claimedAt)
            // A pulled-in instant only shortens the wait; it needs no query.
            while (timer.await(work) == DueTimer.Wake.WAIT) currentCoroutineContext().ensureActive()
        }
    }

    @Suppress("TooGenericExceptionCaught")
    /**
     * Arms the earliest due time after [claimedAt], the instant of the claim that came back empty.
     * Reading from that instant rather than from "now" keeps a retry that fell due between the
     * claim and this read: it is no longer strictly after now, and disarm() has dropped any wake
     * that pulled it in, so it would otherwise wait for unrelated work.
     */
    private suspend fun armNextDue(backend: Int, timer: DueTimer, claimedAt: Long) {
        try {
            timer.disarm()
            timer.arm(pushQueueStore.nextDueAt(backend, claimedAt))
        } catch (cancelled: CancellationException) { throw cancelled }
        catch (error: Exception) {
            logger.warn("push due-time read failed; retrying", error)
            timer.arm(System.currentTimeMillis() + CLAIM_RETRY_MS)
        }
    }

    /** Reads queue and dead-letter depths into the gauges (on start and after activity). */
    private suspend fun seedGauges(): Long {
        val pending = pushQueueStore.pendingCounts()
        val dead = pushDeadLetterStore.counts()
        totalQueueGauge.set(pending.values.sum().coerceAtMost(Int.MAX_VALUE.toLong()).toInt())
        for (backend in PushBackendKind.entries) {
            queueDepth[backend]?.set((pending[backend.protoValue] ?: 0).coerceAtMost(Int.MAX_VALUE.toLong()).toInt())
            deadLetterDepth[backend]?.set((dead[backend.protoValue] ?: 0).coerceAtMost(Int.MAX_VALUE.toLong()).toInt())
        }
        return pending.values.sum()
    }

    fun stop() = ServiceLifecycle.blockingClose(coroutineContext) { stopAndJoin() }

    suspend fun stopAndJoin() {
        ServiceLifecycle.requireExternalClose()
        closing.withLock {
            if (closed) return
            closed = true
            queueMetrics.enabled.set(0)
            withContext(NonCancellable) {
                processorScope.coroutineContext[Job]!!.cancelAndJoin()
                var failed: Throwable? = null
                fun record(failure: Throwable) { if (failed == null) failed = failure else failed.addSuppressed(failure) }
                for (claim in localClaims.values) {
                    try { pushQueueStore.release(claim, System.currentTimeMillis()) } catch (failure: Throwable) { record(failure) }
                }
                localClaims.clear()
                pushProviders.forEach { try { it.closeAndJoin() } catch (failure: Throwable) { record(failure) } }
                wakeSubscriptions.forEach { it.close() }; activity?.close()
                workAvailable.values.forEach { it.close() }
                failed?.let { throw it }
            }
        }
    }

    private suspend fun processPush(claim: PushClaim) {
        val push = claim.push
        val pushId = push.pushId ?: return
        val started = System.nanoTime()
        queueMetrics.active.incrementAndGet()
        meterRegistry.safeMeters {
            if (claim.work.enqueuedAt > 0) {
                val waited = (System.currentTimeMillis() - claim.work.enqueuedAt).coerceAtLeast(0)
                queueMetrics.wait.record(waited, TimeUnit.MILLISECONDS)
            }
        }
        val processing = currentCoroutineContext()[Job]!!
        val heartbeat = CoroutineScope(currentCoroutineContext()).launch {
            while (isActive) {
                delay(10_000)
                if (!pushQueueStore.renew(claim, System.currentTimeMillis())) processing.cancel(CancellationException("push claim revoked"))
            }
        }
        try {
            traceWork("push.provider", listOf(claim.work.traceparent), workTelemetry) { processClaimedPush(claim) }
        } finally {
            withContext(NonCancellable) {
                queueMetrics.active.decrementAndGet()
                meterRegistry.safeMeters { queueMetrics.processing.record(System.nanoTime() - started,
                    TimeUnit.NANOSECONDS) }
                heartbeat.cancelAndJoin()
                pushQueueStore.release(claim, System.currentTimeMillis() + 250)
                localClaims.remove(pushId, claim)
            }
        }
    }

    private suspend fun processClaimedPush(claim: PushClaim) {
        val push = claim.push
        val pushId = push.pushId ?: return
        val backend = PushBackendKind.fromProtoValue(push.backend)
        if (backend == null) {
            parkUnknownBackend(claim)
            return
        }

        val provider = providersByBackend[backend]
        if (provider == null || !provider.isConfigured) {
            // Capable replicas own this lane. Configuration changes cannot discard durable work.
            pushQueueStore.release(claim, System.currentTimeMillis() + 1_000)
            return
        }

        val serverSessionId = push.sessionId ?: run { dequeue(claim); return }
        val storedRegistration = pushSessionStore.getPushInfo(serverSessionId)?.registrations?.firstOrNull { it.backend == push.backend }
        val registration = storedRegistration?.let { PushRegistration.fromByteArray(it.encodedRegistration) }
        if (registration == null) {
            logger.debug("No ${backend.name} registration for session, dropping push")
            dequeue(claim)
            return
        }

        val result = sendSemaphores.getValue(backend).withPermit {
            val startNanos = System.nanoTime()
            val sendResult = try {
                telemetry.observe(TelemetryOperation.PUSH_SEND, { when (it) { is PushResult.Accepted -> TelemetryOutcome.OK; is PushResult.Rejected -> TelemetryOutcome.REJECTED; is PushResult.Retryable -> TelemetryOutcome.ERROR } }) { withTimeoutOrNull(dispatch.sendTimeoutMs) { provider.send(registration, Push.fromByteArray(push.encodedPush)) } ?: PushResult.Retryable("Provider send deadline exceeded") }
            } catch (e: CancellationException) { throw e }
            catch (e: Exception) {
                PushResult.Retryable(e.message ?: "send threw")
            }
            recordSendDuration(backend, sendResult, System.nanoTime() - startNanos)
            sendResult
        }

        when (result) {
            is PushResult.Accepted -> {
                if (dequeue(claim)) counter("lockers.push.sent", backend).increment()
            }

            is PushResult.Rejected -> {
                counter("lockers.push.rejected", backend).increment()
                if (result.tokenInvalid) {
                    pushSessionStore.removeCredentialIfCurrent(serverSessionId, push.backend, requireNotNull(storedRegistration).encodedRegistration)
                    dequeue(claim)
                } else {
                    // A permanent, non-token failure (bad payload, etc.): park it.
                    deadLetter(claim, backend, result.reason)
                }
            }

            is PushResult.Retryable -> {
                counter("lockers.push.failed", backend).increment()
                val nextAttempt = if (push.attempt == Int.MAX_VALUE) Int.MAX_VALUE else push.attempt + 1
                if (nextAttempt < dispatch.retryPolicy.maxAttempts) {
                    counter("lockers.push.retried", backend).increment()
                    // Persist the attempt so the budget survives a restart.
                    val shift = push.attempt.coerceIn(0, MAX_BACKOFF_SHIFT)
                    val backoff = minOf(dispatch.retryPolicy.baseDelay * (1 shl shift), dispatch.retryPolicy.maxDelay)
                    retryPush(claim, nextAttempt, System.currentTimeMillis() + backoff.inWholeMilliseconds)
                } else {
                    deadLetter(claim.copy(push = push.copy(attempt = nextAttempt)), backend, result.reason)
                }
            }
        }
    }

    private suspend fun retryPush(claim: PushClaim, attempt: Int, after: Long) {
        if (pushQueueStore.retry(claim, attempt, after)) queueMetrics.event("retry")
    }

    private fun recordSendDuration(backend: PushBackendKind, result: PushResult, durationNanos: Long) {
        val outcome = when (result) {
            is PushResult.Accepted -> "accepted"
            is PushResult.Rejected -> "rejected"
            is PushResult.Retryable -> "retryable"
        }
        meterRegistry.timer("lockers.push.send.duration", "backend", backend.tag, "result", outcome)
            .record(durationNanos, TimeUnit.NANOSECONDS)
    }

    private suspend fun dequeue(claim: PushClaim): Boolean {
        val finished = pushQueueStore.finish(claim)
        if (finished) { queueMetrics.event("completion"); queueMetrics.progress() }
        return finished
    }

    private suspend fun parkUnknownBackend(claim: PushClaim) {
        val push = claim.push
        pushQueueStore.finish(claim, "Unknown push backend") {
            pushDeadLetterStore.saveDeadLetter(ServerDeadLetter(pushId = push.pushId, sessionId = push.sessionId,
                backend = push.backend, encodedPush = push.encodedPush, attempts = push.attempt,
                reason = "Unknown push backend", deadLetteredAt = System.currentTimeMillis()))
        }
    }

    private suspend fun deadLetter(claim: PushClaim, backend: PushBackendKind, reason: String) {
        val push = claim.push
        val pushId = push.pushId ?: return
        val finished = pushQueueStore.finish(claim, parkedReason = reason) {
            pushDeadLetterStore.saveDeadLetter(ServerDeadLetter {
                this.pushId = pushId
                push.sessionId?.let { this.sessionId = it }
                this.backend = push.backend
                this.encodedPush = push.encodedPush
                this.attempts = push.attempt
                this.reason = reason
                this.deadLetteredAt = System.currentTimeMillis()
            })
        }
        if (finished) {

            counter("lockers.push.deadlettered", backend).increment()
            logger.warn("Dead-lettered {} push after {} attempts", backend.name, push.attempt)
        }
    }

    override suspend fun registerSession(
        context: GrpcRequestContext,
        request: RegisterSessionRequest,
    ) = meterRegistry.trackResponse("lockers.push.register", RegisterSessionResponse::result, telemetry) {
        try {
            val rawSessionId = request.sessionId?.rawValue
            val registration = request.registration
            if (rawSessionId == null || rawSessionId.isEmpty() || registration == null) {
                return@trackResponse RegisterSessionResponse { result = RegisterSessionResponse.Result.UNKNOWN_ERROR }
            }

            val backend = PushBackendKind.of(registration)
            if (backend == null) {
                logger.warn("Registration with no backend set")
                return@trackResponse RegisterSessionResponse { result = RegisterSessionResponse.Result.UNKNOWN_ERROR }
            }

            val serverSessionId = ServerSessionId(rawSessionId)
            if (!pushSessionStore.applyCredential(serverSessionId, backend.protoValue, registration.toByteArray(), request.credentialRevision)) {
                return@trackResponse RegisterSessionResponse { result = RegisterSessionResponse.Result.UNKNOWN_ERROR }
            }
            counter("lockers.push.registrations", backend).increment()

            RegisterSessionResponse { result = RegisterSessionResponse.Result.OK }
        } catch (cancelled: CancellationException) { throw cancelled }
        catch (e: Exception) {
            logger.error("Failed to register session", e)
            RegisterSessionResponse { result = RegisterSessionResponse.Result.UNKNOWN_ERROR }
        }
    }

    override suspend fun unregisterSession(
        context: GrpcRequestContext,
        request: UnregisterSessionRequest,
    ) = meterRegistry.trackResponse("lockers.push.unregister", UnregisterSessionResponse::result, telemetry) {
        try {
            val rawSessionId = request.sessionId?.rawValue
            if (rawSessionId == null || rawSessionId.isEmpty()) {
                return@trackResponse UnregisterSessionResponse { result = UnregisterSessionResponse.Result.UNKNOWN_ERROR }
            }
            if (!pushSessionStore.applyCredential(ServerSessionId(rawSessionId), request.backend.value, null, request.credentialRevision)) {
                return@trackResponse UnregisterSessionResponse { result = UnregisterSessionResponse.Result.UNKNOWN_ERROR }
            }
            UnregisterSessionResponse { result = UnregisterSessionResponse.Result.OK }
        } catch (cancelled: CancellationException) { throw cancelled }
        catch (e: Exception) {
            logger.error("Failed to unregister session", e)
            UnregisterSessionResponse { result = UnregisterSessionResponse.Result.UNKNOWN_ERROR }
        }
    }

    override suspend fun getPushConfig(
        context: GrpcRequestContext,
        request: GetPushConfigRequest,
    ) = meterRegistry.trackResponse("lockers.push.config", GetPushConfigResponse::result, telemetry) {
        val supported = pushProviders
            .filter { it.isConfigured }
            .map { PushBackend.fromInt(it.backend.protoValue) }
        val vapid = webPushProvider?.applicationServerKey ?: ByteArray(0)

        GetPushConfigResponse {
            result = GetPushConfigResponse.Result.OK
            config = PushConfig {
                this.supported = supported
                this.vapidPublicKey = vapid
            }
        }
    }

    override suspend fun sendPush(
        context: GrpcRequestContext,
        request: SendPushRequest,
    ) = meterRegistry.trackResponse("lockers.push.sendpush", SendPushResponse::result, telemetry) {
        try {
            val rawSessionId = request.sessionId?.rawValue
            val push = request.push
            if (rawSessionId == null || rawSessionId.isEmpty() || push == null ||
                (request.deliveryId.isNotEmpty() && request.deliveryId.size !in 16..64)) {
                return@trackResponse SendPushResponse { result = SendPushResponse.Result.UNKNOWN_ERROR }
            }

            val serverSessionId = ServerSessionId(rawSessionId)
            val registrations = pushSessionStore.getPushInfo(serverSessionId)?.registrations.orEmpty()
            if (registrations.isEmpty()) {
                // No devices registered for this session — nothing to deliver.
                return@trackResponse SendPushResponse { result = SendPushResponse.Result.OK }
            }

            val encodedPush = push.toByteArray()
            for (registration in registrations) {
                val backend = PushBackendKind.fromProtoValue(registration.backend)
                val stableId = if (request.deliveryId.isEmpty()) Random.nextBytes(PUSH_ID_BYTES)
                    else com.latenighthack.ktcrypto.SHA256.digest("lockers.push.delivery.v1".encodeToByteArray() +
                        java.nio.ByteBuffer.allocate(4).putInt(rawSessionId.size).array() + rawSessionId +
                        java.nio.ByteBuffer.allocate(4).putInt(registration.backend).array() + request.deliveryId)
                val serverPush = ServerPush {
                    this.pushId = ServerPushId(stableId)
                    this.sessionId = serverSessionId
                    this.backend = registration.backend
                    this.encodedPush = encodedPush
                }
                // The committed enqueue wakes this backend's workers here and on other nodes.
                if (!pushQueueStore.enqueue(serverPush, stableIdentity = request.deliveryId.isNotEmpty())) continue
                backend?.let { counter("lockers.push.enqueued", it).increment() }
            }

            SendPushResponse { result = SendPushResponse.Result.OK }
        } catch (cancelled: CancellationException) { throw cancelled }
        catch (e: Exception) {
            logger.error("Failed to send push", e)
            SendPushResponse { result = SendPushResponse.Result.UNKNOWN_ERROR }
        }
    }

    // --- PushAdmin (internal management surface) ---

    /**
     * Defense in depth on top of binding admin to an internal port: when an admin
     * token is configured, every admin call must present it as [ADMIN_TOKEN_HEADER].
     * In-process callers (tests) run with no token configured and pass through.
     */
    private fun authorizeAdmin(context: GrpcRequestContext) {
        val required = dispatch.adminToken ?: return
        val presented = context.headers.entries
            .firstOrNull { it.key.equals(ADMIN_TOKEN_HEADER, ignoreCase = true) }
            ?.value
        if (presented != required) {
            throw SecurityException("push admin: missing or invalid $ADMIN_TOKEN_HEADER")
        }
    }

    override suspend fun getQueueStats(
        context: GrpcRequestContext,
        request: GetQueueStatsRequest,
    ): GetQueueStatsResponse {
        authorizeAdmin(context)
        val queued = pushQueueStore.pendingCounts()
        val dead = pushDeadLetterStore.counts()
        return GetQueueStatsResponse {
            this.queued = queued.values.sum()
            this.deadLettered = dead.values.sum()
            this.queuedByBackend = backendCounts(queued)
            this.deadLetteredByBackend = backendCounts(dead)
        }
    }

    override suspend fun drainQueue(
        context: GrpcRequestContext,
        request: DrainQueueRequest,
    ): DrainQueueResponse {
        authorizeAdmin(context)
        val pending = pushQueueStore.pendingCounts().values.sum()
        signalAll()
        logger.info("Drain re-fed $pending queued pushes to the processor")
        return DrainQueueResponse { drained = pending }
    }

    override suspend fun listDeadLetters(
        context: GrpcRequestContext,
        request: ListDeadLettersRequest,
    ): ListDeadLettersResponse {
        authorizeAdmin(context)
        val limit = if (request.limit <= 0) DEFAULT_DEAD_LETTER_LIMIT else request.limit.coerceAtMost(256)
        val items = pushDeadLetterStore.page(limit).first.map { it.toProto() }
        return ListDeadLettersResponse { deadLetters = items }
    }

    override suspend fun retryDeadLetters(
        context: GrpcRequestContext,
        request: RetryDeadLettersRequest,
    ): RetryDeadLettersResponse {
        authorizeAdmin(context)
        val targets = selectedDeadLetters(request.pushIds)
        var retried = 0L
        targets.collect { snapshot ->
            val pushId = snapshot.pushId ?: return@collect
            pushQueueStore.adminTransaction {
                val dead = pushDeadLetterStore.getDeadLetter(pushId) ?: return@adminTransaction
                val requeued = ServerPush(pushId = pushId, sessionId = dead.sessionId, backend = dead.backend,
                    encodedPush = dead.encodedPush, attempt = 0)
                try { pushQueueStore.savePush(requeued) }
                catch (expired: IllegalStateException) {
                    if (expired.message == "Expired push requires a new delivery identity") return@adminTransaction
                    throw expired
                }
                pushDeadLetterStore.deleteDeadLetter(pushId)
                PushBackendKind.fromProtoValue(dead.backend)?.let { counter("lockers.push.enqueued", it).increment() }
                retried++
            }
        }
        logger.info("Retried $retried dead letters")
        return RetryDeadLettersResponse { this.retried = retried }
    }

    override suspend fun purgeDeadLetters(
        context: GrpcRequestContext,
        request: PurgeDeadLettersRequest,
    ): PurgeDeadLettersResponse {
        authorizeAdmin(context)
        val targets = selectedDeadLetters(request.pushIds)
        var purged = 0L
        targets.collect { dead ->
            val pushId = dead.pushId ?: return@collect
            pushQueueStore.adminTransaction {
                if (pushDeadLetterStore.getDeadLetter(pushId) == null) return@adminTransaction
                pushQueueStore.resolveParked(pushId)
                pushDeadLetterStore.deleteDeadLetter(pushId)
                purged++
            }
        }
        logger.info("Purged $purged dead letters")
        return PurgeDeadLettersResponse { this.purged = purged }
    }

    private fun selectedDeadLetters(pushIds: List<ByteArray>): Flow<ServerDeadLetter> = flow {
        require(pushIds.size <= 256) { "At most 256 dead-letter identities per request" }
        require(pushIds.all { it.size in 1..64 }) { "Invalid dead-letter identity" }
        if (pushIds.isNotEmpty()) pushIds.forEach { id -> pushDeadLetterStore.getDeadLetter(ServerPushId(id))?.let { emit(it) } }
        else {
            var after: com.latenighthack.ktstore.LocalContinuation? = null
            do {
                val page = pushDeadLetterStore.page(128, after)
                page.first.forEach { emit(it) }
                after = page.second
            } while (after != null)
        }
    }

    private fun backendCounts(counts: Map<Int, Long>): List<BackendCount> = counts.filterValues { it > 0 }.map { (backend, count) ->
        BackendCount(backend = PushBackend.fromInt(backend), count = count)
    }

    private fun ServerDeadLetter.toProto(): DeadLetter = DeadLetter {
        this.pushId = this@toProto.pushId?.rawValue ?: ByteArray(0)
        this@toProto.sessionId?.let { this.sessionId = com.latenighthack.lockers.common.v1.SessionId(it.rawValue) }
        this.backend = PushBackend.fromInt(this@toProto.backend)
        this.push = Push.fromByteArray(this@toProto.encodedPush)
        this.attempts = this@toProto.attempts
        this.reason = this@toProto.reason
        this.deadLetteredAt = this@toProto.deadLetteredAt
    }

    companion object {
        const val ADMIN_TOKEN_HEADER = "x-admin-token"
        private const val PUSH_ID_BYTES = 32
        private const val MAX_BACKOFF_SHIFT = 6
        private const val DEFAULT_DEAD_LETTER_LIMIT = 100
    }
}
