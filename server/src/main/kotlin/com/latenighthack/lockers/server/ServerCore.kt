package com.latenighthack.lockers.server

import com.latenighthack.lockers.server.tools.QueueMetrics
import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.GlobalOpenTelemetry
import com.latenighthack.ktstore.Database
import com.latenighthack.lockers.observability.LockersTelemetry
import com.latenighthack.lockers.server.agents.LockerAgentRegistry
import com.latenighthack.lockers.server.services.push.v1.PushDeadLetterStore
import com.latenighthack.lockers.server.services.push.v1.PushDeadLetterStoreImpl
import com.latenighthack.lockers.server.services.push.v1.PushDispatchConfig
import com.latenighthack.lockers.server.services.push.v1.PushQueueStore
import com.latenighthack.lockers.server.services.push.v1.PushQueueStoreImpl
import com.latenighthack.lockers.server.services.push.v1.PushSessionStore
import com.latenighthack.lockers.server.services.push.v1.PushSessionStoreImpl
import com.latenighthack.lockers.server.services.push.v1.providers.PushProvider
import com.latenighthack.lockers.server.services.push.v1.providers.PushProviders
import com.latenighthack.lockers.server.services.room.v1.LockStore
import com.latenighthack.lockers.server.services.room.v1.LockStoreImpl
import com.latenighthack.lockers.server.services.room.v1.LockerStore
import com.latenighthack.lockers.server.services.room.v1.LockerStoreImpl
import com.latenighthack.lockers.server.services.room.v1.SubscriptionStore
import com.latenighthack.lockers.server.services.room.v1.SubscriptionStoreImpl
import com.latenighthack.lockers.server.services.session.v1.SessionInboxStore
import com.latenighthack.lockers.server.services.session.v1.SessionInboxStoreImpl
import com.latenighthack.lockers.server.services.session.v1.SessionStore
import com.latenighthack.lockers.server.services.session.v1.SessionStoreImpl
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import me.tatarka.inject.annotations.Component
import me.tatarka.inject.annotations.Provides
import me.tatarka.inject.annotations.Scope

@Scope
@Target(AnnotationTarget.CLASS, AnnotationTarget.FUNCTION, AnnotationTarget.PROPERTY_GETTER)
annotation class ServerCoreScope

/**
 * The root of the dependency-injection graph, shared by every locker service
 * module. Everything `@Provides`-ed here is injectable into any service's
 * constructor. All state is backed by the injected [Database] (in-memory in
 * tests, a persistent delegate in production).
 */
@ServerCoreScope
@Component
abstract class ServerCore(
    @get:Provides val config: LockersConfig,
    private val storageDelegate: Database
) {
    /** Embedder lifetime; owned children cancel with this parent and are joined by closeAndJoin. */
    var overrideCoroutineContext: kotlin.coroutines.CoroutineContext = kotlin.coroutines.EmptyCoroutineContext
        set(value) { check(!contextHolder.isInitialized()) { "Coroutine context must precede service construction" }; field = value }
    private val contextHolder = lazy {
        overrideCoroutineContext + kotlinx.coroutines.SupervisorJob(overrideCoroutineContext[kotlinx.coroutines.Job])
    }
    @get:Provides val coroutineContext: kotlin.coroutines.CoroutineContext get() = contextHolder.value
    suspend fun closeAndJoin() {
        try { coroutineContext[kotlinx.coroutines.Job]?.let { it.cancel(); it.join() } }
        finally { if (wakeSourceHolder.isInitialized()) wakeSourceHolder.value.closeAndJoin() }
    }

    @get:Provides var workTelemetry: OpenTelemetry = GlobalOpenTelemetry.get()

    @get:Provides val cpuAdmission by lazy { CpuAdmission(config.resourceLimits) }

    /**
     * Wakes for committed work. Defaults to Postgres `LISTEN/NOTIFY` whenever the database is a
     * [ServerStorage.postgres] handle (in every ownership mode), else in-process only. Set before
     * service construction to override (tests, custom backends).
     */
    var overrideWakeSource: com.latenighthack.lockers.server.tools.WakeSource? = null
        set(value) {
            check(!wakeSourceHolder.isInitialized()) { "Wake source must be configured before service construction" }
            field = value
        }
    private val wakeSourceHolder = lazy {
        overrideWakeSource ?: ServerStorage.postgresUrl(storageDelegate)?.let {
            com.latenighthack.lockers.server.tools.PostgresNotifyWakeSource(it, meterRegistry)
        } ?: com.latenighthack.lockers.server.tools.InProcessWakeSource()
    }
    @get:Provides val wakeSource: com.latenighthack.lockers.server.tools.WakeSource get() = wakeSourceHolder.value
    private val cleanupSlot get() = com.latenighthack.lockers.server.tools.CleanupSlot(config.cleanupSlotUtcMinutes)

    private val pushDeliveryImpl by lazy {
        com.latenighthack.lockers.server.services.session.v1.PushDeliveryStore(storageDelegate,
            QueueMetrics(meterRegistry, "push_delivery"), wakeSource, cleanupSlot) }
    @get:Provides val pushDelivery: com.latenighthack.lockers.server.services.session.v1.PushDeliveryStore? get() = pushDeliveryImpl
    private val deliveryOutboxImpl by lazy {
        com.latenighthack.lockers.server.services.room.v1.DeliveryOutboxStore(storageDelegate, metrics =
            QueueMetrics(meterRegistry, "room_delivery"), wakes = wakeSource, cleanupSlot = cleanupSlot) }
    @get:Provides val deliveryOutbox: com.latenighthack.lockers.server.services.room.v1.DeliveryOutboxStore? get() = deliveryOutboxImpl

    private val sessionStoreImpl by lazy { SessionStoreImpl(storageDelegate) }
    private val sessionInboxStoreImpl by lazy { SessionInboxStoreImpl(storageDelegate, config.resourceLimits) }
    private val subscriptionStoreImpl by lazy { SubscriptionStoreImpl(storageDelegate, config.resourceLimits) }
    private val lockerStoreImpl by lazy { LockerStoreImpl(storageDelegate, config.resourceLimits) }
    private val lockStoreImpl by lazy { LockStoreImpl(storageDelegate, config.resourceLimits) }
    private val pushSessionStoreImpl by lazy { PushSessionStoreImpl(storageDelegate) }
    private val pushQueueStoreImpl by lazy {
        PushQueueStoreImpl(storageDelegate, wakes = wakeSource, cleanupSlot = cleanupSlot)
    }
    private val pushDeadLetterStoreImpl by lazy { PushDeadLetterStoreImpl(storageDelegate) }

    @get:Provides val sessionProofVerifier by lazy { com.latenighthack.lockers.server.services.session.v1.SessionProofVerifier(storageDelegate, sessionStore, limits = config.resourceLimits, cpuAdmission = cpuAdmission) }
    @get:Provides val sessionStore: SessionStore = sessionStoreImpl
    @get:Provides val sessionInboxStore: SessionInboxStore = sessionInboxStoreImpl
    @get:Provides val subscriptionStore: SubscriptionStore = subscriptionStoreImpl
    @get:Provides val lockerStore: LockerStore = lockerStoreImpl
    @get:Provides val lockStore: LockStore = lockStoreImpl
    @get:Provides val pushStore: PushSessionStore = pushSessionStoreImpl
    // Lazy: the queue binds the wake source, which embedders may override after construction.
    @get:Provides val pushQueueStore: PushQueueStore get() = pushQueueStoreImpl
    @get:Provides val pushDeadLetterStore: PushDeadLetterStore = pushDeadLetterStoreImpl

    private val registryHolder = lazy { overrideMeterRegistry ?: SimpleMeterRegistry() }
    var overrideMeterRegistry: MeterRegistry? = null
        set(value) { check(!registryHolder.isInitialized()) { "Registry must be configured before service construction" }; field = value }
    @get:Provides val meterRegistry: MeterRegistry get() = registryHolder.value
    var overrideTelemetry: LockersTelemetry = LockersTelemetry.NONE
        set(value) { check(!setupStarted) { "Telemetry must be configured before setup" }; field = value }
    @get:Provides val telemetry: LockersTelemetry get() = overrideTelemetry
    var setupStarted: Boolean = false
        private set

    /** COUNT queries only; callers cache the snapshot outside the scrape path. */
    suspend fun backlogCounts(): Map<String, Long> = storageDelegate.transaction(
        setOf(com.latenighthack.ktstore.StoreName("delivery_outbox"), com.latenighthack.ktstore.StoreName("push_delivery_outbox"), com.latenighthack.ktstore.StoreName("push"), com.latenighthack.ktstore.StoreName("push_deadletter")),
        com.latenighthack.ktstore.TransactionMode.READ_ONLY,
    ) {
        mapOf(
            "room" to count(com.latenighthack.ktstore.StoreName("delivery_outbox"), com.latenighthack.lockers.server.services.room.v1.DeliveryOutboxStoreDefinitionV1("delivery").id.query(1)),
            "push_delivery" to count(com.latenighthack.ktstore.StoreName("push_delivery_outbox"), com.latenighthack.lockers.server.services.room.v1.DeliveryOutboxStoreDefinitionV1("push_delivery").id.query(1)),
            "push" to count(com.latenighthack.ktstore.StoreName("push"), com.latenighthack.lockers.server.services.push.v1.PushQueueStoreImplDefinitionV1.pushIdKey.query(1)),
            "deadletter" to count(com.latenighthack.ktstore.StoreName("push_deadletter"), com.latenighthack.lockers.server.services.push.v1.PushDeadLetterStoreImplDefinitionV1.pushIdKey.query(1)),
        )
    }

    /** Test seam: set before [setup] to swap the real backends for fakes. */
    var overridePushProviders: List<PushProvider>? = null
    private val _pushProviders by lazy { overridePushProviders ?: PushProviders.fromConfig(config) }
    @get:Provides val pushProviders: List<PushProvider> get() = _pushProviders

    @get:Provides val pushDispatchConfig: PushDispatchConfig = PushDispatchConfig(
        sendConcurrencyPerBackend = config.pushSendConcurrency,
        workerEnabled = config.pushWorkerEnabled,
        adminToken = config.adminToken,
    )

    /** Embedder seam: set before [setup] to plug a real agent (mirrors [overridePushProviders]). */
    var overrideAgentRegistry: LockerAgentRegistry? = null
    private val _agentRegistry by lazy { overrideAgentRegistry ?: LockerAgentRegistry.None }
    @get:Provides val agentRegistry: LockerAgentRegistry get() = _agentRegistry

    suspend fun setup() {
        setupStarted = true
        deliveryOutboxImpl.prepareStores()
        pushDeliveryImpl.outbox.prepareStores()
        sessionStoreImpl.prepare()
        sessionInboxStoreImpl.prepare()
        subscriptionStoreImpl.prepare()
        lockerStoreImpl.prepare()
        lockStoreImpl.prepare()
        pushSessionStoreImpl.prepare()
        pushQueueStoreImpl.prepare()
        pushDeadLetterStoreImpl.prepare()

        storageDelegate.open()
        sessionInboxStoreImpl.initializeAdmission()
        // LISTEN before any worker starts, so nothing another node commits from here is missed.
        wakeSource.start()
    }
}
