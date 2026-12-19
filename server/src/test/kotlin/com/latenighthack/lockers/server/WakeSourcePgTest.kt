package com.latenighthack.lockers.server

import com.latenighthack.ktstore.Database
import com.latenighthack.ktstore.JdbcDriver
import com.latenighthack.ktstore.ReadCacheConfiguration
import com.latenighthack.ktstore.SqlStoreDelegate
import com.latenighthack.lockers.common.v1.Event
import com.latenighthack.lockers.common.v1.EventId
import com.latenighthack.lockers.common.v1.RoomId
import com.latenighthack.lockers.common.v1.SessionId
import com.latenighthack.lockers.room.v1.PostLockerChangesRequest
import com.latenighthack.lockers.room.v1.PostLockerChangesResponse
import com.latenighthack.lockers.server.claim.JdbcRoomClaimStore
import com.latenighthack.lockers.server.claim.JdbcSessionGatewayStore
import com.latenighthack.lockers.server.claim.ClaimJdbcPool
import com.latenighthack.lockers.server.claim.PgTestGate
import com.latenighthack.lockers.server.claim.startClaimNode
import com.latenighthack.lockers.server.services.push.v1.PushDeadLetterStoreImpl
import com.latenighthack.lockers.server.services.push.v1.PushDispatchConfig
import com.latenighthack.lockers.server.services.push.v1.PushQueueStoreImpl
import com.latenighthack.lockers.server.services.push.v1.PushServiceImpl
import com.latenighthack.lockers.server.services.push.v1.PushSessionStoreImpl
import com.latenighthack.lockers.server.services.room.v1.AgentWorkState
import com.latenighthack.lockers.server.services.room.v1.AgentWorkflow
import com.latenighthack.lockers.server.services.room.v1.DeliveryOutboxStore
import com.latenighthack.lockers.server.services.room.v1.DeliveryWorker
import com.latenighthack.lockers.server.services.room.v1.FencedSqlDriver
import com.latenighthack.lockers.server.services.room.v1.LocalRoomOwnership
import com.latenighthack.lockers.server.services.room.v1.OutboxPolicy
import com.latenighthack.lockers.server.services.session.v1.SessionGatewayDiscovery
import com.latenighthack.lockers.server.services.session.v1.SessionGatewayGroup
import com.latenighthack.lockers.server.storage.v1.ServerPush
import com.latenighthack.lockers.server.storage.v1.ServerPushId
import com.latenighthack.lockers.server.storage.v1.ServerSessionId
import com.latenighthack.lockers.server.tools.CountingStoreDelegate
import com.latenighthack.lockers.server.tools.InProcessWakeSource
import com.latenighthack.lockers.server.tools.MeasuredStoreDelegate
import com.latenighthack.lockers.server.tools.PostgresNotifyWakeSource
import com.latenighthack.lockers.server.tools.WakeKind
import com.latenighthack.lockers.server.tools.WakeSource
import com.latenighthack.lockers.server.tools.toHex
import com.latenighthack.lockers.session.v1.PostEventRequest
import com.latenighthack.lockers.session.v1.PostEventResponse
import com.latenighthack.lockers.session.v1.PostEventsRequest
import com.latenighthack.lockers.session.v1.PostEventsResponse
import com.latenighthack.lockers.session.v1.SessionGatewayService
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import java.sql.DriverManager
import java.util.concurrent.ConcurrentLinkedQueue
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * Cross-node wakes over Postgres `LISTEN/NOTIFY`: two nodes share one database, each with its own
 * connections and wake source. Nothing polls, so every cross-node handoff below would stall
 * without the notification (or a recovery trigger).
 */
class WakeSourcePgTest {
    private lateinit var base: String
    private lateinit var schema: String
    private lateinit var url: String
    private val closers = mutableListOf<suspend () -> Unit>()
    private val room = RoomId(byteArrayOf(8, 8))
    private val session = SessionId(byteArrayOf(3))
    private val tick = 500L

    @BeforeTest fun setUp() {
        base = PgTestGate.urlOrSkip()
        schema = "wake_${System.nanoTime()}"
        DriverManager.getConnection(base).use { it.createStatement().use { s -> s.execute("CREATE SCHEMA $schema") } }
        url = base + (if ('?' in base) "&" else "?") + "currentSchema=$schema"
    }

    @AfterTest fun tearDown(): Unit = runBlocking {
        closers.asReversed().forEach { runCatching { it() } }
        if (::schema.isInitialized) DriverManager.getConnection(base).use {
            it.createStatement().use { s -> s.execute("DROP SCHEMA $schema CASCADE") }
        }
    }

    private inner class Node(val wakes: WakeSource = PostgresNotifyWakeSource(url, SimpleMeterRegistry())) {
        val counter: CountingStoreDelegate
        val db: Database
        val outbox: DeliveryOutboxStore
        init {
            val configuration = ServerStorage.configuration("lockers-server").copy(externalTables =
                setOf("room_claim", "room_claim_capacity", "session_gateway", "shard_map", "shard_fence"))
            val driver = FencedSqlDriver(JdbcDriver(url.removePrefix("jdbc:postgresql:"), "postgresql"))
            counter = CountingStoreDelegate(MeasuredStoreDelegate(SqlStoreDelegate(driver, "BYTEA", configuration)))
            db = Database(configuration, counter, ReadCacheConfiguration.Disabled)
            outbox = DeliveryOutboxStore(db, wakes = wakes)
            closers.add { db.close() }
            closers.add { wakes.closeAndJoin() }
        }
        suspend fun open(): Node {
            outbox.prepareStores(); PushQueueStoreImpl(db).prepare(); PushDeadLetterStoreImpl(db).prepare()
            PushSessionStoreImpl(db).prepare()
            db.open(); wakes.start()
            (wakes as? PostgresNotifyWakeSource)?.let { withTimeout(5_000) { it.awaitConnected() } }
            return this
        }
    }

    private class Gateway : SessionGatewayService {
        val accepted = ConcurrentLinkedQueue<Long>()
        override suspend fun postEvent(request: PostEventRequest) =
            postEvents(PostEventsRequest(listOf(request))).results.single()
        override suspend fun postEvents(request: PostEventsRequest): PostEventsResponse {
            accepted.add(System.currentTimeMillis())
            return PostEventsResponse(request.groups.map { PostEventResponse() })
        }
        suspend fun await(count: Int, timeoutMs: Long): Long? = withTimeoutOrNull(timeoutMs) {
            while (accepted.size < count) delay(5); accepted.last()
        }
    }
    private fun discovery(gateway: SessionGatewayService) = object : SessionGatewayDiscovery {
        override suspend fun findServer(sessionId: SessionId) = gateway
        override suspend fun resolveGroups(sessionIds: List<SessionId>) =
            listOf(SessionGatewayGroup(sessionIds, gateway))
    }
    private fun event(n: Int) = Event(roomId = room, eventId = EventId(byteArrayOf(5, n.toByte())))
    private fun worker(node: Node, gateway: Gateway) = DeliveryWorker(node.outbox, discovery(gateway)).also {
        it.start(); closers.add { it.closeAndJoin() }
    }

    @Test fun `one node's commit wakes delivery, push, agent work and session close on another`(): Unit = runBlocking {
        val a = Node().open(); val b = Node().open()
        val gateway = Gateway(); worker(a, gateway)
        delay(300)
        // Delivery: B has no worker; A idles with no polls and delivers B's commit within a tick.
        a.counter.reset(); delay(1_000)
        assertEquals(0, a.counter.snapshot().backgroundOps, "idle node A: ${a.counter.snapshot()}")
        val committed = System.currentTimeMillis()
        b.outbox.commit(room, listOf(session), listOf(event(1))) { }
        val delivered = assertNotNull(gateway.await(1, 5_000))
        assertTrue(delivered - committed <= tick, "cross-node delivery took ${delivered - committed} ms")

        // Push: an enqueue on B wakes A's backend lane. Backend 0 has no provider, so A parks it.
        val pushes = PushServiceImpl(PushSessionStoreImpl(a.db), PushQueueStoreImpl(a.db, wakes = a.wakes),
            PushDeadLetterStoreImpl(a.db), SimpleMeterRegistry(), emptyList(), PushDispatchConfig.DEFAULT)
        pushes.start(); closers.add { pushes.stopAndJoin() }
        delay(300)
        val dead = PushDeadLetterStoreImpl(b.db)
        val pushed = System.currentTimeMillis()
        val push = ServerPush(pushId = ServerPushId(ByteArray(32) { 1 }), sessionId = ServerSessionId(session.rawValue),
            backend = 0)
        assertTrue(PushQueueStoreImpl(b.db, wakes = b.wakes).enqueue(push, stableIdentity = false))
        withTimeout(5_000) { while (dead.counts()[0] != 1L) delay(10) }
        assertTrue(System.currentTimeMillis() - pushed <= tick + 200, "cross-node push wake")

        // Agent work: B journals work and wakes discovery (as RoomServiceImpl does after commit).
        val ran = CompletableDeferred<Long>()
        val parent = Job(); closers.add { parent.cancelAndJoin() }
        val workflow = AgentWorkflow(a.outbox, LocalRoomOwnership(), "fixture/v1", { work, _ ->
            ran.complete(System.currentTimeMillis())
            a.outbox.agentWork.complete(work, AgentWorkState.APPLIED, PostLockerChangesResponse()) { }
        }, parent)
        workflow.start(); closers.add { workflow.closeAndJoin() }
        delay(300)
        val journaled = System.currentTimeMillis()
        b.outbox.atomic(room) {
            val request = PostLockerChangesRequest(roomId = room, writeRequestId = ByteArray(16) { 6 })
            b.outbox.agentWork.create(room, request, PostLockerChangesResponse(agentPending = true), "fixture/v1", 1)
        }
        b.wakes.wakeNow(WakeKind.AGENT)
        assertTrue(withTimeout(5_000) { ran.await() } - journaled <= tick, "cross-node agent wake")

        // Session destroy: the destroyed id reaches A's listener.
        val closed = CompletableDeferred<String>()
        a.wakes.subscribe(WakeKind.SESSION) { closed.complete(it) }
        b.wakes.wake(WakeKind.SESSION, session.rawValue.toHex())
        assertEquals(session.rawValue.toHex(), withTimeout(tick) { closed.await() })
    }

    @Test fun `a wake reaches other nodes only after commit, never after rollback`(): Unit = runBlocking {
        val a = Node().open(); val b = Node().open()
        val seen = ConcurrentLinkedQueue<Pair<Long, Int>>()
        a.wakes.subscribe(WakeKind.DELIVERY) { payload ->
            // Read on wake, exactly as a worker would: the write must already be visible.
            if (payload == "room") seen.add(System.currentTimeMillis() to runBlocking { a.outbox.pendingCount() })
        }
        var returned = 0L
        b.outbox.atomic(room) {
            b.outbox.commit(room, listOf(session), listOf(event(1))) { }
            delay(300) // the enclosing room transaction is still open
            returned = System.currentTimeMillis()
        }
        withTimeout(5_000) { while (seen.isEmpty()) delay(5) }
        val (at, pending) = seen.single()
        assertTrue(at >= returned, "woken ${returned - at} ms before commit")
        assertEquals(1, pending, "the woken node read before the write was visible")

        seen.clear()
        assertFailsWith<IllegalStateException> {
            b.outbox.atomic(room) {
                b.outbox.commit(room, listOf(session), listOf(event(2))) { }
                error("rollback")
            }
        }
        delay(tick)
        assertTrue(seen.isEmpty(), "a rolled-back write sent a wake")
        assertEquals(1, a.outbox.pendingCount())
    }

    @Test fun `work from a node that dies before NOTIFY is recovered by a trigger`(): Unit = runBlocking {
        val a = Node().open()
        val b = Node(wakes = InProcessWakeSource()).open() // commits, but never notifies: it "crashed"
        val gateway = Gateway(); worker(a, gateway)
        delay(300)
        b.outbox.commit(room, listOf(session), listOf(event(1))) { }
        assertNull(gateway.await(1, 700), "nothing polls, so A has not seen the orphaned commit")
        // Claim takeover (a steal or demotion) signals every local queue.
        a.wakes.wakeAllLocal()
        assertNotNull(gateway.await(1, tick))
        delay(300) // A finishes draining and goes idle
        // B's restart: its startup drain finds work it committed and never announced.
        b.outbox.commit(room, listOf(session), listOf(event(2))) { }
        val restarted = Gateway(); worker(b, restarted)
        assertNotNull(restarted.await(1, tick + 300))
        assertEquals(1, gateway.accepted.size)
    }

    @Test fun `a dropped listener reconnects, re-reads, and records the outage`(): Unit = runBlocking {
        val registry = SimpleMeterRegistry()
        val listening = PostgresNotifyWakeSource(url, registry)
        val a = Node(listening).open(); val b = Node().open()
        val gateway = Gateway(); worker(a, gateway)
        delay(300)
        assertEquals(1.0, registry.get("lockers.wake.listener.connected").gauge().value())
        val pid = listening.listenerPid
        DriverManager.getConnection(url).use { connection ->
            connection.createStatement().use { it.execute("SELECT pg_terminate_backend($pid)") }
        }
        withTimeout(2_000) { while (listening.connected) delay(5) }
        assertEquals(0.0, registry.get("lockers.wake.listener.connected").gauge().value())
        // Committed while A is deaf: Postgres does not queue this notification for A.
        b.outbox.commit(room, listOf(session), listOf(event(1))) { }
        assertNotNull(gateway.await(1, 5_000), "A drains missed work on reconnect")
        assertTrue(listening.connected)
        assertNotEquals(pid, listening.listenerPid)
        assertEquals(1.0, registry.get("lockers.wake.listener.connected").gauge().value())
        assertEquals(1.0, registry.get("lockers.wake.listener.reconnects").counter().count())
    }

    @Test fun `a failed pg_notify never fails the write and is counted`(): Unit = runBlocking {
        val registry = SimpleMeterRegistry()
        val unreachable = PostgresNotifyWakeSource("jdbc:postgresql://127.0.0.1:1/none?connectTimeout=1", registry)
        closers.add { unreachable.closeAndJoin() }
        unreachable.start()
        val local = CompletableDeferred<String>()
        unreachable.subscribe(WakeKind.DELIVERY) { local.complete(it) }
        unreachable.wakeNow(WakeKind.DELIVERY, "room")
        assertEquals("room", withTimeout(1_000) { local.await() }, "local workers are still woken")
        withTimeout(10_000) { while (registry.counter("lockers.wake.notify.failures").count() < 1.0) delay(20) }
        assertFalse(unreachable.connected)
    }

    @Test fun `idle claim-mode nodes make no store calls and shared cleanups stay consistent`(): Unit = runBlocking {
        val pool = ClaimJdbcPool(url); closers.add { pool.close() }
        JdbcRoomClaimStore(pool).prepare(); JdbcSessionGatewayStore(pool).prepare()
        val nodes = (1..2).map { n ->
            val node = Node()
            val claimNode = startClaimNode("node$n", node.db, JdbcRoomClaimStore(pool), JdbcSessionGatewayStore(pool),
                ttlMs = 2_000, renewMs = 500) { core ->
                core.overrideWakeSource = node.wakes; core.overridePushProviders = emptyList()
            }
            closers.add { claimNode.stopGracefully() }
            node
        }
        delay(1_000)
        nodes.forEach { it.counter.reset() }
        delay(3_000)
        // Claim renewals use the claim pool; the store itself is silent.
        for (node in nodes) assertEquals(0, node.counter.snapshot().backgroundOps + node.counter.snapshot().requestOps,
            "idle cluster node: ${node.counter.snapshot()}")

        // Three resolved entries past retention; both nodes clean up in the same slot.
        var now = 1L
        val policy = OutboxPolicy(retryWindowMs = 10, completedRetentionMs = 20, retainedPerRoom = 4,
            retainedGlobal = 4)
        val stores = nodes.map { DeliveryOutboxStore(it.db, policy = policy, clock = { now }) }
        repeat(3) { n -> stores[0].commit(RoomId(byteArrayOf(n.toByte())), listOf(session), listOf(event(10 + n))) { } }
        now = 50
        repeat(3) { stores[0].claim("owner", now) }
        stores[0].parked().forEach { assertTrue(stores[0].resolveParked(it.eventId)) }
        now = 100_000
        coroutineScope { stores.map { async(Dispatchers.IO) { it.cleanup.runOnce(now) } }.awaitAll() }
        assertTrue(stores[0].parked().isEmpty())
        // The global counter was decremented once per removed row: exactly four slots are free.
        repeat(4) { n ->
            stores[1].commit(RoomId(byteArrayOf(20, n.toByte())), listOf(session), listOf(event(20 + n))) { }
        }
        assertFailsWith<IllegalStateException> {
            stores[1].commit(RoomId(byteArrayOf(30)), listOf(session), listOf(event(30))) { }
        }
    }
}
