package com.latenighthack.lockers.server

import com.latenighthack.ktstore.Database
import com.latenighthack.ktstore.InMemoryStoreDelegate
import com.latenighthack.ktstore.ReadCacheConfiguration
import com.latenighthack.lockers.common.v1.Event
import com.latenighthack.lockers.common.v1.EventId
import com.latenighthack.lockers.common.v1.RoomId
import com.latenighthack.lockers.common.v1.SessionId
import com.latenighthack.lockers.room.v1.PostLockerChangesRequest
import com.latenighthack.lockers.room.v1.PostLockerChangesResponse
import com.latenighthack.lockers.server.services.push.v1.PushDeadLetterStoreImpl
import com.latenighthack.lockers.server.services.push.v1.PushQueueStoreImpl
import com.latenighthack.lockers.server.services.push.v1.PushRetentionPolicy
import com.latenighthack.lockers.server.services.room.v1.AgentWorkState
import com.latenighthack.lockers.server.services.room.v1.AgentWorkflow
import com.latenighthack.lockers.server.services.room.v1.DeliveryOutboxStore
import com.latenighthack.lockers.server.services.room.v1.DeliveryWorker
import com.latenighthack.lockers.server.services.room.v1.FencedMemoryDelegate
import com.latenighthack.lockers.server.services.room.v1.LocalRoomOwnership
import com.latenighthack.lockers.server.services.room.v1.OutboxPolicy
import com.latenighthack.lockers.server.services.session.v1.SessionGatewayDiscovery
import com.latenighthack.lockers.server.services.session.v1.SessionGatewayGroup
import com.latenighthack.lockers.server.storage.v1.ServerPush
import com.latenighthack.lockers.server.storage.v1.ServerPushId
import com.latenighthack.lockers.server.storage.v1.ServerSessionId
import com.latenighthack.lockers.server.tools.CleanupSlot
import com.latenighthack.lockers.server.tools.CountingStoreDelegate
import com.latenighthack.lockers.server.tools.MeasuredStoreDelegate
import com.latenighthack.lockers.server.tools.SnapshotRefresher
import com.latenighthack.lockers.session.v1.PostEventRequest
import com.latenighthack.lockers.session.v1.PostEventResponse
import com.latenighthack.lockers.session.v1.PostEventsRequest
import com.latenighthack.lockers.session.v1.PostEventsResponse
import com.latenighthack.lockers.session.v1.SessionGatewayService
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * Due-time timers replace every fallback poll: retries, dead leases, deadlines and far-future
 * agent work each run within one tick of their stored due time, with no scans in between.
 */
class IdleQuiescenceTest {
    private val room = RoomId(byteArrayOf(4, 2))
    private val session = SessionId(byteArrayOf(7))
    private val tick = 150L

    private class Counted(val db: Database, val counter: CountingStoreDelegate)
    private fun counted(): Counted {
        val counter = CountingStoreDelegate(MeasuredStoreDelegate(FencedMemoryDelegate(InMemoryStoreDelegate())))
        val db = Database(ServerStorage.configuration("idle-${kotlin.random.Random.nextLong()}"), counter,
            ReadCacheConfiguration.Disabled)
        return Counted(db, counter)
    }

    /** A gateway that fails the first [failures] attempts and records each acceptance time. */
    private class Gateway(private val failures: Int = 0) : SessionGatewayService {
        val attempts = ConcurrentLinkedQueue<Long>()
        val accepted = CompletableDeferred<Long>()
        private val calls = AtomicInteger()
        override suspend fun postEvent(request: PostEventRequest) =
            postEvents(PostEventsRequest(listOf(request))).results.single()
        override suspend fun postEvents(request: PostEventsRequest): PostEventsResponse {
            attempts.add(System.currentTimeMillis())
            val ok = calls.incrementAndGet() > failures
            if (ok) accepted.complete(System.currentTimeMillis())
            return PostEventsResponse(request.groups.map {
                PostEventResponse(result = if (ok) PostEventResponse.Result.OK
                    else PostEventResponse.Result.UNKNOWN_ERROR)
            })
        }
    }
    private fun discovery(gateway: SessionGatewayService) = object : SessionGatewayDiscovery {
        override suspend fun findServer(sessionId: SessionId) = gateway
        override suspend fun resolveGroups(sessionIds: List<SessionId>) =
            listOf(SessionGatewayGroup(sessionIds, gateway))
    }
    private fun event(n: Int) = Event(roomId = room, eventId = EventId(byteArrayOf(9, n.toByte())))

    @Test fun `a failed delivery retries at its retryAfter with no other wake`(): Unit = runBlocking {
        val c = counted()
        val outbox = DeliveryOutboxStore(c.db).also { it.prepareStores() }; c.db.open()
        val gateway = Gateway(failures = 1)
        val worker = DeliveryWorker(outbox, discovery(gateway))
        try {
            worker.start()
            outbox.commit(room, listOf(session), listOf(event(1))) { }
            val delivered = withTimeout(5_000) { gateway.accepted.await() }
            val failedAt = gateway.attempts.first()
            // The first retry is 200 ms after attempt 1 (100 ms << attempts).
            val waited = delivered - failedAt
            assertTrue(waited in 190..(200 + tick), "retry waited $waited ms")
            assertEquals(2, gateway.attempts.size)
            delay(300)
            c.counter.reset(); delay(1_000)
            assertEquals(0, c.counter.snapshot().backgroundOps, "idle after delivery: ${c.counter.snapshot()}")
            assertNull(outbox.dueTimer.armedAt)
        } finally { worker.closeAndJoin(); c.db.close() }
    }

    @Test fun `a worker started after a crash delivers at the dead owner's leaseUntil`(): Unit = runBlocking {
        val c = counted()
        val dead = DeliveryOutboxStore(c.db).also { it.prepareStores() }; c.db.open()
        dead.commit(room, listOf(session), listOf(event(2))) { }
        val leaseUntil = System.currentTimeMillis() + 600
        assertEquals(1, dead.claim("dead-owner", leaseUntil - 600, leaseMs = 600).size)
        // Owner A dies holding the lease. B starts on the same database with its own wake source.
        val outbox = DeliveryOutboxStore(c.db)
        val gateway = Gateway()
        val worker = DeliveryWorker(outbox, discovery(gateway))
        try {
            worker.start()
            delay(100)
            assertEquals(leaseUntil, outbox.dueTimer.armedAt, "the startup drain arms the dead lease")
            c.counter.reset()
            val delivered = withTimeout(5_000) { gateway.accepted.await() }
            assertTrue(delivered in leaseUntil..(leaseUntil + tick),
                "delivered ${delivered - leaseUntil} ms after the lease")
            val scans = c.counter.snapshot().background["query:delivery_outbox_heads_v2/due_time"] ?: 0
            assertTrue(scans <= 3, "no polling while the lease ran: ${c.counter.snapshot()}")
        } finally { worker.closeAndJoin(); c.db.close() }
    }

    @Test fun `a past-deadline row is parked when it becomes due`(): Unit = runBlocking {
        val c = counted()
        val outbox = DeliveryOutboxStore(c.db, policy = OutboxPolicy(retryWindowMs = 250, completedRetentionMs = 251))
            .also { it.prepareStores() }; c.db.open()
        val gateway = Gateway(failures = Int.MAX_VALUE)
        val worker = DeliveryWorker(outbox, discovery(gateway))
        try {
            worker.start()
            outbox.commit(room, listOf(session), listOf(event(3))) { }
            withTimeout(5_000) { while (outbox.parked().isEmpty()) delay(25) }
            // Attempts at 0 and +200 ms; the next due time (+600 ms) is past the deadline: parked.
            val attempts = gateway.attempts.size
            assertTrue(attempts in 2..3, "attempts $attempts")
            assertEquals(0, outbox.pendingCount())
            delay(500)
            assertEquals(attempts, gateway.attempts.size)
            assertNull(outbox.dueTimer.armedAt)
        } finally { worker.closeAndJoin(); c.db.close() }
    }

    @Test fun `far-future agent work runs on time with no scans in between`(): Unit = runBlocking {
        val c = counted()
        val outbox = DeliveryOutboxStore(c.db).also { it.prepareStores() }; c.db.open()
        val ran = CompletableDeferred<Long>()
        val parent = Job()
        val workflow = AgentWorkflow(outbox, LocalRoomOwnership(), "fixture/v1", { work, _ ->
            ran.complete(System.currentTimeMillis())
            outbox.agentWork.complete(work, AgentWorkState.APPLIED, PostLockerChangesResponse()) { }
        }, parent)
        try {
            workflow.start()
            delay(200)
            val dueAt = System.currentTimeMillis() + 1_500
            val request = PostLockerChangesRequest(roomId = room, writeRequestId = ByteArray(16) { 5 })
            outbox.atomic(room) {
                outbox.agentWork.create(room, request, PostLockerChangesResponse(agentPending = true), "fixture/v1", 1,
                    notBefore = dueAt)
            }
            delay(100)
            assertEquals(dueAt, workflow.timer.armedAt, "the commit pulls discovery's timer in, with no scan")
            c.counter.reset()
            delay(dueAt - System.currentTimeMillis() - 100)
            val scans = c.counter.snapshot().background["query:agent_work_v2/due_ordered"] ?: 0
            assertEquals(0, scans, "discovery scanned while waiting: ${c.counter.snapshot()}")
            val at = withTimeout(5_000) { ran.await() }
            assertTrue(at >= dueAt && at <= dueAt + tick, "ran ${at - dueAt} ms after its due time")
        } finally { workflow.closeAndJoin(); parent.cancel(); c.db.close() }
    }

    @Test fun `an unworked pending push is dead-lettered at the first slot after its window`(): Unit = runBlocking {
        var now = 1_796_169_600_000L // 2026-12-02T00:00Z
        val day = CleanupSlot.DAY_MS
        val db = ServerStorage.inMemory()
        val retention = PushRetentionPolicy(retryWindowMs = 30 * day, completedRetentionMs = 31 * day)
        val queue = PushQueueStoreImpl(db, retention, { now })
            .also { it.prepare() }
        val dead = PushDeadLetterStoreImpl(db).also { it.prepare() }
        db.open()
        try {
            val createdAt = now + 10 * 60_000
            now = createdAt
            val push = ServerPush(pushId = ServerPushId(byteArrayOf(1)), sessionId = ServerSessionId(byteArrayOf(1)),
                backend = 3)
            assertTrue(queue.enqueue(push, stableIdentity = false))
            // The enqueue computed its expiry in memory and pulled the (unstarted) timer in.
            assertEquals(CleanupSlot.DEFAULT.onOrAfter(createdAt + 30 * day), queue.cleanup.armedAt)
            assertEquals(createdAt + 30 * day, queue.nextExpiryAt())
            now = createdAt + 30 * day - 1
            queue.maintain(now)
            assertEquals(0L, dead.counts().values.sum())
            now = CleanupSlot.DEFAULT.onOrAfter(createdAt + 30 * day)
            queue.maintain(now)
            assertEquals(1L, dead.counts()[3])
            assertNull(queue.nextExpiryAt())
        } finally { db.close() }
    }

    @Test fun `300 expired agent receipts clear in one cleanup run`(): Unit = runBlocking {
        var now = 1L
        val db = ServerStorage.inMemory()
        val outbox = DeliveryOutboxStore(db, clock = { now }).also { it.prepareStores() }; db.open()
        try {
            repeat(300) { n ->
                val id = ByteArray(16) { (n % 128).toByte() }.also { it[0] = (n / 128).toByte() }
                val request = PostLockerChangesRequest(roomId = room, writeRequestId = id)
                outbox.atomic(room) {
                    outbox.agentWork.create(room, request, PostLockerChangesResponse(), "fixture/v1", n.toLong(),
                        applied = true)
                }
            }
            assertEquals(1 + outbox.agentWork.retentionMs, outbox.agentWork.nextExpiryAt())
            now += outbox.agentWork.retentionMs
            assertEquals(300L, outbox.agentCleanup.runOnce(now))
            assertNull(outbox.agentWork.nextExpiryAt())
            assertEquals(1, outbox.agentCleanup.runs)
        } finally { db.close() }
    }

    @Test fun `gauge snapshots follow activity and never a timer`() = runTest {
        var refreshes = 0
        val refresher = SnapshotRefresher("test", minIntervalMs = 5_000) { refreshes++ }
        refresher.start(backgroundScope); runCurrent()
        assertEquals(1, refreshes, "seeded once at start")
        advanceTimeBy(3_600_000); runCurrent()
        assertEquals(1, refreshes, "idle: no reads")
        repeat(50) { refresher.touch() }
        advanceTimeBy(1); runCurrent()
        assertEquals(2, refreshes, "a burst is one read")
        repeat(10) { refresher.touch(); advanceTimeBy(100) }
        advanceTimeBy(10_000); runCurrent()
        assertEquals(3, refreshes, "writes during the interval are conflated into one more read")
    }
}
