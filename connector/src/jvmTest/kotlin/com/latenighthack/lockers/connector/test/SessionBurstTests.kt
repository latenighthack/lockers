package com.latenighthack.lockers.connector.test

import com.latenighthack.ktbuf.net.RpcClient
import com.latenighthack.ktbuf.net.RpcMethodSpecifier
import com.latenighthack.ktbuf.net.RpcResponse
import com.latenighthack.ktbuf.net.RpcServerStream
import com.latenighthack.ktcrypto.*
import com.latenighthack.ktstore.Database
import com.latenighthack.ktstore.InMemoryKeyValueStoreDelegate
import com.latenighthack.ktstore.InMemoryStoreDelegate
import com.latenighthack.ktstore.IndexedQuery
import com.latenighthack.ktstore.IndexedQueryDelegate
import com.latenighthack.ktstore.KeyValueStore
import com.latenighthack.ktstore.LifecycleStoreDelegate
import com.latenighthack.ktstore.ScopedStoreDelegate
import com.latenighthack.ktstore.TransactionMode
import com.latenighthack.lockers.common.v1.LockerId
import com.latenighthack.lockers.common.v1.LockerKeyspace
import com.latenighthack.lockers.common.v1.RoomId
import com.latenighthack.lockers.common.v1.Version
import com.latenighthack.lockers.connector.AuthenticationKeySource
import com.latenighthack.lockers.connector.ConnectorStorage
import com.latenighthack.lockers.connector.LockersClient
import com.latenighthack.lockers.connector.test.runOwnedTestWithServer as runTestWithServer
import com.latenighthack.lockers.connector.test.ownedRpcClient as rpcClient
import com.latenighthack.lockers.example.v1.*
import com.latenighthack.lockers.connector.*
import com.latenighthack.lockers.common.v1.*
import com.latenighthack.lockers.server.*
import io.ktor.server.application.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random
import kotlin.test.*

/**
 * A burst of events fanned out to one slow subscriber must not overrun the client's bounded
 * response queue: the server keeps a bounded window of unacknowledged frames in flight and sends
 * the rest from the durable inbox as acknowledgements arrive. The stream is therefore never
 * dropped and reopened, and every event still arrives.
 */
class SessionBurstTests {
    private val keyspace = LockerKeyspace { value = 1L }

    // The burst is one writer hammering one room; lift the write and CPU admission limits that
    // would otherwise reject the writer long before the subscriber's session is stressed.
    private val BURST_SERVER_ARGS = listOf("--room-writes-per-sec=0", "--cpu-units-per-sec=1000000", "--cpu-burst=1000000")

    /** An in-memory store whose ACCEPT transactions (one per received event) are slow. */
    private class SlowAcceptDelegate(private val perEventDelayMillis: Long, private val source: InMemoryStoreDelegate = InMemoryStoreDelegate()) :
        LifecycleStoreDelegate by source, ScopedStoreDelegate, IndexedQueryDelegate {
        override val supportsTransactions get() = source.supportsTransactions
        override suspend fun <T> transaction(block: suspend () -> T) = source.transaction(block)
        override suspend fun <T> transaction(lockKey: String, block: suspend () -> T) =
            source.transaction(lockKey) { if (lockKey == "connector-accept") delay(perEventDelayMillis); block() }
        override suspend fun <T> transaction(stores: Set<String>, mode: TransactionMode, block: suspend () -> T) =
            source.transaction(stores, mode, block)
        override suspend fun count(tableName: String, query: IndexedQuery) = source.count(tableName, query)
        override suspend fun deleteBatch(tableName: String, query: IndexedQuery, identity: String, version: Int) =
            source.deleteBatch(tableName, query, identity, version)
        override suspend fun query(tableName: String, query: IndexedQuery, identity: String, version: Int) =
            source.query(tableName, query, identity, version)
    }

    /** Counts WatchSession stream opens; every open after the first is a reconnect. */
    private class CountingRpcClient(private val delegate: RpcClient) : RpcClient {
        val watchOpens = AtomicInteger()
        override suspend fun unaryCall(method: RpcMethodSpecifier, headers: Map<String, String>, request: ByteArray): RpcResponse =
            delegate.unaryCall(method, headers, request)
        override suspend fun serverStreamingCall(method: RpcMethodSpecifier, block: suspend RpcServerStream.() -> Unit, readyCallback: () -> Unit) {
            if (method.methodName == "WatchSession") watchOpens.incrementAndGet()
            delegate.serverStreamingCall(method, block, readyCallback)
        }
    }

    private suspend fun client(rpc: RpcClient, database: Database): LockersClient {
        val pair = Secp256r1KeyPair.generate()
        val keys = object : AuthenticationKeySource {
            override suspend fun getSessionKeyPair() = pair
            override suspend fun hasSessionKeyPair() = true
            override suspend fun generateSessionKeyPair() {}
            override suspend fun revokeKeys() {}
        }
        return createOwnedTestClient(rpc, database, KeyValueStore(InMemoryKeyValueStoreDelegate()), keys, Version(0, 0, 1))
            .also { it.awaitConnected() }
    }

    private val t0 = System.nanoTime()

    /** Phase marks on stderr (kept in the JUnit report) locate a stall when runTest times out. */
    private fun mark(phase: String) = System.err.println("burst +${(System.nanoTime() - t0) / 1_000_000} ms: $phase")

    @Test(timeout = 90_000)
    fun `a burst to a slow subscriber neither drops the stream nor loses events`() {
        assumeGoServer("the bounded in-flight window is a Go server feature")
        runTestWithServer(Application::attachTestServices, goArgs = BURST_SERVER_ARGS) { server, _ ->
            mark("server up")
            val total = 500
            val writer = client(server.rpcClient, ConnectorStorage.inMemory("burst-writer"))
            val slowRpc = CountingRpcClient(server.rpcClient)
            // Each received event takes about five accept transactions (journal, inbox, ack queue,
            // ack pruning), so 2 ms each makes the subscriber persist at ~10 ms per event: far behind
            // a writer that fans out 500 events in under a second, and done in ~5 s.
            val slow = client(slowRpc, Database(ConnectorStorage.configuration("burst-slow"), SlowAcceptDelegate(2)))
            mark("clients connected")
            val room = RoomId(Random.nextBytes(32))
            val writerTyped = writer.typed(keyspace, ExampleLocker::toByteArray, ExampleLocker.Companion::fromByteArray)
            val slowTyped = slow.typed(keyspace, ExampleLocker::toByteArray, ExampleLocker.Companion::fromByteArray)
            writerTyped.subscribeToRoom(room)
            slowTyped.subscribeToRoom(room)
            mark("subscribed")

            val ready = CompletableDeferred<Unit>()
            val seen = HashSet<LockerId>()
            val all = CompletableDeferred<Unit>()
            val collector = launch {
                slowTyped.watchAll(room, includeHistory = false)
                    .onStart { ready.complete(Unit) }
                    .collect { map -> seen += map.keys; if (seen.size >= total) all.complete(Unit) }
            }
            ready.await()
            mark("watching")
            val opensBefore = slowRpc.watchOpens.get()
            assertEquals(1, opensBefore)

            // Fan out as fast as the writer can go while the subscriber persists at ~10 ms per event.
            // runTest's own 60 s budget bounds the whole test, so the burst gets a shorter one that
            // reports how far it got.
            val started = System.nanoTime()
            val written = AtomicInteger()
            var writesDoneMs = -1L
            fun progress() = "written=${written.get()} seen=${seen.size} watchOpens=${slowRpc.watchOpens.get()} " +
                "writesDoneMs=$writesDoneMs elapsedMs=${(System.nanoTime() - started) / 1_000_000}"
            try {
                withContext(Dispatchers.Default) {
                    withTimeout(50_000) {
                        for (n in 0 until total) {
                            try {
                                writerTyped.updateLocker(room, LockerId(Random.nextBytes(32), keyspace)) {
                                    it.copy { title = "burst-$n" }
                                }
                            } catch (failure: Exception) {
                                throw AssertionError("write $n failed: ${progress()}", failure)
                            }
                            if (written.incrementAndGet() % 100 == 0) mark(progress())
                        }
                        writesDoneMs = (System.nanoTime() - started) / 1_000_000
                        mark("writes done: ${progress()}")
                        all.await()
                        mark("all seen: ${progress()}")
                    }
                }
            } catch (timeout: TimeoutCancellationException) {
                throw AssertionError("burst did not finish in 50 s: ${progress()}", timeout)
            }
            collector.cancel()

            assertEquals(total, seen.size, "every event must arrive")
            assertEquals(opensBefore, slowRpc.watchOpens.get(), "the session stream must not be reopened under a burst")
            writer.close(); slow.close()
            mark("closed")
        }
    }
}
