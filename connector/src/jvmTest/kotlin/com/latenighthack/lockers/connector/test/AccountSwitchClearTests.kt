package com.latenighthack.lockers.connector.test

import com.latenighthack.ktbuf.net.RpcClient
import com.latenighthack.ktbuf.net.RpcMethodSpecifier
import com.latenighthack.ktbuf.net.RpcResponse
import com.latenighthack.ktcrypto.Secp256r1KeyPair
import com.latenighthack.ktcrypto.encode
import com.latenighthack.ktcrypto.generate
import com.latenighthack.ktstore.Database
import com.latenighthack.ktstore.InMemoryKeyValueStoreDelegate
import com.latenighthack.ktstore.InMemoryStoreDelegate
import com.latenighthack.ktstore.IndexedQuery
import com.latenighthack.ktstore.IndexedQueryDelegate
import com.latenighthack.ktstore.KeyValueStore
import com.latenighthack.ktstore.KeyValueStoreDelegate
import com.latenighthack.ktstore.LifecycleStoreDelegate
import com.latenighthack.ktstore.ScopedStoreDelegate
import com.latenighthack.ktstore.TransactionMode
import com.latenighthack.ktstore.StoreDefinition
import com.latenighthack.ktstore.StoreName
import com.latenighthack.ktstore.IndexName
import com.latenighthack.lockers.common.v1.Locker
import com.latenighthack.lockers.common.v1.LockerId
import com.latenighthack.lockers.common.v1.LockerKeyspace
import com.latenighthack.lockers.common.v1.RoomId
import com.latenighthack.lockers.common.v1.Secp256R1Key
import com.latenighthack.lockers.common.v1.SessionId
import com.latenighthack.lockers.common.v1.Version
import com.latenighthack.lockers.common.v1.fromByteArray
import com.latenighthack.lockers.connector.AuthenticationKeySource
import com.latenighthack.lockers.connector.ConnectorStateWipe
import com.latenighthack.lockers.connector.ConnectorStorage
import com.latenighthack.lockers.connector.LockersClient
import com.latenighthack.lockers.connector.LockersClientClearedException
import com.latenighthack.lockers.connector.PendingWritesException
import com.latenighthack.lockers.connector.StreamConnectionState
import com.latenighthack.lockers.connector.internal.LockerStoreImpl
import com.latenighthack.lockers.connector.internal.PendingRatchet
import com.latenighthack.lockers.room.v1.PostLockerChangeRequest
import com.latenighthack.lockers.example.v1.ExampleLocker
import com.latenighthack.lockers.example.v1.copy
import com.latenighthack.lockers.example.v1.fromByteArray
import com.latenighthack.lockers.example.v1.toByteArray
import com.latenighthack.lockers.server.attachTestServices
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.firstOrNull
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** Decision S-l: clearing connector state for an account switch on shared storage. */
class AccountSwitchClearTests {
    private val keyspace = LockerKeyspace { value = 1L }
    private fun room() = RoomId(Random.nextBytes(32))
    private fun locker() = LockerId(Random.nextBytes(32), keyspace)

    /** Holds unary calls named [method] while [armed], until [release] completes. */
    private class HoldingRpc(private val delegate: RpcClient, private val method: String) : RpcClient by delegate {
        @Volatile var armed = false
        @Volatile var entered = CompletableDeferred<Unit>()
        @Volatile var release = CompletableDeferred<Unit>()
        override suspend fun unaryCall(
            method: RpcMethodSpecifier, headers: Map<String, String>, request: ByteArray,
        ): RpcResponse {
            if (armed && method.methodName == this.method) { entered.complete(Unit); release.await() }
            return delegate.unaryCall(method, headers, request)
        }
    }

    /** A store delegate whose next multi-store write transaction (the wipe) fails before committing. */
    private class CrashingStoreDelegate(private val source: InMemoryStoreDelegate = InMemoryStoreDelegate()) :
        LifecycleStoreDelegate by source, ScopedStoreDelegate, IndexedQueryDelegate {
        @Volatile var crashWipe = false
        override val supportsTransactions get() = source.supportsTransactions
        override suspend fun <T> transaction(block: suspend () -> T) = source.transaction(block)
        override suspend fun <T> transaction(lockKey: String, block: suspend () -> T) =
            source.transaction(lockKey, block)
        override suspend fun <T> transaction(stores: Set<String>, mode: TransactionMode, block: suspend () -> T): T {
            if (crashWipe && mode == TransactionMode.READ_WRITE && stores.size > 4) error("simulated crash")
            return source.transaction(stores, mode, block)
        }
        override suspend fun count(tableName: String, query: IndexedQuery) = source.count(tableName, query)
        override suspend fun deleteBatch(tableName: String, query: IndexedQuery, identity: String, version: Int) =
            source.deleteBatch(tableName, query, identity, version)
        override suspend fun query(tableName: String, query: IndexedQuery, identity: String, version: Int) =
            source.query(tableName, query, identity, version)
    }

    /** An application store composed into the connector's database; the clear must leave it alone. */
    private class AppNote(val id: ByteArray)
    private object AppNotes :
        StoreDefinition<AppNote>(StoreName("app_notes"), "AppNote-bytes-v1", ::AppNote, AppNote::id) {
        val id = bytesIndex(IndexName("id"), AppNote::id, "raw-bytes-v1").also { primaryKey(it) }
    }

    /** A key-value delegate that fails one named delete, simulating a crash after the database wipe. */
    private class CrashingKeyValues(private val source: KeyValueStoreDelegate = InMemoryKeyValueStoreDelegate()) :
        KeyValueStoreDelegate by source {
        @Volatile var crashOnDelete: String? = null
        override suspend fun deleteItem(key: String) {
            if (key == crashOnDelete) { crashOnDelete = null; error("simulated crash") }
            source.deleteItem(key)
        }
    }

    /** Clients are children of the test body, so each test closes every client it opened. */
    private class Clients(val rpc: RpcClient) {
        val opened = mutableListOf<LockersClient>()
        suspend fun open(
            db: Database = ConnectorStorage.inMemory(),
            values: KeyValueStore = KeyValueStore(InMemoryKeyValueStoreDelegate()),
            rpcClient: RpcClient = rpc,
        ): LockersClient {
            val key = Secp256r1KeyPair.generate()
            return createOwnedTestClient(rpcClient, db, values, object : AuthenticationKeySource {
                override suspend fun getSessionKeyPair() = key
                override suspend fun hasSessionKeyPair() = true
                override suspend fun generateSessionKeyPair() = Unit
                override suspend fun revokeKeys() = Unit
            }, Version()).also { opened += it }
        }
    }
    private fun clientTest(body: suspend CoroutineScope.(Clients) -> Unit) =
        runOwnedTestWithServer({ attachTestServices() }) { server, _ ->
            withContext(Dispatchers.Default) {
                val clients = Clients(server.ownedRpcClient)
                try { body(clients) } finally {
                    withContext(NonCancellable) { clients.opened.forEach { it.closeAndJoin() } }
                }
            }
        }

    private fun typed(client: LockersClient) =
        client.typed(keyspace, ExampleLocker::toByteArray, ExampleLocker.Companion::fromByteArray)

    private suspend fun connectorRows(db: Database): Int {
        val declared = db.configuration.stores.map { it.name }.toSet()
        var rows = 0
        for (store in ConnectorStateWipe.storeNames.filter { it in declared }) {
            rows += db.transaction(setOf(store), TransactionMode.READ_ONLY) { getAll(store).size }
        }
        return rows
    }

    private suspend fun storedSession(values: KeyValueStore) =
        values.get("session_id", SessionId.Companion::fromByteArray)

    /** Account A has written, subscribed and received another party's write over its session. */
    private suspend fun populate(a: LockersClient, other: LockersClient, room: RoomId) = coroutineScope {
        withTimeout(10_000) { a.awaitConnected(); other.awaitConnected() }
        typed(a).subscribeToRoom(room)
        val remote = locker()
        val delivered = async {
            withTimeout(10_000) { a.lockerChanges.first { it.lockerId.rawValue.contentEquals(remote.rawValue) } }
        }
        typed(a).updateLocker(room, locker()) { it.copy { title = "a-own" } }
        typed(other).updateLocker(room, remote) { it.copy { title = "a-received" } }
        delivered.await()
    }

    @Test fun `account B on the same storage sees nothing of account A and A's observers go silent`() =
        clientTest { clients ->
            val db = ConnectorStorage.inMemory(); val values = KeyValueStore(InMemoryKeyValueStoreDelegate())
            val other = clients.open()
            val a = clients.open(db, values)
            val room = room()
            populate(a, other, room)
            val aSession = requireNotNull(a.sessionId.value)
            assertTrue(connectorRows(db) > 0, "Account A must have persisted state before the clear")
            assertNotNull(storedSession(values))

            // Observers of every kind, still collecting when the clear runs.
            val seen = CopyOnWriteArrayList<String>()
            val observers = listOf(
                launch { a.lockerChanges.collect { seen += "change" } },
                launch { a.acceptedEventsAfter(0).collect { seen += "accepted" } },
                launch { a.eventsAfter(0).collect { seen += "event" } },
                launch { a.lockers.durableNotifications("social").collect { seen += "durable" } },
                launch { typed(a).watchAll(room).collect { seen += "watch" } },
                launch { a.broadcasts.collect { seen += "broadcast" } },
            )
            delay(500)

            val result = a.clearForAccountSwitch()
            val afterClear = seen.size
            assertEquals(aSession.rawValue.toList(), result.sessionId?.rawValue?.toList())
            assertTrue(result.serverSessionDestroyed, "Online clear destroys the server session")
            assertEquals(0, connectorRows(db), "Every connector store is empty")
            assertNull(storedSession(values)); assertNull(values.get("next_sequence_bytes") { it })
            withTimeout(5_000) { observers.joinAll() }  // every observer completed
            assertTrue(a.connection.value is StreamConnectionState.Closed)
            assertNull(a.sessionId.value)
            assertTrue(a.ratchetRecoveryFailures.value.isEmpty() && a.subscriptionFailures.value.isEmpty())
            assertFailsWith<LockersClientClearedException> { a.getAllKnownLockers() }
            assertFailsWith<LockersClientClearedException> { typed(a).updateLocker(room, locker()) { it } }
            // Flows collected after the clear complete without emitting, even once B has data.
            assertEquals(result, a.clearForAccountSwitch(), "Idempotent")

            val b = clients.open(db, values)
            assertTrue(b.getAllKnownLockers().isEmpty(), "No cached lockers of A")
            assertNull(withTimeoutOrNull(1_500) { b.acceptedEventsAfter(0).first() }, "No journal entries of A")
            withTimeout(10_000) { b.awaitConnected() }
            assertFalse(aSession.rawValue.contentEquals(b.sessionId.value!!.rawValue), "B never reuses A's session")
            assertTrue(b.subscriptionWork.value.queuedRooms.isEmpty())
            val bRoom = room()
            typed(b).subscribeToRoom(bRoom)
            typed(b).updateLocker(bRoom, locker()) { it.copy { title = "b" } }
            assertEquals(listOf("b"), b.getAllKnownLockers().map { ExampleLocker.fromByteArray(it.payload).title })
            assertNotNull(withTimeoutOrNull(5_000) { b.acceptedEventsAfter(0).first() }, "B's journal works")
            assertNull(withTimeout(2_000) { a.acceptedEventsAfter(0).firstOrNull() },
                "A's handle never reads B's journal")
            assertNull(withTimeout(2_000) { typed(a).watchAll(bRoom).firstOrNull() })
            assertNull(withTimeout(2_000) { a.lockerChanges.firstOrNull() })
            delay(500)
            assertEquals(afterClear, seen.size, "No observer of A emitted after the clear returned")
        }

    @Test fun `a crash before the wipe commits is finished when the next client opens`() =
        clientTest { clients ->
            val delegate = CrashingStoreDelegate()
            val db = Database(ConnectorStorage.configuration("crash-${Random.nextLong()}"), delegate)
            val values = KeyValueStore(InMemoryKeyValueStoreDelegate())
            val other = clients.open()
            val a = clients.open(db, values)
            populate(a, other, room())
            val aSession = requireNotNull(a.sessionId.value)
            delegate.crashWipe = true
            assertFailsWith<IllegalStateException> { a.clearForAccountSwitch() }
            delegate.crashWipe = false
            assertTrue(connectorRows(db) > 0, "The wipe is atomic: nothing was removed")

            // Process restart: the next account's client opens the same storage.
            val b = clients.open(db, values)
            assertTrue(b.getAllKnownLockers().isEmpty())
            assertNull(withTimeoutOrNull(1_500) { b.acceptedEventsAfter(0).first() })
            withTimeout(10_000) { b.awaitConnected() }
            assertFalse(aSession.rawValue.contentEquals(b.sessionId.value!!.rawValue))
        }

    @Test fun `a crash after the database wipe but before the session keys are removed is finished on reopen`() =
        clientTest { clients ->
            val db = ConnectorStorage.inMemory()
            val keyValues = CrashingKeyValues(); val values = KeyValueStore(keyValues)
            val other = clients.open()
            val a = clients.open(db, values)
            populate(a, other, room())
            val aSession = requireNotNull(a.sessionId.value)
            // A zero bound skips the server destroy, so the persisted session is left for the wipe.
            keyValues.crashOnDelete = "session_id"
            assertFailsWith<IllegalStateException> { a.clearForAccountSwitch(destroyTimeoutMillis = 0) }
            assertEquals(0, connectorRows(db), "The database wipe committed")
            assertNotNull(storedSession(values), "Crashed with A's session id still stored")
            assertTrue(ConnectorStateWipe.isPending(values))

            val b = clients.open(db, values)
            assertFalse(ConnectorStateWipe.isPending(values))
            assertTrue(b.getAllKnownLockers().isEmpty())
            withTimeout(10_000) { b.awaitConnected() }
            assertFalse(aSession.rawValue.contentEquals(b.sessionId.value!!.rawValue), "B never opens A's session")
        }

    @Test fun `a marker left by a crash makes create wipe before reading anything`() =
        clientTest { clients ->
            val db = ConnectorStorage.inMemory(); val values = KeyValueStore(InMemoryKeyValueStoreDelegate())
            val other = clients.open()
            val a = clients.open(db, values)
            populate(a, other, room())
            val aSession = requireNotNull(a.sessionId.value)
            a.closeAndJoin()
            ConnectorStateWipe.begin(values)  // the process died right after recording the clear
            val b = clients.open(db, values)
            assertTrue(b.getAllKnownLockers().isEmpty())
            assertNull(withTimeoutOrNull(1_500) { b.acceptedEventsAfter(0).first() })
            withTimeout(10_000) { b.awaitConnected() }
            assertFalse(aSession.rawValue.contentEquals(b.sessionId.value!!.rawValue))
            assertFalse(ConnectorStateWipe.isPending(values))
        }

    @Test fun `in-flight writes refuse the clear unless discarded`() =
        clientTest { clients ->
            val db = ConnectorStorage.inMemory(); val values = KeyValueStore(InMemoryKeyValueStoreDelegate())
            val rpc = HoldingRpc(clients.rpc, "PostLockerChange")
            val a = clients.open(db, values, rpc)
            withTimeout(10_000) { a.awaitConnected() }
            val room = room()
            typed(a).subscribeToRoom(room)

            rpc.armed = true
            val first = async { typed(a).updateLocker(room, locker()) { it.copy { title = "kept" } } }
            withTimeout(10_000) { rpc.entered.await() }
            val refused = assertFailsWith<PendingWritesException> { a.clearForAccountSwitch() }
            assertEquals(1, refused.inFlightWrites)
            assertTrue(a.connection.value is StreamConnectionState.Connected, "A refused clear changes nothing")
            rpc.armed = false; rpc.release.complete(Unit)
            assertEquals("kept", withTimeout(10_000) { first.await() }?.title)

            rpc.entered = CompletableDeferred(); rpc.release = CompletableDeferred(); rpc.armed = true
            val second = async {
                runCatching { typed(a).updateLocker(room, locker()) { it.copy { title = "discarded" } } }
            }
            withTimeout(10_000) { rpc.entered.await() }
            val result = a.clearForAccountSwitch(discardPending = true)
            assertTrue(result.serverSessionDestroyed)
            assertIs<LockersClientClearedException>(withTimeout(10_000) { second.await() }.exceptionOrNull())
            rpc.release.complete(Unit)
            delay(300)
            assertEquals(0, connectorRows(db), "A discarded write leaves nothing behind")
        }

    @Test fun `an unreachable server falls back to local revocation within the bound`() =
        clientTest { clients ->
            val db = ConnectorStorage.inMemory(); val values = KeyValueStore(InMemoryKeyValueStoreDelegate())
            val rpc = HoldingRpc(clients.rpc, "DestroySession").also { it.armed = true }
            val a = clients.open(db, values, rpc)
            withTimeout(10_000) { a.awaitConnected() }
            typed(a).subscribeToRoom(room())
            val session = requireNotNull(a.sessionId.value)
            val started = kotlin.time.TimeSource.Monotonic.markNow()
            val result = a.clearForAccountSwitch(destroyTimeoutMillis = 500)
            assertTrue(started.elapsedNow().inWholeMilliseconds < 5_000)
            assertFalse(result.serverSessionDestroyed)
            assertContentEquals(session.rawValue, result.sessionId?.rawValue)
            assertEquals(0, connectorRows(db)); assertNull(storedSession(values))
        }

    @Test fun `unresolved ratchet writes refuse the clear unless discarded`() =
        clientTest { clients ->
            val db = ConnectorStorage.inMemory(); db.open(); val values = KeyValueStore(InMemoryKeyValueStoreDelegate())
            val rotated = Secp256r1KeyPair.generate()
            val request = PostLockerChangeRequest(
                roomId = room(), lockerId = locker(), writeRequestId = Random.nextBytes(32),
                locker = Locker(open = Locker.OpenLocker(byteArrayOf(3))),
                ratchet = PostLockerChangeRequest.Ratchet(
                    newPublicKey = Secp256R1Key.PublicKey(rotated.publicKey.encode())),
            )
            LockerStoreImpl(db).saveRatchet(PendingRatchet(request, rotated.privateKey.encode()))
            // Recovery stays unresolved: its resubmission never gets an answer.
            val rpc = HoldingRpc(clients.rpc, "PostLockerChange").also { it.armed = true }
            val a = clients.open(db, values, rpc)
            withTimeout(10_000) { a.awaitConnected() }
            val refused = assertFailsWith<PendingWritesException> { a.clearForAccountSwitch() }
            assertEquals(0, refused.inFlightWrites); assertEquals(1, refused.unresolvedWrites)
            assertTrue(a.connection.value is StreamConnectionState.Connected)
            assertTrue(a.clearForAccountSwitch(discardPending = true).serverSessionDestroyed)
            assertEquals(0, connectorRows(db))
        }

    @Test fun `clearing an already closed client wipes connector state, keeps app data and is idempotent`() =
        clientTest { clients ->
            val configuration = ConnectorStorage.configuration("app-${Random.nextLong()}", listOf(AppNotes))
            val db = Database(configuration, InMemoryStoreDelegate())
            val values = KeyValueStore(InMemoryKeyValueStoreDelegate())
            values.save("app_owned", byteArrayOf(7)) { it }
            val a = clients.open(db, values)
            db.transaction(setOf(AppNotes.storeName)) {
                save(AppNotes.storeName, AppNotes.encodeRow(AppNote(byteArrayOf(9))))
            }
            withTimeout(10_000) { a.awaitConnected() }
            a.closeAndJoin()
            val result = a.clearForAccountSwitch()
            assertEquals(0, connectorRows(db))
            assertNull(storedSession(values))
            assertContentEquals(byteArrayOf(7), values.get("app_owned") { it }, "Non-connector keys are untouched")
            val appRows = db.transaction(setOf(AppNotes.storeName), TransactionMode.READ_ONLY) {
                getAll(AppNotes.storeName).size
            }
            assertEquals(1, appRows,
                "Application stores in the same database are untouched")
            assertEquals(result, a.clearForAccountSwitch())
            LockersClient.clearLocalState(db, values)
        }
}
