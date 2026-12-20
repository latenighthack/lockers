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
import com.latenighthack.lockers.common.v1.Locker
import com.latenighthack.lockers.common.v1.LockerId
import com.latenighthack.lockers.common.v1.LockerKeyspace
import com.latenighthack.lockers.common.v1.LockScope
import com.latenighthack.lockers.common.v1.LockScopeKind
import com.latenighthack.lockers.common.v1.RoomId
import com.latenighthack.lockers.common.v1.Secp256R1Key
import com.latenighthack.lockers.common.v1.SessionId
import com.latenighthack.lockers.common.v1.Version
import com.latenighthack.lockers.common.v1.fromByteArray
import com.latenighthack.lockers.connector.AuthenticationKeySource
import com.latenighthack.lockers.connector.ConnectorStateWipe
import com.latenighthack.lockers.connector.ConnectorStorage
import com.latenighthack.lockers.connector.LockKeySource
import com.latenighthack.lockers.connector.LockersClient
import com.latenighthack.lockers.connector.PendingWrites
import com.latenighthack.lockers.connector.PendingWritesException
import com.latenighthack.lockers.connector.ServerSessionOutcome
import com.latenighthack.lockers.connector.byteArrayIdentity
import com.latenighthack.lockers.connector.internal.LockerStoreImpl
import com.latenighthack.lockers.connector.internal.PendingRatchet
import com.latenighthack.lockers.example.v1.ExampleLocker
import com.latenighthack.lockers.example.v1.copy
import com.latenighthack.lockers.example.v1.fromByteArray
import com.latenighthack.lockers.example.v1.toByteArray
import com.latenighthack.lockers.room.v1.LockLockerResponse
import com.latenighthack.lockers.room.v1.PostLockerChangeRequest
import com.latenighthack.lockers.server.attachTestServices
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * Follow-ups to decision S-l for Social: the public pending-writes signal, and launch recovery that
 * destroys the server session an interrupted account switch left behind.
 */
class AccountSwitchFollowUpTests {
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

    /** Counts DestroySession calls; when [loseReply], the server commits it and the caller never hears back. */
    private class DestroyRpc(private val delegate: RpcClient) : RpcClient by delegate {
        val calls = AtomicInteger()
        @Volatile var loseReply = false
        @Volatile var offline = false
        val committed = CompletableDeferred<Unit>()
        override suspend fun unaryCall(
            method: RpcMethodSpecifier, headers: Map<String, String>, request: ByteArray,
        ): RpcResponse {
            if (method.methodName != "DestroySession") return delegate.unaryCall(method, headers, request)
            calls.incrementAndGet()
            if (offline) error("simulated offline")
            val response = delegate.unaryCall(method, headers, request)
            if (loseReply) { committed.complete(Unit); awaitCancellation() }
            return response
        }
    }

    /** Fails the [crashOnSave]th save of [key], or the next delete of [crashOnDelete], like a process death. */
    private class CrashingKeyValues(private val source: KeyValueStoreDelegate = InMemoryKeyValueStoreDelegate()) :
        KeyValueStoreDelegate by source {
        @Volatile var crashOnDelete: String? = null
        @Volatile var key: String? = null
        val saves = AtomicInteger()
        @Volatile var crashOnSave = 0
        override suspend fun saveItem(key: String, value: String) {
            if (key == this.key && saves.incrementAndGet() == crashOnSave) error("simulated crash")
            source.saveItem(key, value)
        }
        override suspend fun deleteItem(key: String) {
            if (key == crashOnDelete) { crashOnDelete = null; error("simulated crash") }
            source.deleteItem(key)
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

    /** A per-locker in-memory key source; adopts rotated keys on ratchet. */
    private class MapLockKeySource : LockKeySource {
        private val keys = mutableMapOf<String, Secp256r1KeyPair>()
        private fun key(lockerId: LockerId) = "${lockerId.keyspace?.value ?: 0L}:${lockerId.rawValue.joinToString(",")}"
        fun set(lockerId: LockerId, keyPair: Secp256r1KeyPair) { keys[key(lockerId)] = keyPair }
        override suspend fun writeKeyFor(roomId: RoomId, lockerId: LockerId) = keys[key(lockerId)]
        override suspend fun onRatcheted(roomId: RoomId, lockerId: LockerId, newKeyPair: Secp256r1KeyPair) {
            keys[key(lockerId)] = newKeyPair
        }
    }

    private fun keySource(key: Secp256r1KeyPair) = object : AuthenticationKeySource {
        override suspend fun getSessionKeyPair() = key
        override suspend fun hasSessionKeyPair() = true
        override suspend fun generateSessionKeyPair() = Unit
        override suspend fun revokeKeys() = Unit
    }

    /** Clients are children of the test body, so each test closes every client it opened. */
    private inner class Clients(val rpc: RpcClient) {
        val opened = mutableListOf<LockersClient>()
        suspend fun open(
            db: Database = ConnectorStorage.inMemory(),
            values: KeyValueStore = KeyValueStore(InMemoryKeyValueStoreDelegate()),
            rpcClient: RpcClient = rpc,
            key: Secp256r1KeyPair? = null,
            lockKeys: LockKeySource? = null,
        ): LockersClient = createOwnedTestClient(rpcClient, db, values,
            keySource(key ?: Secp256r1KeyPair.generate()), Version(), lockKeys)
            .also { opened += it }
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

    /** The persisted credentials that reopen a session, captured before anything removes them. */
    private class SessionSnapshot(val sessionId: SessionId, val sessionBytes: ByteArray, val sequence: ByteArray)

    private suspend fun snapshot(values: KeyValueStore) = SessionSnapshot(
        requireNotNull(storedSession(values)),
        requireNotNull(values.get("session_id", ::byteArrayIdentity)).copyOf(),
        requireNotNull(values.get("next_sequence_bytes", ::byteArrayIdentity)).copyOf(),
    )

    /**
     * Restores [snapshot] into fresh storage and opens a client with [key]. It reopens the same session
     * while the server keeps it; once the server destroyed it, the open is refused and the client
     * creates a different one.
     */
    private suspend fun reopensSameSession(
        clients: Clients, snapshot: SessionSnapshot, key: Secp256r1KeyPair,
    ): Boolean {
        val values = KeyValueStore(InMemoryKeyValueStoreDelegate())
        values.save("session_id", snapshot.sessionBytes.copyOf(), ::byteArrayIdentity)
        values.save("next_sequence_bytes", snapshot.sequence.copyOf(), ::byteArrayIdentity)
        val probe = clients.open(values = values, key = key)
        try {
            withTimeout(20_000) { probe.awaitConnected() }
            return requireNotNull(probe.sessionId.value).rawValue.contentEquals(snapshot.sessionId.rawValue)
        } finally { probe.closeAndJoin() }
    }

    /** An account with a connected session and some cached state, on its own storage and key. */
    private class Account(val client: LockersClient, val db: Database, val values: KeyValueStore,
        val key: Secp256r1KeyPair, val snapshot: SessionSnapshot)

    private suspend fun account(
        clients: Clients, db: Database = ConnectorStorage.inMemory(),
        values: KeyValueStore = KeyValueStore(InMemoryKeyValueStoreDelegate()), rpc: RpcClient = clients.rpc,
    ): Account {
        val key = Secp256r1KeyPair.generate()
        val client = clients.open(db, values, rpc, key)
        withTimeout(10_000) { client.awaitConnected() }
        val room = room()
        typed(client).subscribeToRoom(room)
        typed(client).updateLocker(room, locker()) { it.copy { title = "a" } }
        assertTrue(connectorRows(db) > 0)
        return Account(client, db, values, key, snapshot(values))
    }

    private fun lockerScope(lockerId: LockerId) = LockScope(
        kind = LockScopeKind.LOCK_SCOPE_LOCKER, keyspace = lockerId.keyspace, lockerRawValue = lockerId.rawValue)

    // ---- Pending-writes signal ----

    @Test fun `pending writes track in-flight and unresolved ratchet writes`() = clientTest { clients ->
        val rpc = HoldingRpc(clients.rpc, "PostLockerChange")
        val lockKeys = MapLockKeySource()
        val a = clients.open(rpcClient = rpc, lockKeys = lockKeys)
        withTimeout(10_000) { a.awaitConnected() }
        assertEquals(PendingWrites(0, 0), a.pendingWrites.value)
        assertTrue(a.pendingWrites.value.isSettled)
        val room = room(); val id = locker(); val lockKey = Secp256r1KeyPair.generate()
        lockKeys.set(id, lockKey)
        typed(a).subscribeToRoom(room)
        assertTrue(typed(a).lockLocker(room, lockerScope(id), lockKey).result is LockLockerResponse.Result.OK)
        assertEquals(PendingWrites(0, 0), a.pendingWrites.value, "A returned lock is not pending")

        // A plain write: in flight only.
        rpc.armed = true
        val plain = async { typed(a).updateLocker(room, locker()) { it.copy { title = "plain" } } }
        withTimeout(10_000) { rpc.entered.await() }
        assertEquals(PendingWrites(1, 0), a.pendingWrites.value)
        assertFalse(a.pendingWrites.value.isSettled)
        rpc.armed = false; rpc.release.complete(Unit)
        withTimeout(10_000) { plain.await() }
        withTimeout(5_000) { a.pendingWrites.first { it.isSettled } }

        // A ratchet write: in flight, and its journal entry is unresolved until the server answers.
        rpc.entered = CompletableDeferred(); rpc.release = CompletableDeferred(); rpc.armed = true
        val ratchet = async { typed(a).updateLocker(room, id, ratchet = true) { it.copy { title = "rotated" } } }
        withTimeout(10_000) { rpc.entered.await() }
        assertEquals(PendingWrites(1, 1), a.pendingWrites.value)
        val refused = assertFailsWith<PendingWritesException> { a.clearForAccountSwitch() }
        assertEquals(a.pendingWrites.value, PendingWrites(refused.inFlightWrites, refused.unresolvedWrites),
            "The signal and the refusal agree")
        rpc.armed = false; rpc.release.complete(Unit)
        assertEquals("rotated", withTimeout(10_000) { ratchet.await() }?.title)
        assertEquals(PendingWrites(0, 0), withTimeout(5_000) { a.pendingWrites.first { it.isSettled } })

        assertTrue(a.clearForAccountSwitch().serverSessionDestroyed, "A settled signal means the clear proceeds")
        assertEquals(PendingWrites(0, 0), a.pendingWrites.value, "Settled and constant after the clear")
    }

    @Test fun `awaitWritesSettled succeeds when writes finish and times out while they are held`() =
        clientTest { clients ->
            val rpc = HoldingRpc(clients.rpc, "PostLockerChange")
            val a = clients.open(rpcClient = rpc)
            withTimeout(10_000) { a.awaitConnected() }
            val room = room()
            typed(a).subscribeToRoom(room)
            assertTrue(a.awaitWritesSettled(0), "Nothing pending returns at once")

            rpc.armed = true
            val write = async { typed(a).updateLocker(room, locker()) { it.copy { title = "slow" } } }
            withTimeout(10_000) { rpc.entered.await() }
            val started = kotlin.time.TimeSource.Monotonic.markNow()
            assertFalse(a.awaitWritesSettled(300), "Times out while the write is held")
            assertTrue(started.elapsedNow().inWholeMilliseconds in 250..5_000)
            assertFailsWith<PendingWritesException> { a.clearForAccountSwitch(awaitSettledMillis = 200) }

            val waiter = async { a.awaitWritesSettled(10_000) }
            delay(200)
            assertFalse(waiter.isCompleted)
            rpc.armed = false; rpc.release.complete(Unit)
            assertTrue(withTimeout(10_000) { waiter.await() })
            assertEquals("slow", write.await()?.title)

            // The clear's own settle wait: it waits for a held write instead of refusing.
            rpc.entered = CompletableDeferred(); rpc.release = CompletableDeferred(); rpc.armed = true
            val second = async { typed(a).updateLocker(room, locker()) { it.copy { title = "awaited" } } }
            withTimeout(10_000) { rpc.entered.await() }
            val clearing = async { a.clearForAccountSwitch(awaitSettledMillis = 10_000) }
            delay(300)
            assertFalse(clearing.isCompleted, "The clear waits for the write")
            rpc.armed = false; rpc.release.complete(Unit)
            assertEquals("awaited", withTimeout(10_000) { second.await() }?.title, "The awaited write completed")
            assertTrue(withTimeout(15_000) { clearing.await() }.serverSessionDestroyed)
            assertTrue(a.awaitWritesSettled(0))
        }

    @Test fun `the signal agrees with the clear's refusal for ratchet writes left by an earlier run`() =
        clientTest { clients ->
            val db = ConnectorStorage.inMemory(); db.open()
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
            val a = clients.open(db = db, rpcClient = rpc)
            assertEquals(PendingWrites(0, 1), a.pendingWrites.value, "Counted by the time create returns")
            assertFalse(a.awaitWritesSettled(200))
            val refused = assertFailsWith<PendingWritesException> { a.clearForAccountSwitch() }
            assertEquals(PendingWrites(0, 1), PendingWrites(refused.inFlightWrites, refused.unresolvedWrites))
            assertEquals(PendingWrites(0, 1), a.pendingWrites.value)
            a.clearForAccountSwitch(discardPending = true)
            assertEquals(PendingWrites(0, 0), a.pendingWrites.value)
            assertEquals(0, connectorRows(db))
        }

    // ---- Launch recovery that destroys the server session ----

    @Test fun `recovery before a clear began destroys the recorded session`() = clientTest { clients ->
        val acct = account(clients)
        acct.client.closeAndJoin()  // the app's own "signing out" flag was set; the clear never ran
        val rpc = DestroyRpc(clients.rpc)
        val result = LockersClient.clearLocalState(acct.db, acct.values, rpc, keySource(acct.key))
        assertEquals(ServerSessionOutcome.DESTROYED, result.serverSession)
        assertTrue(result.serverSessionDestroyed)
        assertContentEquals(acct.snapshot.sessionId.rawValue, result.sessionId?.rawValue)
        assertEquals(1, rpc.calls.get())
        assertEquals(0, connectorRows(acct.db)); assertNull(storedSession(acct.values))
        assertFalse(ConnectorStateWipe.isPending(acct.values))
        assertFalse(reopensSameSession(clients, acct.snapshot, acct.key), "The server session is gone")
    }

    @Test fun `recovery after a crash once the marker was written destroys the session`() = clientTest { clients ->
        val acct = account(clients)
        acct.client.closeAndJoin()
        ConnectorStateWipe.begin(acct.values, acct.snapshot.sessionId)  // died right after recording the clear
        val result = LockersClient.clearLocalState(acct.db, acct.values, clients.rpc, keySource(acct.key))
        assertEquals(ServerSessionOutcome.DESTROYED, result.serverSession)
        assertEquals(0, connectorRows(acct.db)); assertFalse(ConnectorStateWipe.isPending(acct.values))
        assertFalse(reopensSameSession(clients, acct.snapshot, acct.key))
    }

    @Test fun `recovery after a crash while the destroy reply was in flight confirms the destroy`() =
        clientTest { clients ->
            val rpc = DestroyRpc(clients.rpc)
            val acct = account(clients, rpc = rpc)
            rpc.loseReply = true
            val clearing = launch { runCatching { acct.client.clearForAccountSwitch(destroyTimeoutMillis = 60_000) } }
            withTimeout(10_000) { rpc.committed.await() }  // the server committed; the process dies now
            clearing.cancelAndJoin()
            acct.client.closeAndJoin()
            assertTrue(ConnectorStateWipe.isPending(acct.values))
            assertNotNull(storedSession(acct.values), "The reply never arrived, so the session id is still stored")
            assertTrue(connectorRows(acct.db) > 0)

            rpc.loseReply = false
            val result = LockersClient.clearLocalState(acct.db, acct.values, rpc, keySource(acct.key))
            assertEquals(ServerSessionOutcome.DESTROYED, result.serverSession, "The server confirms the repeat")
            assertEquals(0, connectorRows(acct.db)); assertFalse(ConnectorStateWipe.isPending(acct.values))
            assertFalse(reopensSameSession(clients, acct.snapshot, acct.key))
        }

    @Test fun `recovery after a crash once the destroy removed the session id still finds the session`() =
        clientTest { clients ->
            val keyValues = CrashingKeyValues(); val values = KeyValueStore(keyValues)
            val acct = account(clients, values = values)
            // The second marker save records the confirmed destroy; die just before it lands.
            keyValues.key = ConnectorStateWipe.MARKER_KEY; keyValues.crashOnSave = 2
            assertFailsWith<IllegalStateException> { acct.client.clearForAccountSwitch() }
            acct.client.closeAndJoin()
            assertNull(storedSession(values), "The confirmed destroy already deleted the session_id key")
            assertTrue(ConnectorStateWipe.isPending(values))
            val recorded = ConnectorStateWipe.marker(values)?.sessionId?.rawValue
            assertContentEquals(acct.snapshot.sessionId.rawValue, recorded, "The marker still records the session")

            val result = LockersClient.clearLocalState(acct.db, values, clients.rpc, keySource(acct.key))
            assertEquals(ServerSessionOutcome.DESTROYED, result.serverSession)
            assertContentEquals(acct.snapshot.sessionId.rawValue, result.sessionId?.rawValue)
            assertEquals(0, connectorRows(acct.db)); assertFalse(ConnectorStateWipe.isPending(values))
            assertFalse(reopensSameSession(clients, acct.snapshot, acct.key))
        }

    @Test fun `retrying the clear in process after that crash still reports the destroy`() = clientTest { clients ->
        val keyValues = CrashingKeyValues(); val values = KeyValueStore(keyValues)
        val acct = account(clients, values = values)
        keyValues.key = ConnectorStateWipe.MARKER_KEY; keyValues.crashOnSave = 2
        assertFailsWith<IllegalStateException> { acct.client.clearForAccountSwitch() }
        assertNull(storedSession(values))
        val result = acct.client.clearForAccountSwitch()
        assertTrue(result.serverSessionDestroyed, "The retry destroys the session the marker recorded")
        assertContentEquals(acct.snapshot.sessionId.rawValue, result.sessionId?.rawValue)
        assertEquals(0, connectorRows(acct.db)); assertFalse(ConnectorStateWipe.isPending(values))
        assertFalse(reopensSameSession(clients, acct.snapshot, acct.key))
    }

    @Test fun `recovery after a crash once the destroy was recorded sends nothing`() = clientTest { clients ->
        val delegate = CrashingStoreDelegate()
        val db = Database(ConnectorStorage.configuration("crash-${Random.nextLong()}"), delegate)
        val acct = account(clients, db = db)
        delegate.crashWipe = true
        assertFailsWith<IllegalStateException> { acct.client.clearForAccountSwitch() }
        delegate.crashWipe = false
        acct.client.closeAndJoin()
        assertTrue(connectorRows(db) > 0, "The wipe never committed")

        val rpc = DestroyRpc(clients.rpc)
        val result = LockersClient.clearLocalState(db, acct.values, rpc, keySource(acct.key))
        assertEquals(ServerSessionOutcome.ALREADY_DESTROYED, result.serverSession)
        assertTrue(result.serverSessionDestroyed)
        assertContentEquals(acct.snapshot.sessionId.rawValue, result.sessionId?.rawValue)
        assertEquals(0, rpc.calls.get())
        assertEquals(0, connectorRows(db)); assertFalse(ConnectorStateWipe.isPending(acct.values))
        assertFalse(reopensSameSession(clients, acct.snapshot, acct.key))
    }

    @Test fun `recovery after a crash in an offline clear's wipe destroys the session it revoked locally`() =
        clientTest { clients ->
            val keyValues = CrashingKeyValues(); val values = KeyValueStore(keyValues)
            val acct = account(clients, values = values)
            // A zero bound skips the server, then the wipe dies after deleting session_id.
            keyValues.crashOnDelete = "next_sequence_bytes"
            assertFailsWith<IllegalStateException> { acct.client.clearForAccountSwitch(destroyTimeoutMillis = 0) }
            acct.client.closeAndJoin()
            assertNull(storedSession(values)); assertEquals(0, connectorRows(acct.db))
            assertTrue(ConnectorStateWipe.isPending(values))

            val result = LockersClient.clearLocalState(acct.db, values, clients.rpc, keySource(acct.key))
            assertEquals(ServerSessionOutcome.DESTROYED, result.serverSession)
            assertFalse(ConnectorStateWipe.isPending(values))
            assertNull(values.get("next_sequence_bytes", ::byteArrayIdentity))
            assertFalse(reopensSameSession(clients, acct.snapshot, acct.key))
        }

    @Test fun `offline recovery falls back to a local-only wipe and a later call has nothing to destroy`() =
        clientTest { clients ->
            val acct = account(clients)
            acct.client.closeAndJoin()
            ConnectorStateWipe.begin(acct.values, acct.snapshot.sessionId)
            val offline = DestroyRpc(clients.rpc).also { it.offline = true }
            val result = LockersClient.clearLocalState(acct.db, acct.values, offline, keySource(acct.key))
            assertEquals(ServerSessionOutcome.REVOKED_LOCALLY, result.serverSession)
            assertFalse(result.serverSessionDestroyed)
            assertEquals(1, offline.calls.get())
            assertEquals(0, connectorRows(acct.db)); assertNull(storedSession(acct.values))
            assertFalse(ConnectorStateWipe.isPending(acct.values))
            assertTrue(reopensSameSession(clients, acct.snapshot, acct.key), "The server still holds the session")

            val again = LockersClient.clearLocalState(acct.db, acct.values, offline, keySource(acct.key))
            assertEquals(ServerSessionOutcome.NONE_RECORDED, again.serverSession)
            assertNull(again.sessionId)
            assertEquals(1, offline.calls.get(), "Nothing recorded, nothing sent")
        }

    @Test fun `an unreachable server bounds recovery`() = clientTest { clients ->
        val acct = account(clients)
        acct.client.closeAndJoin()
        val hung = HoldingRpc(clients.rpc, "DestroySession").also { it.armed = true }
        val started = kotlin.time.TimeSource.Monotonic.markNow()
        val result = LockersClient.clearLocalState(acct.db, acct.values, hung, keySource(acct.key),
            destroyTimeoutMillis = 500)
        assertTrue(started.elapsedNow().inWholeMilliseconds < 5_000)
        assertEquals(ServerSessionOutcome.REVOKED_LOCALLY, result.serverSession)
        assertEquals(0, connectorRows(acct.db)); assertFalse(ConnectorStateWipe.isPending(acct.values))
        hung.release.complete(Unit)
    }

    @Test fun `recovery with no recorded session sends nothing and still wipes`() = clientTest { clients ->
        val db = ConnectorStorage.inMemory(); val values = KeyValueStore(InMemoryKeyValueStoreDelegate())
        val rpc = DestroyRpc(clients.rpc)
        val fresh = LockersClient.clearLocalState(db, values, rpc, keySource(Secp256r1KeyPair.generate()))
        assertEquals(ServerSessionOutcome.NONE_RECORDED, fresh.serverSession)
        assertNull(fresh.sessionId); assertFalse(fresh.serverSessionDestroyed)

        // After a completed online clear, the session is gone from storage too.
        val acct = account(clients)
        assertTrue(acct.client.clearForAccountSwitch().serverSessionDestroyed)
        ConnectorStateWipe.begin(acct.values)  // a legacy marker that records no session
        val after = LockersClient.clearLocalState(acct.db, acct.values, rpc, keySource(acct.key))
        assertEquals(ServerSessionOutcome.NONE_RECORDED, after.serverSession)
        assertEquals(0, rpc.calls.get())
        assertFalse(ConnectorStateWipe.isPending(acct.values))
    }
}
