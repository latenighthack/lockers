package com.latenighthack.lockers.connector.test

import com.latenighthack.ktbuf.net.*
import com.latenighthack.ktbuf.proto.Codes
import com.latenighthack.ktcrypto.*
import com.latenighthack.ktstore.*
import com.latenighthack.lockers.common.v1.*
import com.latenighthack.lockers.connector.*
import com.latenighthack.lockers.server.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Deferred
import kotlin.random.Random
import kotlin.test.*

/**
 * Go-only: lockersd's owner-only access policy (`--owner-only-keyspaces 2,3`). The owner's
 * clients attach a [RoomReadAuthority] signing with the account (ROOM lock) key; another
 * account's client gets PERMISSION_DENIED for owner-only reads and never sees owner-only
 * lockers in whole-room snapshots or live delivery. See docs/go/OWNER-ONLY.md.
 */
class OwnerOnlyAccessTests {
    private val secretKs = LockerKeyspace { value = 2L }
    private val publicKs = LockerKeyspace { value = 1L }

    private class FixedKeySource(private val keyPair: Secp256r1KeyPair?) : LockKeySource {
        override suspend fun writeKeyFor(roomId: RoomId, lockerId: LockerId): Secp256r1KeyPair? = keyPair
    }

    private fun ownerAuthority(account: Secp256r1KeyPair) = RoomReadAuthority { _, _, preimage ->
        Signature(publicKey = Secp256R1Key.PublicKey(rawValue = account.publicKey.encode()),
            signature = account.privateKey.sign(preimage), signingVersion = 2)
    }

    /** Like [ownerAuthority], but declares keyspace 1 open so its reads never wait for a session. */
    private fun socialAuthority(account: Secp256r1KeyPair) = object : RoomReadAuthority {
        override suspend fun attest(room: RoomId, keyspace: LockerKeyspace?, preimage: ByteArray) = Signature(
            publicKey = Secp256R1Key.PublicKey(rawValue = account.publicKey.encode()),
            signature = account.privateKey.sign(preimage), signingVersion = 2)
        override fun requiresAttestation(room: RoomId, keyspace: LockerKeyspace?) = keyspace?.value != publicKs.value
    }

    /** Holds the session stream (and so session open) until [open] completes; unary calls pass through. */
    private class SessionGate(private val delegate: RpcClient, private val open: Deferred<Unit>) : RpcClient {
        override suspend fun unaryCall(method: RpcMethodSpecifier, headers: Map<String, String>, request: ByteArray): RpcResponse =
            delegate.unaryCall(method, headers, request)
        override suspend fun serverStreamingCall(method: RpcMethodSpecifier, block: suspend RpcServerStream.() -> Unit, readyCallback: () -> Unit) {
            open.await()
            delegate.serverStreamingCall(method, block, readyCallback)
        }
    }

    private suspend fun unconnectedClient(rpc: RpcClient, authority: RoomReadAuthority): LockersClient {
        val session = Secp256r1KeyPair.generate()
        return createOwnedTestClient(rpc, ConnectorStorage.inMemory(), KeyValueStore(InMemoryKeyValueStoreDelegate()),
            object : AuthenticationKeySource {
                override suspend fun getSessionKeyPair() = session
                override suspend fun hasSessionKeyPair() = true
                override suspend fun generateSessionKeyPair() {}
                override suspend fun revokeKeys() {}
            }, Version(0, 0, 1), readAuthority = authority)
    }

    private suspend fun client(rpc: RpcClient, account: Secp256r1KeyPair?, writer: Boolean): LockersClient {
        val session = Secp256r1KeyPair.generate()
        return createOwnedTestClient(rpc, ConnectorStorage.inMemory(), KeyValueStore(InMemoryKeyValueStoreDelegate()),
            object : AuthenticationKeySource {
                override suspend fun getSessionKeyPair() = session
                override suspend fun hasSessionKeyPair() = true
                override suspend fun generateSessionKeyPair() {}
                override suspend fun revokeKeys() {}
            }, Version(0, 0, 1),
            lockKeySource = if (writer) FixedKeySource(account) else null,
            readAuthority = account?.let { ownerAuthority(it) }).also { it.awaitConnected() }
    }

    private fun IdentifiedLocker.text() = locker?.let { l -> l.open?.encodedPayload ?: l.sealed?.payload?.enclosure?.innerPayload }?.decodeToString()

    @Test(timeout = 60_000)
    fun `owner reads and subscribes owner-only keyspaces while another account is denied`() {
        assumeGoServer("owner-only access policy is a lockersd feature")
        runOwnedTestWithServer({ attachTestServices() }, goArgs = listOf("--owner-only-keyspaces", "2,3")) { server, _ ->
            // Clients belong to the fixture scope (created outside the real-time block below).
            val account = Secp256r1KeyPair.generate()
            val writer = client(server.ownedRpcClient, account, writer = true)
            val owner = client(server.ownedRpcClient, account, writer = false) // second device, fresh cache
            val other = client(server.ownedRpcClient, Secp256r1KeyPair.generate(), writer = false)
            val anonymous = client(server.ownedRpcClient, null, writer = false)
            withContext(Dispatchers.Default) { withTimeout(45_000) {
                val room = RoomId(Random.nextBytes(32))
                val secretId = LockerId(Random.nextBytes(16), secretKs)
                val publicId = LockerId(Random.nextBytes(16), publicKs)

                // The owner's writer locks the whole room with the account key, then writes.
                writer.lockers.lockLocker(room, LockScope(kind = LockScopeKind.LOCK_SCOPE_ROOM), account)
                writer.lockers.updateLocker(room, publicId) { "public".encodeToByteArray() }
                writer.lockers.updateLocker(room, secretId) { "secret".encodeToByteArray() }

                // The second owner device (same account key, fresh cache): whole-room snapshot and point read.
                assertEquals(listOf("secret"), owner.lockers.getAllLockers(room, secretKs).map { it.text() })
                assertEquals("secret", owner.lockers.getLocker(room, secretId)?.text())

                // Another account: point read denied, whole-room snapshot omits keyspace 2.
                val denied = assertFailsWith<RpcResponseException> { other.lockers.getLocker(room, secretId) }
                assertEquals(Codes.PERMISSION_DENIED, denied.code)
                // The connector recognises this exact denial when deciding to re-attest after a session replacement.
                assertTrue(denied.errorMessage.contains("Owner attestation required"), denied.errorMessage)
                assertEquals(listOf("public"), other.lockers.getAllLockers(room, publicKs).map { it.text() })
                assertEquals(emptyList(), other.lockers.getAllLockers(room, secretKs))
                // Anonymous (no read authority) is denied identically.
                assertEquals(Codes.PERMISSION_DENIED,
                    assertFailsWith<RpcResponseException> { anonymous.lockers.getLocker(room, secretId) }.code)

                // Live delivery: both subscribed (the snapshots above subscribed them); the owner sees
                // the owner-only write, the other account sees only the public write that follows it.
                owner.lockers.subscribeToRoom(room); other.lockers.subscribeToRoom(room)
                val otherSeen = java.util.concurrent.CopyOnWriteArrayList<String>()
                val otherDone = async(start = CoroutineStart.UNDISPATCHED) {
                    other.lockers.changes.first { u -> u.roomId == room && (u.lockerId.keyspace?.value ?: 0L).also { if (it == 2L) otherSeen += u.payload.decodeToString() } == 1L && u.payload.decodeToString() == "public-2" }
                }
                val ownerSaw = async(start = CoroutineStart.UNDISPATCHED) {
                    owner.lockers.changes.first { it.roomId == room && it.lockerId.keyspace?.value == 2L && it.payload.decodeToString() == "secret-2" }
                }
                writer.lockers.updateLocker(room, secretId) { "secret-2".encodeToByteArray() }
                writer.lockers.updateLocker(room, publicId) { "public-2".encodeToByteArray() }
                ownerSaw.await(); otherDone.await()
                assertEquals(emptyList<String>(), otherSeen.toList())
                assertEquals(emptyList(), other.lockers.getAllLockers(room, secretKs))
            } }
        }
    }

    /**
     * Regression (Social, ~1 in 10 restarts): an owner-only read issued before the session opened
     * went out without an attestation and was denied. Now it waits for the session and is attested;
     * an open-keyspace read is not delayed. Each iteration runs a client whose session open is held
     * back (deterministic) and one that reads while its session is still opening (the natural race).
     */
    @Test(timeout = 180_000)
    fun `owner-only reads issued before the session opens wait for it and succeed`() {
        assumeGoServer("owner-only access policy is a lockersd feature")
        runOwnedTestWithServer({ attachTestServices() }, goArgs = listOf("--owner-only-keyspaces", "2,3")) { server, _ ->
            val account = Secp256r1KeyPair.generate()
            val writer = client(server.ownedRpcClient, account, writer = true)
            val room = RoomId(Random.nextBytes(32))
            val secretId = LockerId(Random.nextBytes(16), secretKs)
            val publicId = LockerId(Random.nextBytes(16), publicKs)
            val liveId = LockerId(Random.nextBytes(16), LockerKeyspace { value = 3L }) // owner-only, kept out of keyspace 2 reads
            withContext(Dispatchers.Default) { withTimeout(30_000) {
                writer.lockers.lockLocker(room, LockScope(kind = LockScopeKind.LOCK_SCOPE_ROOM), account)
                writer.lockers.updateLocker(room, publicId) { "public".encodeToByteArray() }
                writer.lockers.updateLocker(room, secretId) { "secret".encodeToByteArray() }
            } }

            repeat(20) { iteration ->
                // Held back: the session cannot open until the gate does.
                val gate = CompletableDeferred<Unit>()
                val held = unconnectedClient(SessionGate(server.ownedRpcClient, gate), socialAuthority(account))
                // Racing: created and read at once, without awaitConnected.
                val racing = unconnectedClient(server.ownedRpcClient, socialAuthority(account))
                withContext(Dispatchers.Default) { withTimeout(30_000) {
                    assertNull(held.sessionId.value, "iteration $iteration: session must not be open yet")
                    val heldPoint = async { held.lockers.getLocker(room, secretId)?.text() }
                    val heldAll = async { held.lockers.getAllLockers(room, secretKs).map { it.text() } }
                    val heldBulk = async { held.lockers.getLockers(room, listOf(secretId)).map { it?.text() } }
                    val racingPoint = async { racing.lockers.getLocker(room, secretId)?.text() }
                    val racingAll = async { racing.lockers.getAllLockers(room, secretKs).map { it.text() } }
                    // A subscribe requested while offline is attested once the session opens: live
                    // owner-only writes then reach this device.
                    val heldSubscribed = async { held.lockers.subscribeToRoom(room) }

                    // The open keyspace is answered while the held client is still offline.
                    assertEquals("public", held.lockers.getLocker(room, publicId)?.text(), "iteration $iteration")
                    assertNull(held.sessionId.value)
                    delay(50)
                    assertFalse(heldPoint.isCompleted || heldAll.isCompleted || heldBulk.isCompleted,
                        "iteration $iteration: owner-only reads must wait for the session")

                    gate.complete(Unit)
                    assertEquals("secret", heldPoint.await(), "iteration $iteration")
                    assertEquals(listOf("secret"), heldAll.await(), "iteration $iteration")
                    assertEquals(listOf("secret"), heldBulk.await(), "iteration $iteration")
                    assertEquals("secret", racingPoint.await(), "iteration $iteration")
                    assertEquals(listOf("secret"), racingAll.await(), "iteration $iteration")

                    heldSubscribed.await()
                    val live = "live-$iteration"
                    val heldSaw = async(start = CoroutineStart.UNDISPATCHED) {
                        held.lockers.changes.first { it.roomId == room && it.lockerId.keyspace?.value == 3L && it.payload.decodeToString() == live }
                    }
                    writer.lockers.updateLocker(room, liveId) { live.encodeToByteArray() }
                    heldSaw.await()
                } }
                held.closeAndJoin(); racing.closeAndJoin()
            }
        }
    }
}
