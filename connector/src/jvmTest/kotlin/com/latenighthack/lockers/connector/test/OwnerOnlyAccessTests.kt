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
}
