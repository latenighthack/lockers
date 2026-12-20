package com.latenighthack.lockers.connector.test

import com.latenighthack.ktbuf.net.RpcClient
import com.latenighthack.ktcrypto.Secp256r1KeyPair
import com.latenighthack.ktcrypto.encode
import com.latenighthack.ktcrypto.generate
import com.latenighthack.ktstore.InMemoryKeyValueStoreDelegate
import com.latenighthack.ktstore.KeyValueStore
import com.latenighthack.lockers.common.LockerSigning
import com.latenighthack.lockers.common.P256Signatures
import com.latenighthack.lockers.common.WatchChallengeSigning
import com.latenighthack.lockers.common.v1.LockScope
import com.latenighthack.lockers.common.v1.LockScopeKind
import com.latenighthack.lockers.common.v1.LockerKeyspace
import com.latenighthack.lockers.common.v1.RoomId
import com.latenighthack.lockers.common.v1.Secp256R1Key
import com.latenighthack.lockers.common.v1.SessionId
import com.latenighthack.lockers.common.v1.Signature
import com.latenighthack.lockers.common.v1.Version
import com.latenighthack.lockers.connector.AuthenticationKeySource
import com.latenighthack.lockers.connector.ConnectorStorage
import com.latenighthack.lockers.connector.LockersClient
import com.latenighthack.lockers.connector.SessionStoreImpl
import com.latenighthack.lockers.connector.Stream
import com.latenighthack.lockers.connector.SubscriptionStoreImpl
import com.latenighthack.lockers.connector.internal.ShardedRoomServiceRpc
import com.latenighthack.lockers.room.v1.CapabilitiesRequest
import com.latenighthack.lockers.room.v1.UnlockLockerRequest
import com.latenighthack.lockers.room.v1.UnlockLockerResponse
import com.latenighthack.lockers.server.attachTestServices
import io.ktor.server.application.Application
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.filterNotNull
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.withContext
import java.math.BigInteger
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * The connector against both servers after the Go-only signing fixes (decision #12):
 * WatchSession challenge negotiation (raw for Kotlin, domain-prefixed for Go), unlock signatures
 * in every case, and the high-S split. Runs in both modes; expectations that differ by server
 * branch on [TestServerMode.isGo].
 */
class SigningCompatTests {
    private class FixedKeySource(private val keyPair: Secp256r1KeyPair) : AuthenticationKeySource {
        override suspend fun getSessionKeyPair(): Secp256r1KeyPair = keyPair
        override suspend fun hasSessionKeyPair(): Boolean = true
        override suspend fun generateSessionKeyPair() = Unit
        override suspend fun revokeKeys() = Unit
    }

    private val expectedChallengeVersion
        get() = if (TestServerMode.isGo) WatchChallengeSigning.V1 else WatchChallengeSigning.RAW

    private suspend fun awaitConnected(stream: Stream): SessionId {
        stream.isConnected.filter { it }.first()
        return stream.sessionId.filterNotNull().first()
    }

    /** What a restarted stream needs to reopen (not re-create) a session. */
    private class Restart(
        val sessionStore: SessionStoreImpl,
        val subscriptionStore: SubscriptionStoreImpl,
        val keySource: AuthenticationKeySource,
        val sessionId: SessionId,
    )

    private suspend fun createdSession(rpc: RpcClient): Restart {
        val database = ConnectorStorage.inMemory()
        val sessionStore = SessionStoreImpl(KeyValueStore(InMemoryKeyValueStoreDelegate()), database)
        val subscriptionStore = SubscriptionStoreImpl(database)
        subscriptionStore.prepare()
        sessionStore.prepare()
        database.open()
        val keySource = FixedKeySource(Secp256r1KeyPair.generate())
        val stream = createOwnedTestStream(rpc, keySource, sessionStore, subscriptionStore, Version(0, 0, 1))
        stream.start()
        val id = awaitConnected(stream)
        stream.stop()
        return Restart(sessionStore, subscriptionStore, keySource, id)
    }

    private suspend fun restartedStream(rpc: RpcClient, first: Restart): Stream =
        createOwnedTestStream(rpc, first.keySource, first.sessionStore, first.subscriptionStore, Version(0, 0, 1))

    private suspend fun client(rpc: RpcClient): LockersClient =
        createOwnedTestClient(rpc, ConnectorStorage.inMemory(), KeyValueStore(InMemoryKeyValueStoreDelegate()),
            FixedKeySource(Secp256r1KeyPair.generate()), Version(0, 0, 1)).also { it.awaitConnected() }

    private suspend fun keyed(key: Secp256r1KeyPair, raw: ByteArray) =
        Signature(publicKey = Secp256R1Key.PublicKey(key.publicKey.encode()), signature = raw, signingVersion = 2)

    @Test(timeout = 60_000)
    fun `capabilities advertise the watch challenge version the server verifies`() =
        runOwnedTestWithServer(Application::attachTestServices) { server, _ ->
            val caps = ShardedRoomServiceRpc(server.ownedRpcClient).capabilities(CapabilitiesRequest())
            assertEquals(expectedChallengeVersion, caps.watchChallengeVersion)
        }

    @Test(timeout = 60_000)
    fun `a restarted stream reopens the same session signing the negotiated challenge`() =
        runOwnedTestWithServer(Application::attachTestServices) { server, _ ->
            withContext(Dispatchers.Default) {
                val first = createdSession(server.ownedRpcClient)
                // Open (not Create): the stored sequence bytes must be signed as the server expects,
                // or the open fails INVALID_SEQUENCE and, after three, the session is re-created.
                val stream = restartedStream(server.ownedRpcClient, first)
                stream.start()
                val reopened = awaitConnected(stream)
                assertContentEquals(first.sessionId.rawValue, reopened.rawValue, "the session was re-created")
                assertEquals(expectedChallengeVersion, stream.watchChallengeVersion())
                stream.stop()
            }
        }

    @Test(timeout = 60_000)
    fun `a mismatched challenge signature is rejected and renegotiation keeps the session`() =
        runOwnedTestWithServer(Application::attachTestServices) { server, _ ->
            withContext(Dispatchers.Default) {
                val first = createdSession(server.ownedRpcClient)
                val stream = restartedStream(server.ownedRpcClient, first)
                // The first negotiation answers the wrong form (prefixed for Kotlin, raw for Go), which
                // the server must refuse. Its INVALID_SEQUENCE reply makes the stream ask again.
                val asks = AtomicInteger()
                val wrong = WatchChallengeSigning.V1 - expectedChallengeVersion
                stream.watchChallengeVersionSource = {
                    if (asks.getAndIncrement() == 0) wrong else expectedChallengeVersion
                }
                stream.start()
                val reopened = awaitConnected(stream)
                assertContentEquals(first.sessionId.rawValue, reopened.rawValue)
                assertEquals(2, asks.get(), "the wrong form must be rejected once, then renegotiated")
                stream.stop()
            }
        }

    @Test(timeout = 60_000)
    fun `unlock always carries a valid signature including already-unlocked and missing scopes`() =
        runOwnedTestWithServer(Application::attachTestServices) { server, _ ->
            val client = client(server.ownedRpcClient)
            withContext(Dispatchers.Default) {
                val lockers = client.lockers
                val room = RoomId(Random.nextBytes(32))
                val key = Secp256r1KeyPair.generate()
                val scope = LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(4))
                assertTrue(lockers.lockLocker(room, scope, key).result.isOk())
                assertTrue(lockers.unlockLocker(room, scope, key, 1).result.isOk(), "unlock")
                // A retry of the same unlock after it committed: the row moved on, on both servers.
                val retried = lockers.unlockLocker(room, scope, key, 1).result
                assertEquals(UnlockLockerResponse.Result.UPDATE_LOCAL_VERSION, retried)
                // Already unlocked at its current incarnation, and a scope never locked: the connector's
                // signature (its key embedded) verifies, so both servers answer OK.
                assertTrue(lockers.unlockLocker(room, scope, key, 2).result.isOk(), "already unlocked")
                val never = LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(99))
                assertTrue(lockers.unlockLocker(room, never, key, 0).result.isOk(), "never locked")
                assertTrue(lockers.unlockLocker(room, never, Secp256r1KeyPair.generate(), 0).result.isOk(), "any key")

                // A well-shaped but invalid signature on that no-op: Kotlin skips verification (OK);
                // Go verifies it and refuses (SIGNATURE_INVALID).
                val forged = ShardedRoomServiceRpc(server.ownedRpcClient).unlockLocker(
                    UnlockLockerRequest(roomId = room, scope = never, signature = keyed(key, ByteArray(64) { 1 })))
                val expected = if (TestServerMode.isGo) UnlockLockerResponse.Result.SIGNATURE_INVALID
                    else UnlockLockerResponse.Result.OK
                assertEquals(expected, forged.result)
            }
        }

    @Test(timeout = 60_000)
    fun `high-S signatures are accepted by Kotlin and rejected by Go while low-S works on both`() =
        runOwnedTestWithServer(Application::attachTestServices) { server, _ ->
            val client = client(server.ownedRpcClient)
            withContext(Dispatchers.Default) {
                val room = RoomId(Random.nextBytes(32))
                val key = Secp256r1KeyPair.generate()
                val scope = LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(6))
                assertTrue(client.lockers.lockLocker(room, scope, key).result.isOk())
                val low = P256Signatures.lowS(key.privateKey.sign(LockerSigning.unlockContextV2(room, scope, 1)))
                val order = BigInteger("ffffffff00000000ffffffffffffffffbce6faada7179e84f3b9cac2fc632551", 16)
                val s = (order - BigInteger(1, low.copyOfRange(32, 64))).toByteArray().takeLast(32).toByteArray()
                val high = low.copyOfRange(0, 32) + ByteArray(32 - s.size) + s
                assertFalse(P256Signatures.isLowS(high))
                val response = ShardedRoomServiceRpc(server.ownedRpcClient).unlockLocker(UnlockLockerRequest(
                    roomId = room, scope = scope, parentLockVersion = 1, signature = keyed(key, high)))
                if (TestServerMode.isGo) {
                    assertEquals(UnlockLockerResponse.Result.SIGNATURE_INVALID, response.result)
                    // The connector's own (low-S) unlock of the same lock succeeds.
                    assertTrue(client.lockers.unlockLocker(room, scope, key, 1).result.isOk())
                } else {
                    assertEquals(UnlockLockerResponse.Result.OK, response.result)
                }
            }
        }
}
