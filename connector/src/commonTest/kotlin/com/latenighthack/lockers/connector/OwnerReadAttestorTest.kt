package com.latenighthack.lockers.connector

import com.latenighthack.ktbuf.net.RpcResponseException
import com.latenighthack.ktbuf.proto.Codes
import com.latenighthack.lockers.common.v1.LockerId
import com.latenighthack.lockers.common.v1.LockerKeyspace
import com.latenighthack.lockers.common.v1.RoomId
import com.latenighthack.lockers.common.v1.SessionId
import com.latenighthack.lockers.common.v1.SessionProof
import com.latenighthack.lockers.common.v1.Signature
import com.latenighthack.lockers.connector.internal.OwnerReadAttestor
import com.latenighthack.lockers.room.v1.GetAllLockersRequest
import com.latenighthack.lockers.room.v1.GetAllLockersResponse
import com.latenighthack.lockers.room.v1.GetLockerRequest
import com.latenighthack.lockers.room.v1.GetLockerResponse
import com.latenighthack.lockers.room.v1.GetLockersRequest
import com.latenighthack.lockers.room.v1.GetLockersResponse
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.filterNotNull
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class OwnerReadAttestorTest {
    private val room = RoomId(byteArrayOf(1, 2, 3))
    private val secret = LockerId(byteArrayOf(9), LockerKeyspace(2L))
    private val open = LockerId(byteArrayOf(8), LockerKeyspace(1L))
    private val s1 = SessionId(byteArrayOf(11))
    private val s2 = SessionId(byteArrayOf(22))

    /** Keyspace 2 (and the whole room) need attestation; keyspace 1 is open. */
    private class Authority : RoomReadAuthority {
        val attested = mutableListOf<LockerKeyspace?>()
        override suspend fun attest(room: RoomId, keyspace: LockerKeyspace?, preimage: ByteArray): Signature {
            attested += keyspace
            return Signature(signature = preimage.copyOf(4), signingVersion = 2)
        }
        override fun requiresAttestation(room: RoomId, keyspace: LockerKeyspace?) = keyspace?.value != 1L
    }

    private class Fixture(initial: SessionId?, val authority: RoomReadAuthority = Authority()) {
        val session = MutableStateFlow(initial)
        val signedFor = mutableListOf<SessionId>()
        val attestor = OwnerReadAttestor(authority, { session.value }, { session.filterNotNull().first() }) { _, s, _, nonce ->
            // Like Stream.signSessionRequest: refuse a session that is no longer current.
            if (session.value != s) throw IllegalStateException("Session changed before unary proof")
            signedFor += s
            SessionProof(issuedAtMs = 1, nonce = nonce, signature = Signature(signature = byteArrayOf(1), signingVersion = 2))
        }
    }

    private fun denial() = RpcResponseException("/Room/GetLocker", "POST", Codes.PERMISSION_DENIED, "403 - Owner attestation required") // as ktbuf surfaces it

    @Test fun ownerOnlyReadIssuedBeforeTheSessionWaitsAndIsThenAttested() = runTest {
        val f = Fixture(initial = null)
        val sent = mutableListOf<GetLockerRequest>()
        val read = async(start = CoroutineStart.UNDISPATCHED) {
            f.attestor.getLocker(GetLockerRequest(room, secret)) { sent += it; GetLockerResponse() }
        }
        runCurrent()
        assertTrue(sent.isEmpty(), "an owner-only read must not go out without proof")
        assertFalse(read.isCompleted)

        f.session.value = s1
        read.await()
        val request = sent.single()
        assertEquals(s1, request.sessionId)
        assertNotNull(request.ownerAttestation)
        assertNotNull(request.proof)
        assertEquals(listOf(s1), f.signedFor)
    }

    @Test fun wholeRoomAndBulkReadsAlsoWaitForTheSession() = runTest {
        val f = Fixture(initial = null)
        val all = mutableListOf<GetAllLockersRequest>(); val bulk = mutableListOf<GetLockersRequest>()
        val a = async(start = CoroutineStart.UNDISPATCHED) { f.attestor.getAllLockers(GetAllLockersRequest(roomId = room)) { all += it; GetAllLockersResponse() } }
        val b = async(start = CoroutineStart.UNDISPATCHED) { f.attestor.getLockers(GetLockersRequest(room, listOf(secret))) { bulk += it; GetLockersResponse() } }
        runCurrent()
        assertTrue(all.isEmpty() && bulk.isEmpty())
        f.session.value = s1
        a.await(); b.await()
        assertEquals(s1, all.single().sessionId); assertNotNull(all.single().ownerAttestation)
        assertEquals(s1, bulk.single().sessionId); assertNotNull(bulk.single().ownerAttestation)
    }

    @Test fun openScopeIsNotDelayed() = runTest {
        val f = Fixture(initial = null)
        val sent = mutableListOf<GetLockerRequest>()
        f.attestor.getLocker(GetLockerRequest(room, open)) { sent += it; GetLockerResponse() }
        val request = sent.single()
        assertNull(request.sessionId); assertNull(request.ownerAttestation); assertNull(request.proof)
        assertTrue((f.authority as Authority).attested.isEmpty())
    }

    @Test fun openScopeIsStillAttestedWhenASessionExists() = runTest {
        val f = Fixture(initial = s1)
        val sent = mutableListOf<GetLockerRequest>()
        f.attestor.getLocker(GetLockerRequest(room, open)) { sent += it; GetLockerResponse() }
        assertEquals(s1, sent.single().sessionId); assertNotNull(sent.single().ownerAttestation)
    }

    @Test fun defaultRequiresAttestationWaitsForEveryRead() = runTest {
        val authority = RoomReadAuthority { _, _, preimage -> Signature(signature = preimage.copyOf(4), signingVersion = 2) }
        assertTrue(authority.requiresAttestation(room, LockerKeyspace(1L)))
        assertTrue(authority.requiresAttestation(room, null))
        val f = Fixture(initial = null, authority = authority)
        val sent = mutableListOf<GetLockerRequest>()
        val read = async(start = CoroutineStart.UNDISPATCHED) { f.attestor.getLocker(GetLockerRequest(room, open)) { sent += it; GetLockerResponse() } }
        runCurrent(); assertTrue(sent.isEmpty())
        f.session.value = s1; read.await()
        assertEquals(s1, sent.single().sessionId)
    }

    @Test fun waitingReadIsCancellable() = runTest {
        val f = Fixture(initial = null)
        val sent = mutableListOf<GetLockerRequest>()
        val read = async(start = CoroutineStart.UNDISPATCHED) { f.attestor.getLocker(GetLockerRequest(room, secret)) { sent += it; GetLockerResponse() } }
        runCurrent()
        read.cancel()
        assertFailsWith<CancellationException> { read.await() }
        assertTrue(read.isCancelled)
        // A session opening later sends nothing for the cancelled read.
        f.session.value = s1; runCurrent()
        assertTrue(sent.isEmpty())
        // The caller's timeout bounds the wait too.
        f.session.value = null
        assertFailsWith<CancellationException> {
            withTimeout(1_000) { f.attestor.getLocker(GetLockerRequest(room, secret)) { sent += it; GetLockerResponse() } }
        }
        assertTrue(sent.isEmpty())
    }

    @Test fun streamFailureWhileWaitingSurfacesToTheCaller() = runTest {
        val attestor = OwnerReadAttestor(Authority(), { null }, { throw StreamClosedException() }) { _, _, _, _ -> error("unreachable") }
        assertFailsWith<StreamClosedException> { attestor.getLocker(GetLockerRequest(room, secret)) { error("must not send") } }
    }

    @Test fun denialUnderAReplacedSessionIsReattestedOnceWithTheCurrentSession() = runTest {
        val f = Fixture(initial = s1)
        val sent = mutableListOf<GetLockerRequest>()
        val response = f.attestor.getLocker(GetLockerRequest(room, secret)) { request ->
            sent += request
            if (sent.size == 1) { f.session.value = s2; throw denial() } // replaced while in flight
            GetLockerResponse()
        }
        assertNotNull(response)
        assertEquals(listOf(s1, s2), sent.map { it.sessionId })
        assertFalse(sent[0].proof!!.nonce.contentEquals(sent[1].proof!!.nonce), "the retry is a fresh attestation")
        assertEquals(listOf(s1, s2), f.signedFor)
    }

    @Test fun wholeRoomSnapshotAnsweredAfterASessionReplacementIsRerunOnce() = runTest {
        val f = Fixture(initial = s1)
        val sent = mutableListOf<GetAllLockersRequest>()
        f.attestor.getAllLockers(GetAllLockersRequest(roomId = room)) { request ->
            sent += request
            if (sent.size == 1) f.session.value = s2 // the server filtered: the attestation's session is gone
            GetAllLockersResponse()
        }
        assertEquals(listOf(s1, s2), sent.map { it.sessionId })
        // A keyspace-scoped snapshot is denied rather than filtered, so a success is final.
        f.session.value = s1; sent.clear()
        f.attestor.getAllLockers(GetAllLockersRequest(roomId = room, keyspace = LockerKeyspace(2L))) { request ->
            sent += request; f.session.value = s2; GetAllLockersResponse()
        }
        assertEquals(listOf(s1), sent.map { it.sessionId })
    }

    @Test fun replacedSessionRetriesAtMostOnce() = runTest {
        val f = Fixture(initial = s1)
        var calls = 0
        val denied = assertFailsWith<RpcResponseException> {
            f.attestor.getLocker(GetLockerRequest(room, secret)) {
                calls++
                f.session.value = if (f.session.value == s1) s2 else s1
                throw denial()
            }
        }
        assertEquals(Codes.PERMISSION_DENIED, denied.code)
        assertEquals(2, calls)
    }

    @Test fun denialUnderTheCurrentSessionIsAGenuineRefusal() = runTest {
        val f = Fixture(initial = s1)
        var calls = 0
        val denied = assertFailsWith<RpcResponseException> {
            f.attestor.getLocker(GetLockerRequest(room, secret)) { calls++; throw denial() }
        }
        assertEquals(Codes.PERMISSION_DENIED, denied.code)
        assertEquals(1, calls)
    }

    @Test fun otherFailuresAreNotRetriedEvenIfTheSessionChanged() = runTest {
        val f = Fixture(initial = s1)
        var calls = 0
        val failure = assertFailsWith<RpcResponseException> {
            f.attestor.getLocker(GetLockerRequest(room, secret)) {
                calls++; f.session.value = s2
                throw RpcResponseException("/Room/GetLocker", "POST", Codes.UNAVAILABLE, "down")
            }
        }
        assertEquals(Codes.UNAVAILABLE, failure.code)
        assertEquals(1, calls)
    }

    @Test fun sessionReplacedWhileSigningIsReattestedWithTheNewSession() = runTest {
        var current: SessionId? = s1
        var signs = 0
        val attestor = OwnerReadAttestor(Authority(), { current }, { current!! }) { _, s, _, nonce ->
            signs++
            if (signs == 1) { current = s2; throw IllegalStateException("Session changed while signing unary proof") }
            assertEquals(s2, s)
            SessionProof(issuedAtMs = 1, nonce = nonce, signature = Signature(signature = byteArrayOf(1), signingVersion = 2))
        }
        val sent = mutableListOf<GetLockerRequest>()
        attestor.getLocker(GetLockerRequest(room, secret)) { sent += it; GetLockerResponse() }
        assertEquals(s2, sent.single().sessionId)
    }
}
