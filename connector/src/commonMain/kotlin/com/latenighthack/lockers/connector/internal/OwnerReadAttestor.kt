package com.latenighthack.lockers.connector.internal

import com.latenighthack.ktbuf.net.RpcResponseException
import com.latenighthack.ktbuf.proto.Codes
import com.latenighthack.lockers.common.OwnerReadSigning
import com.latenighthack.lockers.common.SessionSigning
import com.latenighthack.lockers.common.v1.LockerKeyspace
import com.latenighthack.lockers.common.v1.OwnerAttestation
import com.latenighthack.lockers.common.v1.RoomId
import com.latenighthack.lockers.common.v1.SessionId
import com.latenighthack.lockers.common.v1.SessionProof
import com.latenighthack.lockers.connector.RoomReadAuthority
import com.latenighthack.lockers.connector.canonical
import com.latenighthack.lockers.room.v1.GetAllLockersRequest
import com.latenighthack.lockers.room.v1.GetAllLockersResponse
import com.latenighthack.lockers.room.v1.GetLockerRequest
import com.latenighthack.lockers.room.v1.GetLockerResponse
import com.latenighthack.lockers.room.v1.GetLockersRequest
import com.latenighthack.lockers.room.v1.GetLockersResponse
import com.latenighthack.lockers.room.v1.SubscribeAndSnapshotRequest
import com.latenighthack.lockers.room.v1.SubscriptionRequest
import com.latenighthack.lockers.room.v1.toByteArray
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlin.random.Random

/**
 * Attaches owner attestations (via [RoomReadAuthority]) and the matching session proof to read
 * and subscribe requests. The proof nonce is chosen first; the attestation binds it, and the
 * session proof then signs the request including the attestation.
 *
 * Unary reads (GetLocker, GetLockers, GetAllLockers) are bound to the current session. When the
 * authority says a scope [requires attestation][RoomReadAuthority.requiresAttestation] and no
 * session has opened yet, the read suspends in [awaitSession] instead of going out without proof.
 * If the session is replaced between attesting and the server's answer, a read denied with
 * "Owner attestation required" is re-attested once under the current session and sent again. A
 * denial for a read signed under the session that is still current is a genuine refusal and is
 * never retried. A whole-room GetAllLockers is filtered rather than denied, so it is re-run once
 * when the session was replaced before its answer arrived.
 *
 * Subscribes (SubscribeAndSnapshot, Subscription) carry the session they were issued for. Callers
 * only issue them once a session exists and re-issue them for every new session, so they are
 * attested with that session and never retried here.
 */
internal class OwnerReadAttestor(
    private val authority: RoomReadAuthority,
    private val currentSession: () -> SessionId?,
    /** Suspends until a session is open and returns it; throws if the stream fails or closes. */
    private val awaitSession: suspend () -> SessionId,
    private val sign: suspend (
        operation: String, session: SessionId, unsigned: ByteArray, nonce: ByteArray,
    ) -> SessionProof,
) {
    /**
     * Sends [read] attested under the current session, waiting for one when [room]/[keyspace]
     * requires attestation. When the authority declines the request is sent unchanged.
     */
    private suspend fun <Req, Resp> attestedRead(room: RoomId?, keyspace: Long?, read: Read<Req, Resp>): Resp {
        val start = if (room == null || !attestable(keyspace)) null else {
            val required = authority.requiresAttestation(room, keyspace?.let { LockerKeyspace(it) })
            currentSession() ?: if (required) awaitSession() else null
        }
        if (start == null) return read.send(read.request)
        var outcome = attempt(start, replaced = false, read)
        if (outcome is Attempt.Replaced) outcome = attempt(awaitSession(), replaced = true, read)
        // A repeated attempt never asks for another replacement.
        return (outcome as Attempt.Done).response
    }

    /** True when the session an attempt used is no longer current, so the attempt is due once more. */
    private suspend fun retryable(session: SessionId, replaced: Boolean): Boolean {
        currentCoroutineContext().ensureActive()
        return !replaced && !currentSession().sameAs(session)
    }

    /** Signs for [session]; null when signing failed because that session was replaced meanwhile. */
    private suspend fun <Req> signing(session: SessionId, replaced: Boolean, read: Read<Req, *>): Signed<Req>? =
        try { Signed(read.attested(session)) }
        catch (cancelled: CancellationException) { throw cancelled }
        catch (failure: Exception) {
            // signSessionRequest refuses a session that was replaced while signing.
            if (retryable(session, replaced)) null else throw failure
        }

    private suspend fun <Req, Resp> attempt(
        session: SessionId, replaced: Boolean, read: Read<Req, Resp>,
    ): Attempt<Resp> {
        val signed = (signing(session, replaced, read) ?: return Attempt.Replaced).request
        // When the authority declined, the request is sent unchanged.
        val outcome: Attempt<Resp> = try { Attempt.Done(read.send(signed ?: read.request)) }
        catch (denied: RpcResponseException) {
            val retry = signed != null && denied.isOwnerAttestationDenial() && retryable(session, replaced)
            if (retry) Attempt.Replaced else throw denied
        }
        // A whole-room snapshot is not denied, only filtered, when its session was replaced
        // in flight; re-run it once under the current session so owner-only keyspaces aren't lost.
        val filtered = outcome is Attempt.Done && signed != null && read.filtersSilently && retryable(session, replaced)
        return if (filtered) Attempt.Replaced else outcome
    }

    private fun <Req> signer(
        room: RoomId?, keyspace: Long?, operation: String,
        prepare: (session: SessionId, attestation: OwnerAttestation) -> Req,
        prove: suspend (unsigned: Req, sign: suspend (encoded: ByteArray) -> SessionProof) -> Req,
    ): suspend (SessionId) -> Req? = { session ->
        val nonce = nonce()
        val signature = if (room == null || !attestable(keyspace)) null else authority.attest(
            room, keyspace?.let { LockerKeyspace(it) },
            OwnerReadSigning.context(room, keyspace?.toInt() ?: OwnerReadSigning.WHOLE_ROOM, session, nonce))
        // The app's signer may emit high-S (no ktcrypto platform normalises); the Go server needs low-S.
        signature?.let { OwnerAttestation(signature = it.lowS()) }?.let { attestation ->
            prove(prepare(session, attestation)) { encoded -> sign(operation, session, encoded, nonce) }
        }
    }

    suspend fun getLocker(
        request: GetLockerRequest, send: suspend (GetLockerRequest) -> GetLockerResponse,
    ): GetLockerResponse {
        val keyspace = request.lockerId?.keyspace?.value ?: 0L
        val attested = signer(request.roomId, keyspace, OwnerReadSigning.GET_LOCKER,
            { session, attestation -> request.copy(sessionId = session, proof = null, ownerAttestation = attestation) },
            { unsigned, sign -> unsigned.copy(proof = sign(unsigned.toByteArray())) })
        return attestedRead(request.roomId, keyspace, Read(request, filtersSilently = false, attested, send))
    }

    suspend fun getLockers(
        request: GetLockersRequest, send: suspend (GetLockersRequest) -> GetLockersResponse,
    ): GetLockersResponse {
        val scope = request.lockerIds.map { it.keyspace?.value ?: 0L }.distinct().singleOrNull()
        val attested = signer(request.roomId, scope, OwnerReadSigning.GET_LOCKERS,
            { session, attestation -> request.copy(sessionId = session, proof = null, ownerAttestation = attestation) },
            { unsigned, sign -> unsigned.copy(proof = sign(unsigned.toByteArray())) })
        return attestedRead(request.roomId, scope, Read(request, filtersSilently = false, attested, send))
    }

    suspend fun getAllLockers(
        request: GetAllLockersRequest, send: suspend (GetAllLockersRequest) -> GetAllLockersResponse,
    ): GetAllLockersResponse {
        val keyspace = request.keyspace?.value
        val attested = signer(request.roomId, keyspace, OwnerReadSigning.GET_ALL_LOCKERS,
            { session, attestation -> request.copy(sessionId = session, proof = null, ownerAttestation = attestation) },
            { unsigned, sign -> unsigned.copy(proof = sign(unsigned.toByteArray())) })
        return attestedRead(request.roomId, keyspace, Read(request, filtersSilently = keyspace == null, attested, send))
    }

    /** Re-signs a subscribe-and-snapshot request (the caller's proof is replaced) when attested. */
    suspend fun subscribeAndSnapshot(request: SubscribeAndSnapshotRequest): SubscribeAndSnapshotRequest {
        val session = request.sessionId ?: return request
        val keyspace = request.keyspaces.map { it.value }.distinct().singleOrNull()
        return signer(request.roomId, keyspace, SessionSigning.SNAPSHOT,
            { _, attestation -> request.copy(proof = null, ownerAttestation = attestation) },
            { unsigned, sign -> unsigned.copy(proof = sign(unsigned.toByteArray())) })(session) ?: request
    }

    /** Subscribes are room-wide: a whole-room attestation marks the subscription owner-verified. */
    suspend fun subscription(request: SubscriptionRequest): SubscriptionRequest {
        val session = request.sessionId.takeIf { request.kind is SubscriptionRequest.OneOfKind.subscribe }
            ?: return request
        return signer(request.roomId, null, SessionSigning.SUBSCRIPTION,
            { _, attestation -> request.copy(proof = null, ownerAttestation = attestation) },
            { unsigned, sign -> unsigned.copy(proof = sign(unsigned.toByteArray())) })(session) ?: request
    }

    companion object {
        /** The Go server's single, uniform owner-only denial (docs/go/OWNER-ONLY.md). */
        const val DENIAL_MESSAGE = "Owner attestation required"

        internal fun RpcResponseException.isOwnerAttestationDenial() =
            code == Codes.PERMISSION_DENIED && errorMessage.contains(DENIAL_MESSAGE)
    }
}

private const val NONCE_BYTES = 32

private fun nonce() = Random.nextBytes(NONCE_BYTES)

// Keyspaces outside int32 (and the whole-room sentinel) can never be owner-only; there is nothing to prove.
private fun attestable(keyspace: Long?) =
    keyspace == null || (keyspace > Int.MIN_VALUE && keyspace <= Int.MAX_VALUE)

private fun SessionId?.sameAs(other: SessionId) = this != null && canonical() == other.canonical()

/** One read: [attested] returns the signed request for a session, or null when the authority declines. */
private class Read<Req, Resp>(
    val request: Req,
    /** True when the server answers a failed attestation by filtering rather than denying. */
    val filtersSilently: Boolean,
    val attested: suspend (session: SessionId) -> Req?,
    val send: suspend (Req) -> Resp,
)

/** An attempt either produced the answer or must be repeated once under the replacement session. */
private sealed interface Attempt<out Resp> {
    class Done<Resp>(val response: Resp) : Attempt<Resp>
    data object Replaced : Attempt<Nothing>
}

/** The signed request of one attempt, or null when the authority declined to attest. */
private class Signed<Req>(val request: Req?)
