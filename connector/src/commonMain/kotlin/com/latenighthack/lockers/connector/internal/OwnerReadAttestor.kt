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
    private val sign: suspend (operation: String, session: SessionId, unsigned: ByteArray, nonce: ByteArray) -> SessionProof,
) {
    private suspend fun attest(room: RoomId?, keyspace: Long?, session: SessionId?, nonce: ByteArray): OwnerAttestation? {
        if (room == null || session == null || !attestable(keyspace)) return null
        val scope = keyspace?.toInt() ?: OwnerReadSigning.WHOLE_ROOM
        val signature = authority.attest(room, keyspace?.let { LockerKeyspace(it) },
            OwnerReadSigning.context(room, scope, session, nonce)) ?: return null
        return OwnerAttestation(signature = signature)
    }

    // Keyspaces outside int32 (and the whole-room sentinel) can never be owner-only; there is nothing to prove.
    private fun attestable(keyspace: Long?) =
        keyspace == null || (keyspace > Int.MIN_VALUE && keyspace <= Int.MAX_VALUE)

    private fun nonce() = Random.nextBytes(32)

    private fun SessionId?.sameAs(other: SessionId) = this != null && canonical() == other.canonical()

    /**
     * Sends [request] attested under the current session, waiting for one when [room]/[keyspace]
     * requires attestation. [attested] returns the signed request, or null when the authority
     * declines (the request is then sent unchanged).
     */
    private suspend fun <Req, Resp> attestedRead(
        request: Req, room: RoomId?, keyspace: Long?,
        /** True when the server answers a failed attestation by filtering rather than denying. */
        filtersSilently: Boolean = false,
        attested: suspend (session: SessionId) -> Req?,
        send: suspend (Req) -> Resp,
    ): Resp {
        if (room == null || !attestable(keyspace)) return send(request)
        val required = authority.requiresAttestation(room, keyspace?.let { LockerKeyspace(it) })
        var session = currentSession() ?: if (required) awaitSession() else return send(request)
        var replaced = false
        while (true) {
            val signed: Req? = try { attested(session) }
            catch (cancelled: CancellationException) { throw cancelled }
            catch (failure: Exception) {
                // signSessionRequest refuses a session that was replaced while signing.
                currentCoroutineContext().ensureActive()
                if (replaced || currentSession().sameAs(session)) throw failure
                replaced = true; session = awaitSession(); continue
            }
            if (signed == null) return send(request) // the authority declined: send unchanged
            try {
                val response = send(signed)
                // A whole-room snapshot is not denied, only filtered, when its session was replaced
                // in flight; re-run it once under the current session so owner-only keyspaces aren't lost.
                if (!filtersSilently || replaced || currentSession().sameAs(session)) return response
                currentCoroutineContext().ensureActive()
                replaced = true; session = awaitSession(); continue
            } catch (denied: RpcResponseException) {
                currentCoroutineContext().ensureActive()
                if (replaced || !denied.isOwnerAttestationDenial() || currentSession().sameAs(session)) throw denied
                replaced = true; session = awaitSession()
            }
        }
    }

    suspend fun getLocker(request: GetLockerRequest, send: suspend (GetLockerRequest) -> GetLockerResponse): GetLockerResponse =
        attestedRead(request, request.roomId, request.lockerId?.keyspace?.value ?: 0L, attested = { session ->
            val nonce = nonce()
            attest(request.roomId, request.lockerId?.keyspace?.value ?: 0L, session, nonce)?.let { attestation ->
                val unsigned = request.copy(sessionId = session, proof = null, ownerAttestation = attestation)
                unsigned.copy(proof = sign(OwnerReadSigning.GET_LOCKER, session, unsigned.toByteArray(), nonce))
            }
        }, send = send)

    suspend fun getLockers(request: GetLockersRequest, send: suspend (GetLockersRequest) -> GetLockersResponse): GetLockersResponse {
        val scope = request.lockerIds.map { it.keyspace?.value ?: 0L }.distinct().singleOrNull()
        return attestedRead(request, request.roomId, scope, attested = { session ->
            val nonce = nonce()
            attest(request.roomId, scope, session, nonce)?.let { attestation ->
                val unsigned = request.copy(sessionId = session, proof = null, ownerAttestation = attestation)
                unsigned.copy(proof = sign(OwnerReadSigning.GET_LOCKERS, session, unsigned.toByteArray(), nonce))
            }
        }, send = send)
    }

    suspend fun getAllLockers(request: GetAllLockersRequest, send: suspend (GetAllLockersRequest) -> GetAllLockersResponse): GetAllLockersResponse =
        attestedRead(request, request.roomId, request.keyspace?.value, filtersSilently = request.keyspace == null, attested = { session ->
            val nonce = nonce()
            attest(request.roomId, request.keyspace?.value, session, nonce)?.let { attestation ->
                val unsigned = request.copy(sessionId = session, proof = null, ownerAttestation = attestation)
                unsigned.copy(proof = sign(OwnerReadSigning.GET_ALL_LOCKERS, session, unsigned.toByteArray(), nonce))
            }
        }, send = send)

    /** Re-signs a subscribe-and-snapshot request (the caller's proof is replaced) when attested. */
    suspend fun subscribeAndSnapshot(request: SubscribeAndSnapshotRequest): SubscribeAndSnapshotRequest {
        val session = request.sessionId ?: return request
        val nonce = nonce()
        val attestation = attest(request.roomId, request.keyspaces.map { it.value }.distinct().singleOrNull(), session, nonce)
            ?: return request
        val unsigned = request.copy(proof = null, ownerAttestation = attestation)
        return unsigned.copy(proof = sign(SessionSigning.SNAPSHOT, session, unsigned.toByteArray(), nonce))
    }

    /** Subscribes are room-wide: a whole-room attestation marks the subscription owner-verified. */
    suspend fun subscription(request: SubscriptionRequest): SubscriptionRequest {
        if (request.kind !is SubscriptionRequest.OneOfKind.subscribe) return request
        val session = request.sessionId ?: return request
        val nonce = nonce()
        val attestation = attest(request.roomId, null, session, nonce) ?: return request
        val unsigned = request.copy(proof = null, ownerAttestation = attestation)
        return unsigned.copy(proof = sign(SessionSigning.SUBSCRIPTION, session, unsigned.toByteArray(), nonce))
    }

    companion object {
        /** The Go server's single, uniform owner-only denial (docs/go/OWNER-ONLY.md). */
        const val DENIAL_MESSAGE = "Owner attestation required"

        internal fun RpcResponseException.isOwnerAttestationDenial() =
            code == Codes.PERMISSION_DENIED && errorMessage.contains(DENIAL_MESSAGE)
    }
}
