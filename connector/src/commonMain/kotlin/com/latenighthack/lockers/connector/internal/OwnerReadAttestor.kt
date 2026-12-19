package com.latenighthack.lockers.connector.internal

import com.latenighthack.lockers.common.OwnerReadSigning
import com.latenighthack.lockers.common.SessionSigning
import com.latenighthack.lockers.common.v1.LockerKeyspace
import com.latenighthack.lockers.common.v1.OwnerAttestation
import com.latenighthack.lockers.common.v1.RoomId
import com.latenighthack.lockers.common.v1.SessionId
import com.latenighthack.lockers.common.v1.SessionProof
import com.latenighthack.lockers.connector.RoomReadAuthority
import com.latenighthack.lockers.room.v1.GetAllLockersRequest
import com.latenighthack.lockers.room.v1.GetLockerRequest
import com.latenighthack.lockers.room.v1.GetLockersRequest
import com.latenighthack.lockers.room.v1.SubscribeAndSnapshotRequest
import com.latenighthack.lockers.room.v1.SubscriptionRequest
import com.latenighthack.lockers.room.v1.toByteArray
import kotlin.random.Random

/**
 * Attaches owner attestations (via [RoomReadAuthority]) and the matching session proof to read
 * and subscribe requests. The proof nonce is chosen first; the attestation binds it, and the
 * session proof then signs the request including the attestation.
 */
internal class OwnerReadAttestor(
    private val authority: RoomReadAuthority,
    private val currentSession: () -> SessionId?,
    private val sign: suspend (operation: String, session: SessionId, unsigned: ByteArray, nonce: ByteArray) -> SessionProof,
) {
    private suspend fun attest(room: RoomId?, keyspace: Long?, session: SessionId?, nonce: ByteArray): OwnerAttestation? {
        if (room == null || session == null) return null
        // Keyspaces outside int32 can never be owner-only; there is nothing to prove.
        if (keyspace != null && (keyspace < Int.MIN_VALUE || keyspace > Int.MAX_VALUE || keyspace == Int.MIN_VALUE.toLong())) return null
        val scope = keyspace?.toInt() ?: OwnerReadSigning.WHOLE_ROOM
        val signature = authority.attest(room, keyspace?.let { LockerKeyspace(it) },
            OwnerReadSigning.context(room, scope, session, nonce)) ?: return null
        return OwnerAttestation(signature = signature)
    }

    private fun nonce() = Random.nextBytes(32)

    suspend fun getLocker(request: GetLockerRequest): GetLockerRequest {
        val session = currentSession() ?: return request
        val nonce = nonce()
        val attestation = attest(request.roomId, request.lockerId?.keyspace?.value ?: 0L, session, nonce) ?: return request
        val unsigned = request.copy(sessionId = session, proof = null, ownerAttestation = attestation)
        return unsigned.copy(proof = sign(OwnerReadSigning.GET_LOCKER, session, unsigned.toByteArray(), nonce))
    }

    suspend fun getLockers(request: GetLockersRequest): GetLockersRequest {
        val session = currentSession() ?: return request
        val nonce = nonce()
        val spaces = request.lockerIds.map { it.keyspace?.value ?: 0L }.distinct()
        val attestation = attest(request.roomId, spaces.singleOrNull(), session, nonce) ?: return request
        val unsigned = request.copy(sessionId = session, proof = null, ownerAttestation = attestation)
        return unsigned.copy(proof = sign(OwnerReadSigning.GET_LOCKERS, session, unsigned.toByteArray(), nonce))
    }

    suspend fun getAllLockers(request: GetAllLockersRequest): GetAllLockersRequest {
        val session = currentSession() ?: return request
        val nonce = nonce()
        val attestation = attest(request.roomId, request.keyspace?.value, session, nonce) ?: return request
        val unsigned = request.copy(sessionId = session, proof = null, ownerAttestation = attestation)
        return unsigned.copy(proof = sign(OwnerReadSigning.GET_ALL_LOCKERS, session, unsigned.toByteArray(), nonce))
    }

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
}
