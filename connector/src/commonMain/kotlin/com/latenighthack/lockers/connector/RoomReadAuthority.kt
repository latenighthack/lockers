package com.latenighthack.lockers.connector

import com.latenighthack.lockers.common.v1.LockerKeyspace
import com.latenighthack.lockers.common.v1.RoomId
import com.latenighthack.lockers.common.v1.Signature

/**
 * Optional owner-read hook for servers with an owner-only access policy (the Go server; the
 * Kotlin server ignores everything it adds). Called before each read and subscribe request
 * (GetLocker, GetLockers, GetAllLockers, SubscribeAndSnapshot, Subscription(Subscribe)).
 *
 * Return a signature by the scope's effective lock key over [preimage]
 * ([com.latenighthack.lockers.common.OwnerReadSigning.context]) to prove ownership, or null to
 * send the request unchanged. [keyspace] is the request's single keyspace, or null for a
 * whole-room request (which the server verifies against the ROOM lock key). The signature must
 * be raw r‖s (64 bytes). When a signature is returned, the request also carries the current
 * session id and a session proof bound to the same nonce, so it cannot be replayed into another
 * session or request.
 *
 * Attestations are bound to a session, so reads issued before the client's session has opened
 * (for example right after an app restart, while still offline) wait for it; see
 * [requiresAttestation].
 */
fun interface RoomReadAuthority {
    suspend fun attest(room: RoomId, keyspace: LockerKeyspace?, preimage: ByteArray): Signature?

    /**
     * Whether a read of [room]/[keyspace] ([keyspace] is null for a whole-room read) must carry an
     * owner attestation. Must be cheap and must not suspend; it runs on every read.
     *
     * When this returns true and no session is open yet, GetLocker, GetLockers and GetAllLockers
     * suspend until the session opens and are then attested, instead of going out without proof
     * (which an owner-only scope answers with PERMISSION_DENIED, or a whole-room snapshot answers
     * with owner-only keyspaces silently left out). The wait honours caller cancellation and ends
     * with StreamFailedException/StreamClosedException if the client fails or closes first; wrap
     * the call in `withTimeout` to bound it.
     *
     * Return false for open keyspaces (those the server's policy does not mark owner-only) so
     * their reads are never delayed: they are sent at once, and still attested by [attest] when a
     * session already exists. The default, true, waits for every read.
     */
    fun requiresAttestation(room: RoomId, keyspace: LockerKeyspace?): Boolean = true
}
