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
 */
fun interface RoomReadAuthority {
    suspend fun attest(room: RoomId, keyspace: LockerKeyspace?, preimage: ByteArray): Signature?
}
