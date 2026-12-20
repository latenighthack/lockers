package com.latenighthack.lockers.common

import com.latenighthack.lockers.common.v1.RoomId
import com.latenighthack.lockers.common.v1.SessionId

/**
 * Owner-read attestation (owner-only access policies, enforced by the Go server; the
 * Kotlin server ignores the fields). The scope's effective lock key signs
 *
 * `bytes("lockers/owner-read/v1") ‖ bytes(room) ‖ int32_be(keyspace) ‖ bytes(session_id) ‖ bytes(nonce)`
 *
 * where `bytes(x)` is an 8-byte big-endian length then `x`, `keyspace` is [WHOLE_ROOM] for a
 * whole-room request, and `nonce` is the request's session proof nonce. The request then carries
 * the attestation and a session proof (operations below, or the subscription operations of
 * [SessionSigning]) over the same nonce.
 */
object OwnerReadSigning {
    const val DOMAIN = "lockers/owner-read/v1"
    /** Keyspace sentinel of a whole-room attestation; never an owner-only keyspace. */
    const val WHOLE_ROOM: Int = Int.MIN_VALUE

    const val GET_LOCKER = "get-locker"
    const val GET_LOCKERS = "get-lockers"
    const val GET_ALL_LOCKERS = "get-all-lockers"

    // Big-endian: the most significant byte's shift.
    private const val LONG_TOP_SHIFT = Long.SIZE_BITS - Byte.SIZE_BITS
    private const val INT_TOP_SHIFT = Int.SIZE_BITS - Byte.SIZE_BITS

    fun context(room: RoomId, keyspace: Int, sessionId: SessionId, nonce: ByteArray): ByteArray =
        context(room.rawValue, keyspace, sessionId.rawValue, nonce)

    fun context(room: ByteArray, keyspace: Int, sessionId: ByteArray, nonce: ByteArray): ByteArray {
        val bytes = mutableListOf<Byte>()
        fun long(value: Long) {
            for (shift in LONG_TOP_SHIFT downTo 0 step Byte.SIZE_BITS) bytes.add((value ushr shift).toByte())
        }
        fun field(value: ByteArray) { long(value.size.toLong()); bytes.addAll(value.toList()) }
        field(DOMAIN.encodeToByteArray())
        field(room)
        for (shift in INT_TOP_SHIFT downTo 0 step Byte.SIZE_BITS) bytes.add((keyspace ushr shift).toByte())
        field(sessionId)
        field(nonce)
        return bytes.toByteArray()
    }
}
