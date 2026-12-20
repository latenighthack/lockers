package com.latenighthack.lockers.common

import com.latenighthack.lockers.common.v1.SessionId

/**
 * WatchSession Open challenge signing. A server advertises the version it verifies in
 * `CapabilitiesResponse.watch_challenge_version`:
 *
 * - [RAW] (0, absent; the Kotlin server and Go builds before the field existed): the session key
 *   signs the raw `next_sequence_key` bytes.
 * - [V1] (1; the Go server): the session key signs
 *   `bytes("lockers/watch-challenge/v1") ‖ bytes(session_id) ‖ bytes(next_sequence_key)`,
 *   where `bytes(x)` is an 8-byte big-endian length then `x`. Raw signatures are rejected.
 *
 * This connector knows no version above [V1]; [challenge] signs [V1] for any positive version (a
 * server that only accepted a newer version would answer INVALID_SEQUENCE).
 */
object WatchChallengeSigning {
    const val RAW = 0
    const val V1 = 1
    const val DOMAIN_V1 = "lockers/watch-challenge/v1"

    // Big-endian: the most significant byte's shift.
    private const val LONG_TOP_SHIFT = Long.SIZE_BITS - Byte.SIZE_BITS

    /** The version-1 preimage. */
    fun contextV1(sessionId: SessionId, nextSequenceKey: ByteArray): ByteArray =
        contextV1(sessionId.rawValue, nextSequenceKey)

    fun contextV1(sessionId: ByteArray, nextSequenceKey: ByteArray): ByteArray {
        val bytes = mutableListOf<Byte>()
        fun field(value: ByteArray) {
            val size = value.size.toLong()
            for (shift in LONG_TOP_SHIFT downTo 0 step Byte.SIZE_BITS) bytes.add((size ushr shift).toByte())
            bytes.addAll(value.toList())
        }
        field(DOMAIN_V1.encodeToByteArray())
        field(sessionId)
        field(nextSequenceKey)
        return bytes.toByteArray()
    }

    /** The bytes to sign for [version]: the raw material for [RAW] (or a negative value), else the [V1] preimage. */
    fun challenge(version: Int, sessionId: SessionId, nextSequenceKey: ByteArray): ByteArray =
        if (version <= RAW) nextSequenceKey else contextV1(sessionId, nextSequenceKey)
}
