package com.latenighthack.lockers.common

/**
 * Low-S normalisation of raw P-256 ECDSA signatures (64 bytes, `r ‖ s`, unsigned big-endian
 * halves).
 *
 * ECDSA is malleable: if `(r, s)` verifies, so does `(r, n − s)`. The Go server accepts only the
 * low form (`s ≤ n/2`); the Kotlin server (ktcrypto) accepts both. No ktcrypto platform (JVM and
 * Android BouncyCastle, WebCrypto, CryptoKit) normalises when signing, so the connector passes
 * every signature it produces or forwards through [lowS]. Apps that sign Lockers preimages
 * themselves (for example a connector `RoomReadAuthority` attestation) may call it too; the
 * connector normalises those as well.
 */
object P256Signatures {
    /** Raw signature length. */
    const val RAW_LENGTH = 64

    private const val HALF = RAW_LENGTH / 2
    private const val BYTE_MASK = 0xFF
    private const val HEX_RADIX = 16
    private const val HEX_DIGITS_PER_BYTE = 2

    /** The P-256 group order n. */
    private const val ORDER_HEX = "ffffffff00000000ffffffffffffffffbce6faada7179e84f3b9cac2fc632551"

    /** n, big-endian, one unsigned byte per element. */
    private val ORDER = IntArray(HALF) {
        ORDER_HEX.substring(it * HEX_DIGITS_PER_BYTE, (it + 1) * HEX_DIGITS_PER_BYTE).toInt(HEX_RADIX)
    }

    /** floor(n / 2), big-endian. */
    private val HALF_ORDER = IntArray(HALF).also { out ->
        var carry = 0
        for (i in 0 until HALF) {
            val v = (carry shl Byte.SIZE_BITS) or ORDER[i]
            out[i] = v ushr 1
            carry = v and 1
        }
    }

    private fun compareS(signature: ByteArray, to: IntArray): Int {
        for (i in 0 until HALF) {
            val a = signature[HALF + i].toInt() and BYTE_MASK
            if (a != to[i]) return a.compareTo(to[i])
        }
        return 0
    }

    /** Whether a 64-byte raw signature has `s ≤ n/2`. Other lengths are not low-S. */
    fun isLowS(signature: ByteArray): Boolean = signature.size == RAW_LENGTH && compareS(signature, HALF_ORDER) <= 0

    /**
     * Returns [signature] with `s` replaced by `n − s` when `s > n/2`. The result verifies for the
     * same key and message. Other lengths, low-S signatures and `s ≥ n` come back unchanged (the
     * same array).
     */
    fun lowS(signature: ByteArray): ByteArray {
        if (signature.size != RAW_LENGTH || isLowS(signature) || compareS(signature, ORDER) >= 0) return signature
        val out = signature.copyOf()
        var borrow = 0
        for (i in HALF - 1 downTo 0) {
            var v = ORDER[i] - (signature[HALF + i].toInt() and BYTE_MASK) - borrow
            borrow = if (v < 0) 1 else 0
            if (v < 0) v += 1 shl Byte.SIZE_BITS
            out[HALF + i] = v.toByte()
        }
        return out
    }
}
