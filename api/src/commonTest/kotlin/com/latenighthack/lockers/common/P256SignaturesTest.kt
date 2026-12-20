package com.latenighthack.lockers.common

import com.latenighthack.lockers.common.v1.SessionId
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertSame
import kotlin.test.assertTrue

class P256SignaturesTest {
    private fun hex(value: ByteArray) = value.joinToString("") { (it.toInt() and 255).toString(16).padStart(2, '0') }
    private fun unhex(value: String) =
        ByteArray(value.length / 2) { value.substring(it * 2, it * 2 + 2).toInt(16).toByte() }

    private val r = "11".repeat(32)
    private val order = "ffffffff00000000ffffffffffffffffbce6faada7179e84f3b9cac2fc632551"
    private val half = "7fffffff800000007fffffffffffffffde737d56d38bcf4279dce5617e3192a8"
    private val halfPlusOne = "7fffffff800000007fffffffffffffffde737d56d38bcf4279dce5617e3192a9"

    @Test fun lowSBoundaryIsHalfTheOrder() {
        assertTrue(P256Signatures.isLowS(unhex(r + half)))
        assertFalse(P256Signatures.isLowS(unhex(r + halfPlusOne)))
        assertTrue(P256Signatures.isLowS(unhex(r + "00".repeat(31) + "01")))
        assertFalse(P256Signatures.isLowS(unhex(r + half).copyOf(63)))
    }

    @Test fun highSIsReplacedByOrderMinusS() {
        // n = 2·half + 1, so n − (half + 1) = half.
        assertEquals(r + half, hex(P256Signatures.lowS(unhex(r + halfPlusOne))))
        // n − (n − 1) = 1.
        val nMinusOne = order.dropLast(2) + "50"
        assertEquals(r + "00".repeat(31) + "01", hex(P256Signatures.lowS(unhex(r + nMinusOne))))
        // A borrow across bytes: s = n − 0x0100 → 0x0100.
        val nMinus256 = order.dropLast(4) + "2451"
        assertEquals(r + "00".repeat(30) + "0100", hex(P256Signatures.lowS(unhex(r + nMinus256))))
    }

    @Test fun lowSOutOfRangeAndOtherLengthsAreUntouched() {
        val low = unhex(r + half)
        assertSame(low, P256Signatures.lowS(low))
        val atOrder = unhex(r + order)
        assertSame(atOrder, P256Signatures.lowS(atOrder))
        val der = ByteArray(71) { 0x30 }
        assertSame(der, P256Signatures.lowS(der))
        val input = unhex(r + halfPlusOne)
        P256Signatures.lowS(input)
        assertContentEquals(unhex(r + halfPlusOne), input, "the input is not modified")
    }

    @Test fun watchChallengeV1Preimage() {
        assertEquals(
            "000000000000001a6c6f636b6572732f77617463682d6368616c6c656e67652f7631" +
                "000000000000000201020000000000000003090909",
            hex(WatchChallengeSigning.contextV1(SessionId(byteArrayOf(1, 2)), byteArrayOf(9, 9, 9))))
        val material = byteArrayOf(9, 9, 9)
        val session = SessionId(byteArrayOf(1, 2))
        assertSame(material, WatchChallengeSigning.challenge(WatchChallengeSigning.RAW, session, material))
        assertContentEquals(WatchChallengeSigning.contextV1(byteArrayOf(1, 2), material),
            WatchChallengeSigning.challenge(WatchChallengeSigning.V1, session, material))
    }
}
