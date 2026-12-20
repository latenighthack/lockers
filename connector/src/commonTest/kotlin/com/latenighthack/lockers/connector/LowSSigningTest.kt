package com.latenighthack.lockers.connector

import com.latenighthack.ktcrypto.Secp256r1KeyPair
import com.latenighthack.ktcrypto.generate
import com.latenighthack.lockers.common.P256Signatures
import com.latenighthack.lockers.common.v1.Signature
import com.latenighthack.lockers.connector.internal.lowS
import com.latenighthack.lockers.connector.internal.signLowS
import kotlinx.coroutines.test.runTest
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertSame
import kotlin.test.assertTrue

/**
 * The Go server rejects high-S signatures and no ktcrypto platform normalises, so every signature
 * the connector produces must come out low-S, on every platform this test runs on (JVM, JS,
 * Apple, Android instrumented), and must still verify.
 */
class LowSSigningTest {
    @Test fun connectorSignaturesAreLowSAndVerify() = runTest {
        val key = Secp256r1KeyPair.generate()
        // P(all 48 raw signatures low-S by chance) = 2^-48: a missing normalisation fails here.
        repeat(48) {
            val message = Random.nextBytes(40)
            val signature = key.privateKey.signLowS(message)
            assertTrue(P256Signatures.isLowS(signature), "signature $it is high-S")
            assertTrue(key.publicKey.verify(message, signature), "signature $it does not verify")
        }
    }

    @Test fun appSuppliedSignaturesAreNormalised() {
        fun unhex(value: String) =
            ByteArray(value.length / 2) { value.substring(it * 2, it * 2 + 2).toInt(16).toByte() }
        val r = "22".repeat(32)
        val halfOrder = "7fffffff800000007fffffffffffffffde737d56d38bcf4279dce5617e3192a8"
        val halfOrderPlusOne = "7fffffff800000007fffffffffffffffde737d56d38bcf4279dce5617e3192a9"
        val high = Signature(signature = unhex(r + halfOrderPlusOne), signingVersion = 2)
        assertContentEquals(unhex(r + halfOrder), high.lowS().signature)
        val low = high.lowS()
        assertSame(low, low.lowS())
    }
}
