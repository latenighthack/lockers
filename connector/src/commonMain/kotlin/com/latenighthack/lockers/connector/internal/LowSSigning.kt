package com.latenighthack.lockers.connector.internal

import com.latenighthack.ktcrypto.PrivateKey
import com.latenighthack.lockers.common.P256Signatures
import com.latenighthack.lockers.common.v1.Signature

/**
 * Signs [message] and normalises the raw r‖s result to low-S. No ktcrypto platform normalises,
 * and the Go server rejects high-S signatures; the Kotlin server accepts either form. Every
 * signature the connector produces goes through here.
 */
internal suspend fun PrivateKey.signLowS(message: ByteArray): ByteArray = P256Signatures.lowS(sign(message))

/** [signature] with its raw bytes normalised to low-S (app-supplied signatures, e.g. owner attestations). */
internal fun Signature.lowS(): Signature {
    val normalised = P256Signatures.lowS(signature)
    return if (normalised === signature) this else copy(signature = normalised)
}
