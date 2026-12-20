package com.latenighthack.lockers.server

import com.latenighthack.ktcrypto.Secp256r1KeyPair
import com.latenighthack.ktcrypto.encode
import com.latenighthack.ktcrypto.fromPrivateKey
import com.latenighthack.lockers.common.OwnerReadSigning
import com.latenighthack.lockers.common.P256Signatures
import com.latenighthack.lockers.common.SessionSigning
import com.latenighthack.lockers.common.v1.*
import com.latenighthack.lockers.room.v1.GetAllLockersRequest
import com.latenighthack.lockers.room.v1.GetLockerRequest
import com.latenighthack.lockers.room.v1.GetLockersRequest
import com.latenighthack.lockers.room.v1.SubscribeAndSnapshotRequest
import com.latenighthack.lockers.room.v1.SubscriptionRequest
import com.latenighthack.lockers.room.v1.toByteArray
import kotlinx.coroutines.runBlocking
import java.io.File
import java.math.BigInteger
import java.security.AlgorithmParameters
import java.security.KeyFactory
import java.security.MessageDigest
import java.security.SecureRandom
import java.security.spec.ECGenParameterSpec
import java.security.spec.ECParameterSpec
import java.security.spec.ECPrivateKeySpec
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * Produces `docs/protocol/owner-read-v1.json` with the connector's encoder
 * ([OwnerReadSigning]) and ktbuf request encodings, consumed byte for byte by
 * `go/internal/signing` (owner_fixtures_test.go). Signatures use a seeded nonce, so the
 * file is reproducible; the test fails when it drifts. Regenerate with
 * `LOCKERS_WRITE_GO_FIXTURES=1 ./gradlew :server:test --tests com.latenighthack.lockers.server.OwnerReadFixturesTest --rerun`.
 */
class OwnerReadFixturesTest {
    @Test fun committedOwnerReadFixturesMatchKotlin() = runBlocking {
        val produced = toJson(generate()) + "\n"
        val file = File(repoRoot(), "docs/protocol/owner-read-v1.json")
        if (System.getenv("LOCKERS_WRITE_GO_FIXTURES") == "1" || !file.exists()) file.writeText(produced)
        assertEquals(file.readText(), produced, "owner-read-v1.json drifted from Kotlin; regenerate with LOCKERS_WRITE_GO_FIXTURES=1")
    }

    private val privateA = ByteArray(32) { 0x11 }
    private val privateB = ByteArray(32) { 0x22 }

    private suspend fun generate(): Map<String, Any?> {
        val publicA = Secp256r1KeyPair.fromPrivateKey(privateA)!!.publicKey.encode()
        val publicB = Secp256r1KeyPair.fromPrivateKey(privateB)!!.publicKey.encode()
        val room = "account-room".encodeToByteArray()
        val session = ByteArray(16) { (it + 1).toByte() }
        val nonce = ByteArray(32) { (0xA0 + it).toByte() }
        val cases = listOf(
            Triple("keyspace 2", room, 2), Triple("keyspace 0", room, 0), Triple("negative keyspace", room, -7),
            Triple("max keyspace", room, Int.MAX_VALUE), Triple("whole room", room, OwnerReadSigning.WHOLE_ROOM),
            Triple("public-keyed room, whole room", publicA + byteArrayOf(0x6B), OwnerReadSigning.WHOLE_ROOM),
        )
        val preimages = cases.map { (name, r, ks) ->
            linkedMapOf("name" to name, "room" to hex(r), "keyspace" to ks, "session_id" to hex(session), "nonce" to hex(nonce),
                "preimage" to hex(OwnerReadSigning.context(RoomId(r), ks, SessionId(session), nonce)))
        } + listOf(linkedMapOf("name" to "empty nonce", "room" to hex(room), "keyspace" to 3, "session_id" to hex(session),
            "nonce" to "", "preimage" to hex(OwnerReadSigning.context(room, 3, session, byteArrayOf()))))

        val signed = OwnerReadSigning.context(room, 2, session, nonce)
        val sigA = sign(privateA, signed)
        val attestations = listOf(
            linkedMapOf("name" to "owner key", "public_key" to hex(publicA), "preimage" to hex(signed), "signature" to hex(sigA), "valid" to true),
            linkedMapOf("name" to "other key", "public_key" to hex(publicA), "preimage" to hex(signed),
                "signature" to hex(sign(privateB, signed)), "valid" to false),
            linkedMapOf("name" to "other session", "public_key" to hex(publicA),
                "preimage" to hex(OwnerReadSigning.context(room, 2, ByteArray(16) { 9 }, nonce)), "signature" to hex(sigA), "valid" to false),
            linkedMapOf("name" to "whole-room signature for a keyspace", "public_key" to hex(publicA), "preimage" to hex(signed),
                "signature" to hex(sign(privateA, OwnerReadSigning.context(room, OwnerReadSigning.WHOLE_ROOM, session, nonce))), "valid" to false),
            linkedMapOf("name" to "key b", "public_key" to hex(publicB), "preimage" to hex(signed),
                "signature" to hex(sign(privateB, signed)), "valid" to true),
            linkedMapOf("name" to "owner key, high-S", "public_key" to hex(publicA), "preimage" to hex(signed),
                "signature" to hex(highS(sigA)), "valid" to false),
        )

        val roomId = RoomId(room); val sessionId = SessionId(session)
        val attestation = OwnerAttestation(signature = Signature(publicKey = Secp256R1Key.PublicKey(publicA), signature = sigA, signingVersion = 2))
        val requests = listOf(
            Triple(OwnerReadSigning.GET_LOCKER, "GetLockerRequest", GetLockerRequest(roomId, LockerId("secret".encodeToByteArray(), LockerKeyspace(2)),
                sessionId = sessionId, ownerAttestation = attestation).toByteArray()),
            Triple(OwnerReadSigning.GET_LOCKERS, "GetLockersRequest", GetLockersRequest(roomId, listOf(
                LockerId("a".encodeToByteArray(), LockerKeyspace(2)), LockerId("b".encodeToByteArray())),
                sessionId = sessionId, ownerAttestation = attestation).toByteArray()),
            Triple(OwnerReadSigning.GET_ALL_LOCKERS, "GetAllLockersRequest", GetAllLockersRequest(roomId, LockerKeyspace(2), pageSize = 64,
                pageToken = ByteArray(36) { 7 }, sessionId = sessionId, ownerAttestation = attestation).toByteArray()),
            Triple(OwnerReadSigning.GET_ALL_LOCKERS, "GetAllLockersRequest", GetAllLockersRequest(roomId, sessionId = sessionId,
                ownerAttestation = attestation).toByteArray()),
            Triple(SessionSigning.SUBSCRIPTION, "SubscriptionRequest", SubscriptionRequest(sessionId = sessionId, roomId = roomId, intentRevision = 3,
                kind = SubscriptionRequest.OneOfKind.subscribe(SubscriptionRequest.Subscribe()), ownerAttestation = attestation).toByteArray()),
            Triple(SessionSigning.SNAPSHOT, "SubscribeAndSnapshotRequest", SubscribeAndSnapshotRequest(roomId = roomId, sessionId = sessionId,
                keyspaces = listOf(LockerKeyspace(2)), pageSize = 64, intentRevision = 4, ownerAttestation = attestation).toByteArray()),
        ).map { (op, type, wire) ->
            linkedMapOf("operation" to op, "type" to type, "unsigned_request" to hex(wire), "request_digest" to hex(sha256(wire)))
        }
        return linkedMapOf(
            "domain" to OwnerReadSigning.DOMAIN,
            "whole_room_keyspace" to OwnerReadSigning.WHOLE_ROOM,
            "layout" to "bytes(domain) || bytes(room) || int32_be(keyspace) || bytes(session_id) || bytes(nonce); bytes(x) = u64_be(len(x)) || x",
            "preimages" to preimages,
            "attestations" to attestations,
            "requests" to requests,
        )
    }

    // --- deterministic ECDSA P-256 (as GoSigningFixturesTest) ---------------------------

    private val ecParams: ECParameterSpec = AlgorithmParameters.getInstance("EC")
        .apply { init(ECGenParameterSpec("secp256r1")) }.getParameterSpec(ECParameterSpec::class.java)

    private fun sign(private: ByteArray, message: ByteArray): ByteArray {
        val privateKey = KeyFactory.getInstance("EC").generatePrivate(ECPrivateKeySpec(BigInteger(1, private), ecParams))
        val seed = sha256(private + message)
        val random = object : SecureRandom() {
            var counter = 0
            override fun nextBytes(bytes: ByteArray) {
                var offset = 0
                while (offset < bytes.size) {
                    val block = sha256(seed + byteArrayOf((counter++).toByte()))
                    val n = minOf(block.size, bytes.size - offset)
                    block.copyInto(bytes, offset, 0, n)
                    offset += n
                }
            }
        }
        val signer = java.security.Signature.getInstance("SHA256withECDSA", "SunEC")
        signer.initSign(privateKey, random)
        signer.update(message)
        val der = signer.sign()
        var offset = 2
        require(der[0] == 0x30.toByte() && der[offset++] == 0x02.toByte())
        val rLen = der[offset++].toInt()
        val r = BigInteger(1, der.copyOfRange(offset, offset + rLen)); offset += rLen
        require(der[offset++] == 0x02.toByte())
        val s = BigInteger(1, der.copyOfRange(offset + 1, offset + 1 + der[offset].toInt()))
        // Low-S, as the connector normalises every signature (the Go server rejects high-S).
        return P256Signatures.lowS(fixed(r) + fixed(s))
    }

    private fun highS(raw: ByteArray): ByteArray =
        raw.copyOfRange(0, 32) + fixed(ecParams.order - BigInteger(1, raw.copyOfRange(32, 64)))

    private fun fixed(value: BigInteger): ByteArray {
        val raw = value.toByteArray().dropWhile { it == 0.toByte() }.toByteArray()
        return ByteArray(32 - raw.size) + raw
    }

    private fun sha256(value: ByteArray) = MessageDigest.getInstance("SHA-256").digest(value)
    private fun hex(value: ByteArray) = value.joinToString("") { (it.toInt() and 255).toString(16).padStart(2, '0') }
    private fun repoRoot(): File {
        var dir: File? = File("").absoluteFile
        while (dir != null && !File(dir, "settings.gradle.kts").exists()) dir = dir.parentFile
        return requireNotNull(dir) { "repository root not found" }
    }

    private fun toJson(value: Any?, indent: String = ""): String = when (value) {
        null -> "null"
        is String -> "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
        is Boolean, is Int, is Long -> value.toString()
        is Map<*, *> -> if (value.isEmpty()) "{}" else value.entries.joinToString(",\n", "{\n", "\n$indent}") { (k, v) ->
            "$indent  " + toJson(k.toString()) + ": " + toJson(v, "$indent  ")
        }
        is List<*> -> if (value.isEmpty()) "[]" else value.joinToString(",\n", "[\n", "\n$indent]") { "$indent  " + toJson(it, "$indent  ") }
        else -> error("unsupported ${value::class}")
    }
}
