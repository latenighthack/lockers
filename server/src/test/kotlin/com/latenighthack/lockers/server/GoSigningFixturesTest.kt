package com.latenighthack.lockers.server

import com.latenighthack.ktbuf.net.RpcResponseException
import com.latenighthack.ktcrypto.Secp256r1KeyPair
import com.latenighthack.ktcrypto.Secp256r1PublicKey
import com.latenighthack.ktcrypto.decode
import com.latenighthack.ktcrypto.encode
import com.latenighthack.ktcrypto.fromPrivateKey
import com.latenighthack.lockers.common.LockerSigning
import com.latenighthack.lockers.common.P256Signatures
import com.latenighthack.lockers.common.RoomKeying
import com.latenighthack.lockers.common.SessionSigning
import com.latenighthack.lockers.common.WatchChallengeSigning
import com.latenighthack.lockers.common.v1.*
import com.latenighthack.lockers.room.v1.PostLockerChangeRequest
import com.latenighthack.lockers.room.v1.fromByteArray
import com.latenighthack.lockers.room.v1.toByteArray
import com.latenighthack.lockers.push.v1.fromByteArray
import com.latenighthack.lockers.push.v1.toByteArray
import com.latenighthack.lockers.session.v1.fromByteArray
import com.latenighthack.lockers.session.v1.toByteArray
import com.latenighthack.lockers.server.services.room.v1.LockStoreImpl
import com.latenighthack.lockers.server.services.room.v1.LockVerifier
import com.latenighthack.lockers.server.services.session.v1.SessionProofVerifier
import com.latenighthack.lockers.server.services.session.v1.SessionStoreImpl
import com.latenighthack.lockers.server.storage.v1.ServerLock
import com.latenighthack.lockers.server.storage.v1.ServerLockerId
import com.latenighthack.lockers.server.storage.v1.ServerRoomId
import com.latenighthack.lockers.server.storage.v1.ServerSession
import com.latenighthack.lockers.server.storage.v1.ServerSessionId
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
 * Produces `docs/protocol/signing-v1-cases.json`: Kotlin-computed preimages, ktbuf
 * re-encodings, ktcrypto verification results and end-to-end LockVerifier /
 * SessionProofVerifier outcomes, consumed byte-for-byte by the Go port
 * (`go/internal/signing`). Signatures are deterministic (seeded nonce), so the file is
 * reproducible: the test fails when the committed fixture drifts from what Kotlin
 * produces. Regenerate with `LOCKERS_WRITE_GO_FIXTURES=1 ./gradlew :server:test
 * --tests com.latenighthack.lockers.server.GoSigningFixturesTest`.
 */
class GoSigningFixturesTest {
    @Test fun committedGoSigningFixturesMatchKotlin() = runBlocking {
        val produced = toJson(generate()) + "\n"
        val file = File(repoRoot(), "docs/protocol/signing-v1-cases.json")
        if (System.getenv("LOCKERS_WRITE_GO_FIXTURES") == "1" || !file.exists()) {
            file.writeText(produced)
        }
        assertEquals(file.readText(), produced, "signing-v1-cases.json drifted from Kotlin; regenerate with LOCKERS_WRITE_GO_FIXTURES=1")
    }

    // --- keys and deterministic signing -------------------------------------------------

    private class Key(val name: String, val private: ByteArray) {
        lateinit var public: ByteArray
    }

    private val keys = listOf("a" to 0x11, "b" to 0x22, "c" to 0x33, "d" to 0x44, "e" to 0x55)
        .associate { (name, fill) -> name to Key(name, ByteArray(32) { fill.toByte() }) }

    private suspend fun initKeys() {
        for (key in keys.values) key.public = Secp256r1KeyPair.fromPrivateKey(key.private)!!.publicKey.encode()
    }

    private val ecParams: ECParameterSpec = AlgorithmParameters.getInstance("EC")
        .apply { init(ECGenParameterSpec("secp256r1")) }.getParameterSpec(ECParameterSpec::class.java)
    private val curveOrder: BigInteger = ecParams.order

    /** ECDSA P-256/SHA-256 with a nonce seeded from (key, message): reproducible raw r‖s. */
    private fun sign(key: Key, message: ByteArray): ByteArray {
        val privateKey = KeyFactory.getInstance("EC").generatePrivate(ECPrivateKeySpec(BigInteger(1, key.private), ecParams))
        val seed = MessageDigest.getInstance("SHA-256").digest(key.private + message)
        val random = object : SecureRandom() {
            var counter = 0
            override fun nextBytes(bytes: ByteArray) {
                var offset = 0
                while (offset < bytes.size) {
                    val block = MessageDigest.getInstance("SHA-256").digest(seed + byteArrayOf((counter++).toByte()))
                    val n = minOf(block.size, bytes.size - offset)
                    block.copyInto(bytes, offset, 0, n)
                    offset += n
                }
            }
        }
        val signer = java.security.Signature.getInstance("SHA256withECDSA", "SunEC")
        signer.initSign(privateKey, random)
        signer.update(message)
        // The connector normalises every signature to low-S (P256Signatures); the Go server
        // rejects high-S. Fixture signatures follow the connector.
        return P256Signatures.lowS(derToRaw(signer.sign()))
    }

    /** The malleated high-S twin of a low-S raw signature. */
    private fun highS(raw: ByteArray): ByteArray =
        raw.copyOfRange(0, 32) + fixed(curveOrder - BigInteger(1, raw.copyOfRange(32, 64)))

    private fun derToRaw(der: ByteArray): ByteArray {
        var offset = 2
        require(der[0] == 0x30.toByte() && der[offset++] == 0x02.toByte())
        val rLen = der[offset++].toInt()
        val r = BigInteger(1, der.copyOfRange(offset, offset + rLen)); offset += rLen
        require(der[offset++] == 0x02.toByte())
        val sLen = der[offset++].toInt()
        val s = BigInteger(1, der.copyOfRange(offset, offset + sLen))
        return fixed(r) + fixed(s)
    }

    private fun fixed(value: BigInteger): ByteArray {
        val raw = value.toByteArray().dropWhile { it == 0.toByte() }.toByteArray()
        return ByteArray(32 - raw.size) + raw
    }

    private fun rawToDer(raw: ByteArray): ByteArray {
        val r = BigInteger(1, raw.copyOfRange(0, 32)).toByteArray()
        val s = BigInteger(1, raw.copyOfRange(32, 64)).toByteArray()
        return byteArrayOf(0x30, (4 + r.size + s.size).toByte(), 0x02, r.size.toByte()) + r +
            byteArrayOf(0x02, s.size.toByte()) + s
    }

    private suspend fun ktcryptoVerify(publicKey: ByteArray, message: ByteArray, signature: ByteArray): Boolean = try {
        Secp256r1PublicKey.decode(publicKey).verify(message, signature)
    } catch (_: Exception) { false }

    // --- generation ---------------------------------------------------------------------

    private suspend fun generate(): Map<String, Any?> {
        initKeys()
        return linkedMapOf(
            "comment" to "Generated by server/src/test/kotlin/com/latenighthack/lockers/server/GoSigningFixturesTest.kt; do not edit.",
            "keys" to keys.values.map { linkedMapOf("name" to it.name, "private" to hex(it.private), "public" to hex(it.public)) },
            "preimages" to preimages(),
            "canonical" to canonical(),
            "verify" to verifyCases(),
            "publicKeys" to publicKeyCases(),
            "rooms" to roomCases(),
            "signatureShapes" to signatureShapeCases(),
            "lockScenarios" to lockScenarios(),
            "sessionScenarios" to sessionScenarios(),
            "proofRequests" to proofRequests(),
            "watchChallenge" to watchChallenge(),
        )
    }

    private fun scopeJson(scope: LockScope) = linkedMapOf("kind" to scope.kind.value, "keyspace" to scope.keyspace?.value,
        "locker" to hex(scope.lockerRawValue))

    private fun lockerJson(id: LockerId) = linkedMapOf("raw" to hex(id.rawValue), "keyspace" to id.keyspace?.value)

    private fun preimages(): List<Map<String, Any?>> {
        val out = mutableListOf<Map<String, Any?>>()
        val big = ByteArray(300) { it.toByte() }
        val rooms = listOf(byteArrayOf(1), big)
        val lockers = listOf(LockerId(byteArrayOf(2, 3), LockerKeyspace(5)), LockerId(byteArrayOf(2, 3), null),
            LockerId(byteArrayOf(9), LockerKeyspace(-1)), LockerId(byteArrayOf(9), LockerKeyspace(Long.MIN_VALUE)))
        val versions = listOf(0L, 7L, -1L, Long.MAX_VALUE, Long.MIN_VALUE)
        val scopes = listOf(
            LockScope(kind = LockScopeKind.LOCK_SCOPE_ROOM),
            LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(5)),
            LockScope(kind = LockScopeKind.LOCK_SCOPE_LOCKER, keyspace = LockerKeyspace(5), lockerRawValue = byteArrayOf(9, 8)),
            LockScope(kind = LockScopeKind.LOCK_SCOPE_LOCKER, lockerRawValue = big),
        )
        val hashes = listOf(byteArrayOf(), byteArrayOf(4), sha256(byteArrayOf(7)))
        for (room in rooms) for (locker in lockers) for ((vi, version) in versions.withIndex()) {
            val hash = hashes[vi % hashes.size]
            out += linkedMapOf("fn" to "write1", "room" to hex(room), "locker" to lockerJson(locker), "version" to version,
                "contentHash" to hex(hash), "hex" to hex(LockerSigning.writeContext(RoomId(room), locker, version, hash)))
            out += linkedMapOf("fn" to "ratchet1", "room" to hex(room), "locker" to lockerJson(locker), "version" to version,
                "newPublicKey" to hex(keys["b"]!!.public), "hex" to hex(LockerSigning.ratchetContext(RoomId(room), locker, version, keys["b"]!!.public)))
        }
        for (room in rooms) for (scope in scopes) {
            out += linkedMapOf("fn" to "grant1", "room" to hex(room), "scope" to scopeJson(scope), "childPublicKey" to hex(keys["c"]!!.public),
                "hex" to hex(LockerSigning.grantContext(RoomId(room), scope, keys["c"]!!.public)))
            out += linkedMapOf("fn" to "unlock1", "room" to hex(room), "scope" to scopeJson(scope),
                "hex" to hex(LockerSigning.unlockContext(RoomId(room), scope)))
            for ((a, s) in listOf(0L to 0L, 1L to 2L, -1L to Long.MAX_VALUE)) {
                out += linkedMapOf("fn" to "grant2", "room" to hex(room), "scope" to scopeJson(scope), "childPublicKey" to hex(keys["c"]!!.public),
                    "authorityVersion" to a, "scopeVersion" to s,
                    "hex" to hex(LockerSigning.grantContextV2(RoomId(room), scope, keys["c"]!!.public, a, s)))
                out += linkedMapOf("fn" to "unlock2", "room" to hex(room), "scope" to scopeJson(scope), "lockVersion" to s,
                    "hex" to hex(LockerSigning.unlockContextV2(RoomId(room), scope, s)))
            }
        }
        // V2 write/ratchet: notification and shared keys are given as (possibly non-canonical) wire
        // bytes; Kotlin decodes them and signs their re-encoding.
        val notifications: List<String?> = listOf(null, "", "0a00", "0a0b0a09617574686e74696321120312010" + "4",
            "0a0a0a0568656c6c6f12016912020a00", "1a03616263", "0a80001283000a01ff", "0a020a000a03120161",
            "0a0d0a0bf09f9490e282ac68c3a96c")
        for (wire in notifications) for (locker in lockers.take(2)) for (v in listOf(0L to 1L, 5L to Long.MAX_VALUE)) {
            val notification = wire?.let { Notification.fromByteArray(unhex(it)) }
            out += linkedMapOf("fn" to "write2", "room" to hex(rooms[0]), "locker" to lockerJson(locker), "parentVersion" to v.first,
                "lockVersion" to v.second, "contentHash" to hex(hashes[2]), "notificationWire" to wire,
                "hex" to hex(LockerSigning.writeContextV2(RoomId(rooms[0]), locker, v.first, v.second, hashes[2], notification)))
        }
        val sharedKeySets: List<List<String>> = listOf(emptyList(), listOf("0a030a0102120103"), listOf("0a030a01021201ff", "1201aa", "0a00"),
            listOf("0a030a0102120103180a", "0a020a00"), listOf("12020102120103"))
        for (set in sharedKeySets) for (locker in lockers.take(2)) {
            val decoded = set.map { SharedKey.fromByteArray(unhex(it)) }
            out += linkedMapOf("fn" to "ratchet2", "room" to hex(rooms[0]), "locker" to lockerJson(locker), "parentVersion" to 3L,
                "lockVersion" to 4L, "newPublicKey" to hex(keys["d"]!!.public), "sharedKeysWire" to set,
                "hex" to hex(LockerSigning.ratchetContextV2(RoomId(rooms[0]), locker, 3, 4, keys["d"]!!.public, decoded)))
        }
        val nonce = ByteArray(32) { (it * 3).toByte() }
        for (op in listOf(SessionSigning.SUBSCRIPTION, SessionSigning.SNAPSHOT, SessionSigning.REGISTER_PUSH,
                SessionSigning.UNREGISTER_PUSH, SessionSigning.DESTROY)) for (sid in listOf(byteArrayOf(1), big.copyOf(128))) {
            val digest = sha256(byteArrayOf(4, 5))
            out += linkedMapOf("fn" to "session", "operation" to op, "sessionId" to hex(sid), "requestDigest" to hex(digest),
                "issuedAtMs" to 1_700_000_000_123L, "nonce" to hex(nonce),
                "hex" to hex(SessionSigning.context(op, SessionId(sid), digest, 1_700_000_000_123L, nonce)))
        }
        out += linkedMapOf("fn" to "session", "operation" to "", "sessionId" to "", "requestDigest" to "",
            "issuedAtMs" to -5L, "nonce" to "", "hex" to hex(SessionSigning.context("", SessionId(byteArrayOf()), byteArrayOf(), -5L, byteArrayOf())))
        return out
    }

    /** ktbuf decode → toByteArray for the messages whose encoding is signed or size-limited. */
    private fun canonical(): List<Map<String, Any?>> {
        val inputs = linkedMapOf(
            "Notification" to listOf("", "0a00", "1200", "0a00120a", "0a050a0368690a", "0a050a03686912020a01",
                "0a0412020a01" + "0a050a0368697a", "0a0b0a09617574686e74696321", "0a0b0a09617574686e74696321120312010" + "4",
                "12031201041203120105", "0a8100", "0a80001283000a01ff", "08011a0362617a", "0d01020304", "090102030405060708",
                "0b08010c", "0b0801100c", "0b1b08010c1c0c", "0b1b08011c0c", "0a03" + "0aff01", "0a020a8000" + "", "0a0412021201", "1a0362617a0a020a00",
                "80", "0a05", "0f", "0c", "00", "08ffffffffffffffffff01", "08ffffffffffffffffff02", "0a0d0a0bf09f9490e282ac68c3a96c",
                "0a040a02c328", "0a050a03eda080", "fa0f00", "8a8080800f00", "8a8080801000", "0a0612040a020a00", "0e"),
            "SharedKey" to listOf("", "0a00", "0a030a0102120103", "1201030a030a0102", "0a030a01020a030a0103", "0a030a0102120103180a",
                "0a0412020102", "0a030a01021a00", "120103120104", "0a83000a0102", "0a850a0102", "08"),
            "Signature" to listOf("", "1000", "1800", "1802", "18ffffffffffffffffff01", "188280808010", "18828080801018ff01",
                "0a00", "0a03" + "0a0102", "124000" + "00".repeat(63), "1002", "0a0012001800", "1803" + "2001", "1a00"),
            "SessionProof" to listOf("", "08d0ffffff0f", "08ffffffffffffffffff01", "1220" + "00".repeat(32), "1a00", "1a021802",
                "1a0218021a0212000800", "2001", "0a00"),
            "SessionId" to listOf("", "0a00", "0a0101", "0a01010a0102", "0a01011001", "1001", "0a8101" + "01"),
        )
        val out = mutableListOf<Map<String, Any?>>()
        for ((message, list) in inputs) for (input in list) {
            val bytes = unhex(input)
            val result = try {
                hex(when (message) {
                    "Notification" -> Notification.fromByteArray(bytes).toByteArray()
                    "SharedKey" -> SharedKey.fromByteArray(bytes).toByteArray()
                    "Signature" -> Signature.fromByteArray(bytes).toByteArray()
                    "SessionProof" -> SessionProof.fromByteArray(bytes).toByteArray()
                    "SessionId" -> SessionId.fromByteArray(bytes).toByteArray()
                    else -> error(message)
                })
            } catch (_: Exception) { null }
            out += linkedMapOf("message" to message, "input" to input, "output" to result)
        }
        return out
    }

    private suspend fun verifyCases(): List<Map<String, Any?>> {
        val a = keys["a"]!!; val b = keys["b"]!!
        val message = "lockers/go/verify".encodeToByteArray()
        val raw = sign(a, message)
        val r = BigInteger(1, raw.copyOfRange(0, 32)); val s = BigInteger(1, raw.copyOfRange(32, 64))
        val highS = fixed(r) + fixed(curveOrder - s)
        val uncompressed = run {
            val pub = Secp256r1KeyPair.fromPrivateKey(a.private)!!.publicKey.internalKey as java.security.interfaces.ECPublicKey
            byteArrayOf(4) + fixed(pub.w.affineX) + fixed(pub.w.affineY)
        }
        val yOdd = uncompressed[64].toInt() and 1 == 1
        val hybridGood = byteArrayOf(if (yOdd) 7 else 6) + uncompressed.copyOfRange(1, 65)
        val hybridBad = byteArrayOf(if (yOdd) 6 else 7) + uncompressed.copyOfRange(1, 65)
        val flippedParity = byteArrayOf(if (a.public[0] == 2.toByte()) 3 else 2) + a.public.copyOfRange(1, 33)
        val cases = linkedMapOf(
            "valid raw" to Triple(a.public, message, raw),
            "valid high-s" to Triple(a.public, message, highS),
            "DER encoding" to Triple(a.public, message, rawToDer(raw)),
            "wrong key" to Triple(b.public, message, raw),
            "tampered message" to Triple(a.public, message + 0, raw),
            "flipped bit" to Triple(a.public, message, raw.copyOf().also { it[10] = (it[10].toInt() xor 1).toByte() }),
            "empty signature" to Triple(a.public, message, byteArrayOf()),
            "63 bytes" to Triple(a.public, message, raw.copyOf(63)),
            "65 bytes trailing junk" to Triple(a.public, message, raw + 0x5a),
            "66 bytes zero-padded halves" to Triple(a.public, message, byteArrayOf(0) + raw.copyOfRange(0, 32) + 0 + raw.copyOfRange(32, 64)),
            "r zero" to Triple(a.public, message, ByteArray(32) + raw.copyOfRange(32, 64)),
            "s zero" to Triple(a.public, message, raw.copyOfRange(0, 32) + ByteArray(32)),
            "r equals n" to Triple(a.public, message, fixed(curveOrder) + raw.copyOfRange(32, 64)),
            "r plus n" to Triple(a.public, message, (ByteArray(64) + (r + curveOrder).toByteArray()).takeLast(32).toByteArray() + raw.copyOfRange(32, 64)),
            "all ff" to Triple(a.public, message, ByteArray(64) { -1 }),
            "uncompressed key" to Triple(uncompressed, message, raw),
            "hybrid key" to Triple(hybridGood, message, raw),
            "hybrid key wrong parity" to Triple(hybridBad, message, raw),
            "flipped parity key" to Triple(flippedParity, message, raw),
            "32-byte key" to Triple(a.public.copyOfRange(1, 33), message, raw),
            "infinity key" to Triple(byteArrayOf(0), message, raw),
            "x not on curve" to Triple(byteArrayOf(2) + ByteArray(31) + 5, message, raw),
            "x >= p" to Triple(byteArrayOf(2) + ByteArray(32) { -1 }, message, raw),
            "empty key" to Triple(byteArrayOf(), message, raw),
        )
        // The session Open challenge is signed raw, without any domain separation.
        val material = ByteArray(32) { (it + 1).toByte() }
        cases["sequence key material"] = Triple(a.public, material, sign(a, material))
        // "ok" is ktcrypto (the Kotlin server); "goOk" is the Go server, which also rejects high-S.
        return cases.map { (name, t) ->
            val ok = ktcryptoVerify(t.first, t.second, t.third)
            linkedMapOf("name" to name, "publicKey" to hex(t.first), "message" to hex(t.second), "signature" to hex(t.third),
                "ok" to ok, "goOk" to (ok && P256Signatures.isLowS(t.third)))
        }
    }

    private suspend fun publicKeyCases(): List<Map<String, Any?>> {
        val a = keys["a"]!!.public
        val list = listOf(a, keys["b"]!!.public, byteArrayOf(4) + a.copyOfRange(1, 33) + a.copyOfRange(1, 33), a.copyOf(32),
            byteArrayOf(5) + a.copyOfRange(1, 33), byteArrayOf(2) + ByteArray(31) + 5, byteArrayOf(2) + ByteArray(32) { -1 },
            byteArrayOf(3) + ByteArray(32), byteArrayOf(), a + 0)
        return list.map { linkedMapOf("hex" to hex(it), "valid" to ProtocolValidation.publicKey(it), "shape" to CpuAdmission.keyShape(it)) }
    }

    private suspend fun roomCases(): List<Map<String, Any?>> {
        val a = keys["a"]!!.public
        val list = listOf(byteArrayOf(), byteArrayOf(1), ByteArray(128), ByteArray(129), a + RoomKeying.PUBLIC_KEYED_MARKER,
            a + 0x6a, byteArrayOf(2) + ByteArray(32) { -1 } + RoomKeying.PUBLIC_KEYED_MARKER, ByteArray(34) { 0x6b })
        return list.map { linkedMapOf("hex" to hex(it), "valid" to ProtocolValidation.room(RoomId(it)),
            "authorityKey" to RoomKeying.authorityKey(RoomId(it))?.let(::hex)) }
    }

    private suspend fun signatureShapeCases(): List<Map<String, Any?>> {
        val raw = sign(keys["a"]!!, byteArrayOf(1))
        val pk = keys["a"]!!.public
        val sigs: List<Signature?> = listOf(null, Signature(), Signature(signature = raw), Signature(signature = raw, signingVersion = 2),
            Signature(signature = raw, signingVersion = 3), Signature(signature = raw, signingVersion = -1),
            Signature(signature = raw.copyOf(63)), Signature(signature = rawToDer(raw)), Signature(signingVersion = 2),
            Signature(publicKey = Secp256R1Key.PublicKey(pk), signature = raw),
            Signature(publicKey = Secp256R1Key.PublicKey(pk.copyOf(32)), signature = raw),
            Signature(publicKey = Secp256R1Key.PublicKey(byteArrayOf(2) + ByteArray(32) { -1 }), signature = raw),
            Signature(signature = raw, unknownFields = pad(187)),
            Signature(signature = raw, unknownFields = pad(188)),
            Signature(signature = raw, signingVersion = 2, unknownFields = pad(185)),
        )
        val out = mutableListOf<Map<String, Any?>>()
        for (sig in sigs) for (required in listOf(false, true)) {
            out += linkedMapOf("wire" to sig?.let { hex(it.toByteArray()) }, "required" to required,
                "shape" to CpuAdmission.signatureShape(sig, required), "valid" to ProtocolValidation.signature(sig, required))
        }
        return out
    }

    // --- LockVerifier scenarios ----------------------------------------------------------

    private class SigSpec(val version: Int, val bytes: ByteArray, val publicKey: ByteArray? = null)

    private inner class Scenario(val name: String, val room: RoomId, val verifier: LockVerifier, val store: LockStoreImpl) {
        val steps = mutableListOf<Map<String, Any?>>()

        fun sigJson(sig: SigSpec?) = sig?.let {
            linkedMapOf<String, Any?>("version" to it.version, "bytes" to hex(it.bytes))
                .apply { it.publicKey?.let { k -> put("publicKey", hex(k)) } }
        }
        fun signature(sig: SigSpec?) = sig?.let {
            Signature(publicKey = it.publicKey?.let(Secp256R1Key::PublicKey), signature = it.bytes,
                signingVersion = it.version)
        }

        suspend fun snapshot(): List<Map<String, Any?>> = store.getAllLocksInRoom(ServerRoomId(room.rawValue))
            .sortedWith(compareBy<ServerLock>({ it.scopeKind }, { it.keyspace }, { hex(it.lockerId!!.rawValue) }))
            .map { lock ->
                val state = LockState.fromByteArray(lock.lockState)
                linkedMapOf("kind" to lock.scopeKind, "keyspace" to lock.keyspace, "locker" to hex(lock.lockerId!!.rawValue),
                    "version" to lock.version, "locked" to state.locked, "scope" to state.scope?.let(::scopeJson),
                    "publicKey" to state.publicKey?.rawValue?.let(::hex), "lockVersion" to state.lockVersion,
                    "chain" to state.chain.map { hex(it.publicKey!!.rawValue) },
                    "ratchetKeys" to state.ratchetKeys.map { hex(it.toByteArray()) })
            }

        suspend fun record(step: MutableMap<String, Any?>) {
            step["locks"] = snapshot()
            steps += step
        }

        suspend fun seed(kind: Long, keyspace: Long, locker: ByteArray, version: Long, state: LockState) {
            store.saveLock(ServerLock(ServerRoomId(room.rawValue), kind, keyspace, ServerLockerId(locker), state.toByteArray(), version))
            record(linkedMapOf("op" to "seed", "kind" to kind, "keyspace" to keyspace, "locker" to hex(locker), "version" to version,
                "locked" to state.locked, "scope" to state.scope?.let(::scopeJson), "publicKey" to state.publicKey?.rawValue?.let(::hex),
                "lockVersion" to state.lockVersion))
        }

        suspend fun lock(note: String, scope: LockScope, publicKey: ByteArray, sig: SigSpec?, authorityVersion: Long, scopeVersion: Long,
            parentLockVersion: Long) {
            val grant = LockGrant(scope, Secp256R1Key.PublicKey(publicKey), signature(sig), authorityVersion, scopeVersion)
            val outcome = when (val o = verifier.applyLock(room, grant, parentLockVersion)) {
                is LockVerifier.LockOutcome.Ok -> "Ok"
                is LockVerifier.LockOutcome.Stale -> "Stale"
                LockVerifier.LockOutcome.NotAuthorized -> "NotAuthorized"
            }
            record(linkedMapOf("op" to "lock", "note" to note, "scope" to scopeJson(scope), "publicKey" to hex(publicKey),
                "signature" to sigJson(sig), "authorityVersion" to authorityVersion, "scopeVersion" to scopeVersion,
                "parentLockVersion" to parentLockVersion, "outcome" to outcome))
        }

        suspend fun unlock(note: String, scope: LockScope, sig: SigSpec?, parentLockVersion: Long) {
            val noop = isNoopUnlock(scope, parentLockVersion)
            val outcome = when (verifier.applyUnlock(room, scope, signature(sig), parentLockVersion)) {
                LockVerifier.UnlockOutcome.Ok -> "Ok"
                LockVerifier.UnlockOutcome.Stale -> "Stale"
                LockVerifier.UnlockOutcome.SignatureInvalid -> "SignatureInvalid"
            }
            val goOutcome = goUnlockOutcome(outcome, noop, scope, sig, parentLockVersion)
            record(linkedMapOf<String, Any?>("op" to "unlock", "note" to note, "scope" to scopeJson(scope),
                "signature" to sigJson(sig), "parentLockVersion" to parentLockVersion, "outcome" to outcome)
                .apply { if (goOutcome != outcome) put("goOutcome", goOutcome) })
        }

        /** Nothing to unlock: the scope has no row, or its row is already unlocked at the version. */
        private suspend fun isNoopUnlock(scope: LockScope, parentLockVersion: Long): Boolean {
            val kind = scope.kind.value.toLong()
            val keyspace = if (kind == 2L) 0L else (scope.keyspace?.value ?: 0L)
            val locker = ServerLockerId(if (kind == 0L) scope.lockerRawValue else byteArrayOf())
            val existing = store.getLock(ServerRoomId(room.rawValue), kind, keyspace, locker) ?: return true
            return existing.version == parentLockVersion && !LockState.fromByteArray(existing.lockState).locked
        }

        /**
         * The Go server's answer: it verifies a no-op unlock against the signature's embedded key over
         * the same preimage, and rejects high-S everywhere.
         */
        private suspend fun goUnlockOutcome(outcome: String, noop: Boolean, scope: LockScope, sig: SigSpec?,
                                            parentLockVersion: Long): String = when {
            outcome != "Ok" -> outcome
            noop -> if (verifiesUnderEmbeddedKey(scope, sig, parentLockVersion)) "Ok" else "SignatureInvalid"
            sig != null && !P256Signatures.isLowS(sig.bytes) -> "SignatureInvalid"
            else -> outcome
        }

        private suspend fun verifiesUnderEmbeddedKey(scope: LockScope, sig: SigSpec?, version: Long): Boolean {
            val key = sig?.publicKey
            val shaped = key != null && sig.bytes.isNotEmpty() && sig.version in 0..2 &&
                P256Signatures.isLowS(sig.bytes)
            val message = if (sig?.version == 2) LockerSigning.unlockContextV2(room, scope, version)
                else LockerSigning.unlockContext(room, scope)
            return shaped && ktcryptoVerify(requireNotNull(key), message, sig!!.bytes)
        }

        suspend fun write(note: String, locker: LockerId, parentVersion: Long, contentHash: ByteArray, sig: SigSpec?, notificationWire: String?) {
            val effective = verifier.resolveEffective(room, locker.keyspace?.value ?: 0L, locker.rawValue)
            val notification = notificationWire?.let { Notification.fromByteArray(unhex(it)) }
            val outcome = effective?.let { verifier.verifyWrite(it, room, locker, parentVersion, contentHash, signature(sig), notification).name } ?: "Open"
            val highS = sig != null && !P256Signatures.isLowS(sig.bytes)
            val goOutcome = if (outcome == "OK" && highS) "INVALID" else outcome
            record(linkedMapOf<String, Any?>("op" to "write", "note" to note, "locker" to lockerJson(locker),
                "parentVersion" to parentVersion, "contentHash" to hex(contentHash), "signature" to sigJson(sig),
                "notificationWire" to notificationWire, "outcome" to outcome)
                .apply { if (goOutcome != outcome) put("goOutcome", goOutcome) })
        }

        suspend fun ratchet(note: String, locker: LockerId, parentVersion: Long, newPublicKey: ByteArray?, sharedKeysWire: List<String>, sig: SigSpec?) {
            val effective = verifier.resolveEffective(room, locker.keyspace?.value ?: 0L, locker.rawValue)
            val ratchet = PostLockerChangeRequest.Ratchet(newPublicKey = newPublicKey?.let { Secp256R1Key.PublicKey(it) },
                newSharedKeys = sharedKeysWire.map { SharedKey.fromByteArray(unhex(it)) }, signature = signature(sig))
            val outcome = if (effective == null) "Open" else when (verifier.applyRatchet(effective, room, locker, parentVersion, ratchet)) {
                is LockVerifier.RatchetOutcome.Ok -> "Ok"
                LockVerifier.RatchetOutcome.Invalid -> "Invalid"
            }
            record(linkedMapOf("op" to "ratchet", "note" to note, "locker" to lockerJson(locker), "parentVersion" to parentVersion,
                "newPublicKey" to newPublicKey?.let(::hex), "sharedKeysWire" to sharedKeysWire, "signature" to sigJson(sig), "outcome" to outcome))
        }

        fun json() = linkedMapOf("name" to name, "room" to hex(room.rawValue), "steps" to steps)
    }

    private suspend fun scenario(name: String, room: ByteArray, body: suspend Scenario.() -> Unit): Map<String, Any?> {
        val db = ServerStorage.inMemory()
        val store = LockStoreImpl(db)
        store.prepare()
        db.open()
        try {
            return Scenario(name, RoomId(room), LockVerifier(store), store).apply { body() }.json()
        } finally { db.close() }
    }

    private fun v1(key: String, message: ByteArray) = SigSpec(1, sign(keys[key]!!, message))
    private fun v0(key: String, message: ByteArray) = SigSpec(0, sign(keys[key]!!, message))
    private fun v2(key: String, message: ByteArray) = SigSpec(2, sign(keys[key]!!, message))
    /** A V2 signature carrying [embedded] (default: the signer's own key) as its public key. */
    private fun v2k(key: String, message: ByteArray, embedded: String = key) = SigSpec(2, sign(keys[key]!!, message), keys[embedded]!!.public)
    private fun v2High(key: String, message: ByteArray, embedded: String? = null) =
        SigSpec(2, highS(sign(keys[key]!!, message)), embedded?.let { keys[it]!!.public })

    private suspend fun lockScenarios(): List<Map<String, Any?>> {
        val a = keys["a"]!!.public; val b = keys["b"]!!.public; val c = keys["c"]!!.public; val d = keys["d"]!!.public
        val e = keys["e"]!!.public
        val roomScope = LockScope(kind = LockScopeKind.LOCK_SCOPE_ROOM)
        val ksScope = LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(5))
        val lockerScope = LockScope(kind = LockScopeKind.LOCK_SCOPE_LOCKER, keyspace = LockerKeyspace(5), lockerRawValue = byteArrayOf(9))
        val hash = sha256(byteArrayOf(7))
        val notif = "0a0b0a09617574686e74696321120312010" + "4"
        val out = mutableListOf<Map<String, Any?>>()

        out += scenario("tofu room lock, writes, rotation and unlock", byteArrayOf(1, 2, 3)) {
            val r = room; val id = LockerId(byteArrayOf(1)); val idKs = LockerId(byteArrayOf(1), LockerKeyspace(0))
            write("open room has no effective lock", id, 0, hash, null, null)
            lock("unsigned TOFU root", roomScope, a, null, 0, 0, 0)
            lock("re-establishing a locked scope is stale", roomScope, b, null, 0, 0, 1)
            lock("stale parent lock version", roomScope, b, null, 0, 0, 0)
            write("missing signature", id, 0, hash, null, null)
            write("empty signature bytes", id, 0, hash, SigSpec(1, byteArrayOf()), null)
            write("v1 write", id, 0, hash, v1("a", LockerSigning.writeContext(r, id, 0, hash)), null)
            write("v0 write", id, 0, hash, v0("a", LockerSigning.writeContext(r, id, 0, hash)), null)
            write("absent keyspace equals zero", idKs, 0, hash, v1("a", LockerSigning.writeContext(r, id, 0, hash)), null)
            write("v1 cannot carry a notification", id, 0, hash, v1("a", LockerSigning.writeContext(r, id, 0, hash)), notif)
            write("v1 cannot carry an empty notification", id, 0, hash, v1("a", LockerSigning.writeContext(r, id, 0, hash)), "")
            write("v2 write with notification", id, 0, hash, v2("a", LockerSigning.writeContextV2(r, id, 0, 1, hash,
                Notification.fromByteArray(unhex(notif)))), notif)
            write("v2 notification swapped", id, 0, hash, v2("a", LockerSigning.writeContextV2(r, id, 0, 1, hash,
                Notification.fromByteArray(unhex(notif)))), "0a050a03626164")
            write("v2 non-canonical notification re-encodes", id, 0, hash, v2("a", LockerSigning.writeContextV2(r, id, 0, 1, hash,
                Notification.fromByteArray(unhex("0a80001283000a01ff")))), "0a80001283000a01ff")
            write("v2 empty notification signs like none", id, 0, hash, v2("a", LockerSigning.writeContextV2(r, id, 0, 1, hash, null)), "")
            write("v2 write wrong parent version", id, 1, hash, v2("a", LockerSigning.writeContextV2(r, id, 0, 1, hash, null)), null)
            write("v2 write high-S", id, 0, hash,
                v2High("a", LockerSigning.writeContextV2(r, id, 0, 1, hash, null)), null)
            write("wrong key", id, 0, hash, v1("b", LockerSigning.writeContext(r, id, 0, hash)), null)
            write("signing version 3", id, 0, hash, SigSpec(3, sign(keys["a"]!!, LockerSigning.writeContextV2(r, id, 0, 1, hash, null))), null)
            write("signing version -1", id, 0, hash, SigSpec(-1, sign(keys["a"]!!, LockerSigning.writeContext(r, id, 0, hash))), null)
            write("DER signature", id, 0, hash, SigSpec(1, rawToDer(sign(keys["a"]!!, LockerSigning.writeContext(r, id, 0, hash)))), null)
            write("delete (empty hash)", id, 3, byteArrayOf(), v1("a", LockerSigning.writeContext(r, id, 3, byteArrayOf())), null)
            ratchet("ratchet without signature", id, 0, b, emptyList(), null)
            ratchet("ratchet signed by new key", id, 0, b, emptyList(), v1("b", LockerSigning.ratchetContext(r, id, 0, b)))
            ratchet("v1 ratchet cannot carry shared keys", id, 0, b, listOf("0a030a0102120103"), v1("a", LockerSigning.ratchetContext(r, id, 0, b)))
            ratchet("ratchet to invalid key", id, 0, byteArrayOf(2) + ByteArray(32) { -1 }, emptyList(), v1("a", LockerSigning.ratchetContext(r, id, 0, byteArrayOf(2) + ByteArray(32) { -1 })))
            ratchet("ratchet negative parent", id, -1, b, emptyList(), v1("a", LockerSigning.ratchetContext(r, id, -1, b)))
            ratchet("v1 ratchet to b", id, 0, b, emptyList(), v1("a", LockerSigning.ratchetContext(r, id, 0, b)))
            write("old key after rotation", id, 1, hash, v2("a", LockerSigning.writeContextV2(r, id, 1, 2, hash, null)), null)
            write("v1 after rotation is refused", id, 1, hash, v1("b", LockerSigning.writeContext(r, id, 1, hash)), null)
            write("v2 with rotated key", id, 1, hash, v2("b", LockerSigning.writeContextV2(r, id, 1, 2, hash, null)), null)
            write("v2 with stale lock version", id, 1, hash, v2("b", LockerSigning.writeContextV2(r, id, 1, 1, hash, null)), null)
            lock("v1 grant under a rotated parent", ksScope, d, v1("b", LockerSigning.grantContext(r, ksScope, d)), 0, 0, 0)
            lock("v2 grant under a rotated parent", ksScope, d, v2("b", LockerSigning.grantContextV2(r, ksScope, d, 2, 0)), 2, 0, 0)
            val keysWire = listOf("0a030a01021201ff", "0a030a0102120103180a")
            ratchet("v2 ratchet with shared keys", id, 1, c, keysWire, v2("b", LockerSigning.ratchetContextV2(r, id, 1, 2, c,
                keysWire.map { SharedKey.fromByteArray(unhex(it)) })))
            ratchet("v2 ratchet replay", id, 1, c, keysWire, v2("b", LockerSigning.ratchetContextV2(r, id, 1, 2, c,
                keysWire.map { SharedKey.fromByteArray(unhex(it)) })))
            ratchet("v2 ratchet invalid shared key", id, 2, d, listOf("1201aa"), v2("c", LockerSigning.ratchetContextV2(r, id, 2, 3, d,
                listOf(SharedKey.fromByteArray(unhex("1201aa"))))))
            unlock("unlock without signature", roomScope, null, 3)
            unlock("v1 unlock after rotation", roomScope, v1("c", LockerSigning.unlockContext(r, roomScope)), 3)
            unlock("v2 unlock stale version", roomScope, v2("c", LockerSigning.unlockContextV2(r, roomScope, 2)), 2)
            unlock("v2 unlock wrong key", roomScope, v2("a", LockerSigning.unlockContextV2(r, roomScope, 3)), 3)
            unlock("v2 unlock signed for other version", roomScope, v2("c", LockerSigning.unlockContextV2(r, roomScope, 2)), 3)
            unlock("v2 unlock", roomScope, v2("c", LockerSigning.unlockContextV2(r, roomScope, 3)), 3)
            write("unlocked room is open", id, 0, hash, null, null)
            unlock("unlock already unlocked with matching version", roomScope, null, 4)
            unlock("unlock already unlocked stale", roomScope, null, 3)
            unlock("unlock unknown scope", ksScope, null, 0)
            val unlockedRoom = LockerSigning.unlockContextV2(r, roomScope, 4)
            unlock("unlock already unlocked, signed by any embedded key", roomScope, v2k("b", unlockedRoom), 4)
            unlock("unlock already unlocked, embedded key did not sign", roomScope, v2k("b", unlockedRoom, "a"), 4)
            // ("unlock unknown scope" above hits keyspace 5's existing row; keyspace 77 has none.)
            val unknownScope = LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(77))
            unlock("unlock missing scope, unsigned", unknownScope, null, 0)
            val missing0 = LockerSigning.unlockContextV2(r, unknownScope, 0)
            val missingV1 = SigSpec(1, sign(keys["a"]!!, LockerSigning.unlockContext(r, unknownScope)), a)
            unlock("unlock missing scope, signed", unknownScope, v2k("a", missing0), 0)
            unlock("unlock missing scope, v1 signed", unknownScope, missingV1, 0)
            unlock("unlock missing scope, signed for another version", unknownScope,
                v2k("a", LockerSigning.unlockContextV2(r, unknownScope, 1)), 0)
            unlock("unlock missing scope, signed without embedded key", unknownScope, v2("a", missing0), 0)
            unlock("unlock missing scope, high-S", unknownScope, v2High("a", missing0, "a"), 0)
            lock("relock with stale version", roomScope, a, null, 0, 0, 0)
            lock("relock unsigned at incarnation 4", roomScope, a, null, 0, 0, 4)
            write("v1 refused on later incarnation", id, 0, hash, v1("a", LockerSigning.writeContext(r, id, 0, hash)), null)
            write("v2 on later incarnation", id, 0, hash, v2("a", LockerSigning.writeContextV2(r, id, 0, 5, hash, null)), null)
        }

        out += scenario("delegation chain, revocation and incarnations", ByteArray(16) { 7 }) {
            val r = room
            lock("room root", roomScope, a, null, 0, 0, 0)
            lock("unsigned keyspace under locked room", ksScope, b, null, 0, 0, 0)
            lock("keyspace signed by wrong key", ksScope, b, v1("b", LockerSigning.grantContext(r, ksScope, b)), 0, 0, 0)
            lock("v1 grant with nonzero grant versions", ksScope, b, v1("a", LockerSigning.grantContext(r, ksScope, b)), 1, 0, 0)
            lock("v1 grant with signing version 3", ksScope, b, SigSpec(3, sign(keys["a"]!!, LockerSigning.grantContext(r, ksScope, b))), 0, 0, 0)
            lock("v1 keyspace grant", ksScope, b, v1("a", LockerSigning.grantContext(r, ksScope, b)), 0, 0, 0)
            lock("v2 grant authority mismatch", lockerScope, c, v2("b", LockerSigning.grantContextV2(r, lockerScope, c, 2, 0)), 2, 0, 0)
            lock("v2 grant signed by room key, parent is keyspace", lockerScope, c, v2("a", LockerSigning.grantContextV2(r, lockerScope, c, 1, 0)), 1, 0, 0)
            lock("v2 locker grant", lockerScope, c, v2("b", LockerSigning.grantContextV2(r, lockerScope, c, 1, 0)), 1, 0, 0)
            write("locker lock wins", LockerId(byteArrayOf(9), LockerKeyspace(5)), 0, hash,
                v1("c", LockerSigning.writeContext(r, LockerId(byteArrayOf(9), LockerKeyspace(5)), 0, hash)), null)
            write("keyspace lock covers sibling", LockerId(byteArrayOf(8), LockerKeyspace(5)), 0, hash,
                v1("b", LockerSigning.writeContext(r, LockerId(byteArrayOf(8), LockerKeyspace(5)), 0, hash)), null)
            write("room lock covers other keyspace", LockerId(byteArrayOf(9), LockerKeyspace(6)), 0, hash,
                v1("a", LockerSigning.writeContext(r, LockerId(byteArrayOf(9), LockerKeyspace(6)), 0, hash)), null)
            unlock("v2 keyspace unlock revokes descendants", ksScope, v2("b", LockerSigning.unlockContextV2(r, ksScope, 1)), 1)
            write("after revocation room lock governs", LockerId(byteArrayOf(9), LockerKeyspace(5)), 0, hash,
                v1("a", LockerSigning.writeContext(r, LockerId(byteArrayOf(9), LockerKeyspace(5)), 0, hash)), null)
            lock("replayed v2 grant on retired incarnation", lockerScope, c, v2("b", LockerSigning.grantContextV2(r, lockerScope, c, 1, 0)), 1, 0, 2)
            lock("v1 grant on later incarnation", lockerScope, c, v1("a", LockerSigning.grantContext(r, lockerScope, c)), 0, 0, 2)
            lock("v2 grant from room at incarnation 2", lockerScope, c, v2("a", LockerSigning.grantContextV2(r, lockerScope, c, 1, 2)), 1, 2, 2)
            lock("invalid scope", LockScope(kind = LockScopeKind.LOCK_SCOPE_LOCKER, keyspace = LockerKeyspace(5)), c, null, 0, 0, 0)
            lock("invalid room scope keyspace", LockScope(kind = LockScopeKind.LOCK_SCOPE_ROOM, keyspace = LockerKeyspace(1)), c, null, 0, 0, 0)
            lock("invalid grant key", LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(9)), a.copyOf(32), null, 0, 0, 0)
            lock("negative parent version", LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(9)), b, null, 0, 0, -1)
            lock("negative authority version", LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(9)), b, null, -1, 0, 0)
            unlock("room unlock revokes everything", roomScope, v1("a", LockerSigning.unlockContext(r, roomScope)), 1)
            lock("unsigned keyspace in unclaimed hierarchy", ksScope, d, null, 0, 0, 2)
            lock("v2 unsigned with mismatched versions", LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(9)), d,
                SigSpec(2, byteArrayOf()), 0, 1, 0)
            lock("v2 unsigned with matching versions", LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(9)), d,
                SigSpec(2, byteArrayOf()), 0, 0, 0)
        }

        val roomKey = keys["d"]!!
        out += scenario("public-keyed room", RoomKeying.publicKeyed(roomKey.public).rawValue) {
            val r = room
            lock("unsigned root refused", roomScope, a, null, 0, 0, 0)
            lock("root signed by other key", roomScope, a, v1("a", LockerSigning.grantContext(r, roomScope, a)), 0, 0, 0)
            lock("keyspace signed by room key", ksScope, b, v1("d", LockerSigning.grantContext(r, ksScope, b)), 0, 0, 0)
            lock("root signed by room key", roomScope, a, v2("d", LockerSigning.grantContextV2(r, roomScope, a, 0, 0)), 0, 0, 0)
            lock("room key no longer authorizes under a parent", LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(6)), c,
                v2("d", LockerSigning.grantContextV2(r, LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(6)), c, 1, 0)), 1, 0, 0)
            lock("parent signs under room", LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(6)), c,
                v2("a", LockerSigning.grantContextV2(r, LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(6)), c, 1, 0)), 1, 0, 0)
        }

        out += scenario("sibling scopes survive revocation", byteArrayOf(4, 4)) {
            val r = room
            val l59 = LockScope(kind = LockScopeKind.LOCK_SCOPE_LOCKER, keyspace = LockerKeyspace(5), lockerRawValue = byteArrayOf(9))
            val l58 = LockScope(kind = LockScopeKind.LOCK_SCOPE_LOCKER, keyspace = LockerKeyspace(5), lockerRawValue = byteArrayOf(8))
            val ks6 = LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(6))
            val l61 = LockScope(kind = LockScopeKind.LOCK_SCOPE_LOCKER, keyspace = LockerKeyspace(6), lockerRawValue = byteArrayOf(1))
            val ks7 = LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(7))
            lock("tofu locker 5/09", l59, a, null, 0, 0, 0)
            lock("tofu locker 5/08", l58, b, null, 0, 0, 0)
            lock("tofu keyspace 6", ks6, c, null, 0, 0, 0)
            lock("tofu keyspace 7", ks7, a, null, 0, 0, 0)
            lock("locker 6/01 under keyspace 6", l61, d, v2("c", LockerSigning.grantContextV2(r, l61, d, 1, 0)), 1, 0, 0)
            unlock("unlock one locker leaves its sibling", l59, v2("a", LockerSigning.unlockContextV2(r, l59, 1)), 1)
            unlock("unlock keyspace 6 leaves keyspaces 5 and 7", ks6, v2("c", LockerSigning.unlockContextV2(r, ks6, 1)), 1)
            lock("tofu room lock over locked descendants", roomScope, e, null, 0, 0, 0)
            unlock("room unlock retires every keyspace and locker", roomScope, v2("e", LockerSigning.unlockContextV2(r, roomScope, 1)), 1)
        }

        out += scenario("invalid public-keyed room id",byteArrayOf(2) + ByteArray(32) { -1 } + RoomKeying.PUBLIC_KEYED_MARKER) {
            lock("invalid authority key room", roomScope, a, null, 0, 0, 0)
        }

        out += scenario("seeded edge incarnations", byteArrayOf(9, 9)) {
            val r = room; val id = LockerId(byteArrayOf(1))
            seed(2, 0, byteArrayOf(), Long.MAX_VALUE, LockState(locked = true, scope = roomScope, publicKey = Secp256R1Key.PublicKey(a), lockVersion = Long.MAX_VALUE))
            write("v2 at max incarnation", id, 0, hash, v2("a", LockerSigning.writeContextV2(r, id, 0, Long.MAX_VALUE, hash, null)), null)
            ratchet("ratchet at max incarnation", id, 0, b, emptyList(), v2("a", LockerSigning.ratchetContextV2(r, id, 0, Long.MAX_VALUE, b, emptyList())))
            unlock("unlock at max incarnation", roomScope, v2("a", LockerSigning.unlockContextV2(r, roomScope, Long.MAX_VALUE)), Long.MAX_VALUE)
            seed(1, 3, byteArrayOf(), 4, LockState(locked = true, scope = LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(3)), lockVersion = 4))
            write("lock without public key", LockerId(byteArrayOf(1), LockerKeyspace(3)), 0, hash, null, null)
            ratchet("ratchet lock without public key", LockerId(byteArrayOf(1), LockerKeyspace(3)), 0, b, emptyList(),
                v2("a", LockerSigning.ratchetContextV2(r, LockerId(byteArrayOf(1), LockerKeyspace(3)), 0, 4, b, emptyList())))
            unlock("unlock lock without public key", LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(3)),
                v2("a", byteArrayOf(1)), 4)
            seed(1, 4, byteArrayOf(), 1, LockState(locked = false, scope = LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(4)), lockVersion = 1))
            lock("v1 grant at existing unlocked incarnation", LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(4)), c,
                v1("a", LockerSigning.grantContext(r, LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(4)), c)), 0, 0, 1)
            lock("v2 grant under max-incarnation room", LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(4)), c,
                v2("a", LockerSigning.grantContextV2(r, LockScope(kind = LockScopeKind.LOCK_SCOPE_KEYSPACE, keyspace = LockerKeyspace(4)), c, Long.MAX_VALUE, 1)), Long.MAX_VALUE, 1, 1)
        }
        return out
    }

    private suspend fun watchChallenge() = watchChallengeFixture(keys["a"]!!.public,
        { message -> sign(keys["a"]!!, message) },
        { message -> sign(keys["b"]!!, message) },
        ::highS,
        ::ktcryptoVerify,
        ::hex,
    )

    // --- SessionProofVerifier scenarios -------------------------------------------------

    private suspend fun sessionScenarios(): List<Map<String, Any?>> {
        val out = mutableListOf<Map<String, Any?>>()
        out += sessionScenario("proof window, replay and binding", ServerResourceLimits()) {
            val sid = byteArrayOf(1, 2, 3)
            register(sid, "a")
            val request = byteArrayOf(0x0a, 0x01, 0x05)
            val start = 1_800_000_000_000L
            setNow(start)
            step("valid subscription", SessionSigning.SUBSCRIPTION, sid, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start, 1), request)
            step("replayed nonce", SessionSigning.SUBSCRIPTION, sid, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start, 1), request)
            step("same nonce other operation is still a replay", SessionSigning.SNAPSHOT, sid, proof("a", SessionSigning.SNAPSHOT, sid, request, start, 1), request)
            step("operation mismatch", SessionSigning.SNAPSHOT, sid, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start, 2), request)
            step("request digest mismatch", SessionSigning.SUBSCRIPTION, sid, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start, 3), byteArrayOf(1))
            step("wrong key", SessionSigning.SUBSCRIPTION, sid, proof("b", SessionSigning.SUBSCRIPTION, sid, request, start, 4), request)
            step("oldest accepted issue time", SessionSigning.SUBSCRIPTION, sid, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start - 60_000, 5), request)
            step("expired by one millisecond", SessionSigning.SUBSCRIPTION, sid, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start - 60_001, 6), request)
            step("max future skew", SessionSigning.SUBSCRIPTION, sid, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start + 5_000, 7), request)
            step("future skew exceeded", SessionSigning.SUBSCRIPTION, sid, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start + 5_001, 8), request)
            step("signing version 1", SessionSigning.SUBSCRIPTION, sid, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start, 9, version = 1), request)
            step("nonce 31 bytes", SessionSigning.SUBSCRIPTION, sid, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start, 10, nonceSize = 31), request)
            step("nonce 33 bytes", SessionSigning.SUBSCRIPTION, sid, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start, 10, nonceSize = 33), request)
            step("DER signature", SessionSigning.SUBSCRIPTION, sid, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start, 11, der = true), request)
            step("63-byte signature", SessionSigning.SUBSCRIPTION, sid, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start, 12, truncate = true), request)
            step("signature carries a public key", SessionSigning.SUBSCRIPTION, sid, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start, 13, withKey = true), request)
            step("signature carries an invalid key shape", SessionSigning.SUBSCRIPTION, sid, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start, 14, withBadKey = true), request)
            step("proof larger than 512 bytes", SessionSigning.SUBSCRIPTION, sid, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start, 15, padding = 420), request)
            step("proof just under 512 bytes", SessionSigning.SUBSCRIPTION, sid, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start, 16, padding = 300), request)
            step("missing proof", SessionSigning.SUBSCRIPTION, sid, null, request)
            step("missing session id", SessionSigning.SUBSCRIPTION, null, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start, 17), request)
            step("empty session id", SessionSigning.SUBSCRIPTION, byteArrayOf(), proof("a", SessionSigning.SUBSCRIPTION, byteArrayOf(), request, start, 18), request)
            step("unknown session", SessionSigning.SUBSCRIPTION, byteArrayOf(9), proof("a", SessionSigning.SUBSCRIPTION, byteArrayOf(9), request, start, 19), request)
            step("register push", SessionSigning.REGISTER_PUSH, sid, proof("a", SessionSigning.REGISTER_PUSH, sid, request, start, 20), request)
            step("empty request", SessionSigning.UNREGISTER_PUSH, sid, proof("a", SessionSigning.UNREGISTER_PUSH, sid, byteArrayOf(), start, 21), byteArrayOf())
            val sidWithUnknown = byteArrayOf(0x0a, 0x03, 1, 2, 3, 0x10, 0x01)
            stepWire("session id with unknown fields binds its encoding", SessionSigning.SUBSCRIPTION, sidWithUnknown,
                proof("a", SessionSigning.SUBSCRIPTION, sid, request, start, 22), request)
            stepWire("same nonce under the canonical id is a different identity", SessionSigning.SUBSCRIPTION, byteArrayOf(0x0a, 0x03, 1, 2, 3),
                proof("a", SessionSigning.SUBSCRIPTION, sid, request, start, 22), request)
            register(byteArrayOf(5), null, badKey = true)
            step("stored key invalid", SessionSigning.SUBSCRIPTION, byteArrayOf(5), proof("a", SessionSigning.SUBSCRIPTION, byteArrayOf(5), request, start, 23), request)
            register(byteArrayOf(6), "c")
            destroy(byteArrayOf(6))
            step("revoked session cannot subscribe", SessionSigning.SUBSCRIPTION, byteArrayOf(6), proof("c", SessionSigning.SUBSCRIPTION, byteArrayOf(6), request, start, 24), request)
            step("revoked session may still prove destroy", SessionSigning.DESTROY, byteArrayOf(6), proof("c", SessionSigning.DESTROY, byteArrayOf(6), request, start, 25), request)
            setNow(start + 65_001)
            step("after window prune the original proof is expired", SessionSigning.SUBSCRIPTION, sid, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start, 1), request)
            step("fresh proof after prune", SessionSigning.SUBSCRIPTION, sid, proof("a", SessionSigning.SUBSCRIPTION, sid, request, start + 65_001, 1), request)
        }
        out += sessionScenario("outstanding proof capacity", ServerResourceLimits(maxOutstandingProofs = 3, maxOutstandingProofsPerSession = 2)) {
            val s1 = byteArrayOf(1); val s2 = byteArrayOf(2); val s3 = byteArrayOf(3)
            register(s1, "a"); register(s2, "b"); register(s3, "c")
            val request = byteArrayOf(4)
            val t = 2_000_000_000_000L
            setNow(t)
            step("s1 first", SessionSigning.SUBSCRIPTION, s1, proof("a", SessionSigning.SUBSCRIPTION, s1, request, t, 1), request)
            step("s1 second", SessionSigning.SUBSCRIPTION, s1, proof("a", SessionSigning.SUBSCRIPTION, s1, request, t, 2), request)
            step("s1 third exhausts the session", SessionSigning.SUBSCRIPTION, s1, proof("a", SessionSigning.SUBSCRIPTION, s1, request, t, 3), request)
            step("s1 invalid signature is rejected before capacity", SessionSigning.SUBSCRIPTION, s1, proof("b", SessionSigning.SUBSCRIPTION, s1, request, t, 3), request)
            step("s2 first", SessionSigning.SUBSCRIPTION, s2, proof("b", SessionSigning.SUBSCRIPTION, s2, request, t, 4), request)
            step("s3 exhausts global", SessionSigning.SUBSCRIPTION, s3, proof("c", SessionSigning.SUBSCRIPTION, s3, request, t, 5), request)
            setNow(t + 30_000)
            step("still exhausted before expiry", SessionSigning.SUBSCRIPTION, s3, proof("c", SessionSigning.SUBSCRIPTION, s3, request, t + 30_000, 6), request)
            setNow(t + 65_000)
            step("rows expiring exactly now are not yet pruned", SessionSigning.SUBSCRIPTION, s3, proof("c", SessionSigning.SUBSCRIPTION, s3, request, t + 65_000, 7), request)
            setNow(t + 65_001)
            step("expired rows are pruned", SessionSigning.SUBSCRIPTION, s3, proof("c", SessionSigning.SUBSCRIPTION, s3, request, t + 65_001, 8), request)
        }
        return out
    }

    private inner class SessionScenario(val sessions: SessionStoreImpl, val verifier: SessionProofVerifier, val clock: () -> Long, val setClock: (Long) -> Unit) {
        val steps = mutableListOf<Map<String, Any?>>()
        val setup = mutableListOf<Map<String, Any?>>()

        suspend fun register(sid: ByteArray, key: String?, badKey: Boolean = false) {
            val pub = if (badKey) byteArrayOf(2) + ByteArray(32) { -1 } else keys[key!!]!!.public
            sessions.updateSession(ServerSession(ServerSessionId(sid), ByteArray(32), pub))
            steps += linkedMapOf("op" to "register", "sessionId" to hex(sid), "publicKey" to hex(pub))
        }

        suspend fun destroy(sid: ByteArray) {
            sessions.destroySession(ServerSessionId(sid))
            steps += linkedMapOf("op" to "destroy", "sessionId" to hex(sid))
        }

        fun setNow(value: Long) { setClock(value) }

        fun proof(key: String, operation: String, sid: ByteArray, request: ByteArray, issuedAt: Long, nonceByte: Int, version: Int = 2,
            nonceSize: Int = 32, der: Boolean = false, truncate: Boolean = false, withKey: Boolean = false, withBadKey: Boolean = false,
            padding: Int = 0): SessionProof {
            val nonce = ByteArray(nonceSize) { nonceByte.toByte() }
            val context = SessionSigning.context(operation, SessionId(sid), sha256(request), issuedAt, nonce)
            var sig = sign(keys[key]!!, context)
            if (der) sig = rawToDer(sig)
            if (truncate) sig = sig.copyOf(63)
            val pk = when {
                withKey -> Secp256R1Key.PublicKey(keys[key]!!.public)
                withBadKey -> Secp256R1Key.PublicKey(keys[key]!!.public.copyOf(32))
                else -> null
            }
            val unknown = if (padding > 0) pad(padding) else null
            return SessionProof(issuedAtMs = issuedAt, nonce = nonce, signature = Signature(publicKey = pk, signature = sig, signingVersion = version),
                unknownFields = unknown)
        }

        suspend fun step(note: String, operation: String, sid: ByteArray?, proof: SessionProof?, request: ByteArray) =
            stepWire(note, operation, sid?.let { SessionId(it).toByteArray() }, proof, request)

        suspend fun stepWire(note: String, operation: String, sidWire: ByteArray?, proof: SessionProof?, request: ByteArray) {
            val sessionId = sidWire?.let { SessionId.fromByteArray(it) }
            val outcome = try {
                if (verifier.authorize(operation, sessionId, proof, request, { false }) { true }) "accepted" else "rejected"
            } catch (e: RpcResponseException) { e.code.toString() }
            steps += linkedMapOf("op" to "authorize", "note" to note, "now" to clock(), "operation" to operation,
                "sessionIdWire" to sidWire?.let(::hex), "proofWire" to proof?.let { hex(it.toByteArray()) }, "request" to hex(request),
                "outcome" to outcome)
        }
    }

    private suspend fun sessionScenario(name: String, limits: ServerResourceLimits,
        body: suspend SessionScenario.() -> Unit): Map<String, Any?> {
        val db = ServerStorage.inMemory(); db.open()
        try {
            var now = 0L
            val sessions = SessionStoreImpl(db)
            val verifier = SessionProofVerifier(db, sessions, { now }, limits)
            val scenario = SessionScenario(sessions, verifier, { now }, { now = it })
            scenario.body()
            return linkedMapOf("name" to name, "maxOutstandingProofs" to limits.maxOutstandingProofs,
                "maxOutstandingProofsPerSession" to limits.maxOutstandingProofsPerSession, "steps" to scenario.steps)
        } finally { db.close() }
    }

    // --- proof-guarded request encodings ------------------------------------------------

    private class Decoded(val sessionId: SessionId?, val proof: SessionProof?, val withoutProof: ByteArray)

    private val requestDecoders: Map<String, (ByteArray) -> Decoded> = mapOf(
        SessionSigning.SUBSCRIPTION to { b -> com.latenighthack.lockers.room.v1.SubscriptionRequest.fromByteArray(b).let { Decoded(it.sessionId, it.proof, it.copy(proof = null).toByteArray()) } },
        SessionSigning.SNAPSHOT to { b -> com.latenighthack.lockers.room.v1.SubscribeAndSnapshotRequest.fromByteArray(b).let { Decoded(it.sessionId, it.proof, it.copy(proof = null).toByteArray()) } },
        SessionSigning.REGISTER_PUSH to { b -> com.latenighthack.lockers.push.v1.RegisterSessionRequest.fromByteArray(b).let { Decoded(it.sessionId, it.proof, it.copy(proof = null).toByteArray()) } },
        SessionSigning.UNREGISTER_PUSH to { b -> com.latenighthack.lockers.push.v1.UnregisterSessionRequest.fromByteArray(b).let { Decoded(it.sessionId, it.proof, it.copy(proof = null).toByteArray()) } },
        SessionSigning.DESTROY to { b -> com.latenighthack.lockers.session.v1.DestroySessionRequest.fromByteArray(b).let { Decoded(it.sessionId, it.proof, it.copy(proof = null).toByteArray()) } },
    )

    /**
     * Request bodies (without proof) in assorted wire orders; Kotlin signs a proof over its own
     * re-encoding, appends the proof field, then decodes and authorizes the final bytes exactly
     * like the Authorized*Server wrappers do.
     */
    private suspend fun proofRequests(): List<Map<String, Any?>> {
        val bodies = listOf(
            SessionSigning.SUBSCRIPTION to "0a030a0101" + "12030a0102" + "1805" + "5200",
            SessionSigning.SUBSCRIPTION to "0a030a0101" + "12030a0102" + "1805" + "5200" + "5a00",
            SessionSigning.SUBSCRIPTION to "5200" + "5a00" + "5200" + "0a030a0101",
            SessionSigning.SUBSCRIPTION to "0a030a0101" + "18ffffffffffffffffff01",
            SessionSigning.SUBSCRIPTION to "0a030a0101" + "f8018100" + "1a0201ff",
            SessionSigning.SUBSCRIPTION to "0a050a01011001" + "12030a0102",
            SessionSigning.SUBSCRIPTION to "0a030a0101" + "0a030a0102",
            SessionSigning.SUBSCRIPTION to "12030a0102",
            SessionSigning.SNAPSHOT to "0a030a0102" + "12030a0101" + "1a020805" + "1a00" + "1a020807" + "50ffffffffffffffffff01" + "5a0201ff" + "2009",
            SessionSigning.SNAPSHOT to "2009" + "1a020805" + "12030a0101",
            SessionSigning.REGISTER_PUSH to "0a030a0101" + "120b0a090a02aabb1201741801" + "1807",
            SessionSigning.REGISTER_PUSH to "0a030a0101" + "120712030a01780a00" + "1801",
            SessionSigning.REGISTER_PUSH to "0a030a0101" + "12040a021802" + "1801",
            SessionSigning.REGISTER_PUSH to "0a030a0101" + "120d0a040a02aabb12030a01780a00" + "1801",
            SessionSigning.UNREGISTER_PUSH to "0a030a0101" + "1003" + "1801",
            SessionSigning.UNREGISTER_PUSH to "10ffffffffffffffffff01" + "0a030a0101" + "1802",
            SessionSigning.DESTROY to "0a030a0101" + "12421240" + "11".repeat(64),
            SessionSigning.DESTROY to "0a030a01",
        )
        val out = mutableListOf<Map<String, Any?>>()
        val now = 1_900_000_000_000L
        for ((index, entry) in bodies.withIndex()) {
            val (op, bodyHex) = entry
            val decode = requestDecoders.getValue(op)
            val body = unhex(bodyHex)
            val first = try { decode(body) } catch (_: Exception) { null }
            if (first == null) {
                out += linkedMapOf("operation" to op, "wire" to bodyHex, "decoded" to null)
                continue
            }
            val nonce = ByteArray(32) { index.toByte() }
            val sid = first.sessionId ?: SessionId(byteArrayOf())
            val context = SessionSigning.context(op, sid, sha256(first.withoutProof), now, nonce)
            val proof = SessionProof(issuedAtMs = now, nonce = nonce, signature = Signature(signature = sign(keys["a"]!!, context), signingVersion = 2))
            val proofBytes = proof.toByteArray()
            val signed = body + byteArrayOf(0xa2.toByte(), 0x01) + varint(proofBytes.size) + proofBytes
            for ((variant, wire) in listOf("signed" to signed, "tampered" to signed + unhex("f80101"))) {
                val decoded = decode(wire)
                val db = ServerStorage.inMemory(); db.open()
                val outcome = try {
                    val sessions = SessionStoreImpl(db)
                    if (ProtocolValidation.identity(sid.rawValue))
                        sessions.updateSession(ServerSession(ServerSessionId(sid.rawValue), ByteArray(32), keys["a"]!!.public))
                    val verifier = SessionProofVerifier(db, sessions, { now })
                    if (verifier.authorize(op, decoded.sessionId, decoded.proof, decoded.withoutProof, { false }) { true }) "accepted" else "rejected"
                } finally { db.close() }
                out += linkedMapOf("operation" to op, "variant" to variant, "now" to now, "publicKey" to hex(keys["a"]!!.public),
                    "wire" to hex(wire), "decoded" to linkedMapOf("encodedRequest" to hex(decoded.withoutProof),
                        "sessionId" to decoded.sessionId?.let { hex(it.toByteArray()) }, "proof" to decoded.proof?.let { hex(it.toByteArray()) }),
                    "outcome" to outcome)
            }
        }
        return out
    }

    // --- helpers ------------------------------------------------------------------------

    private fun pad(size: Int) = byteArrayOf(0x22) + varint(size) + ByteArray(size)

    private fun varint(value: Int): ByteArray {
        var v = value; val out = mutableListOf<Byte>()
        while (v >= 0x80) { out += ((v and 0x7f) or 0x80).toByte(); v = v ushr 7 }
        out += v.toByte()
        return out.toByteArray()
    }

    private fun sha256(value: ByteArray) = MessageDigest.getInstance("SHA-256").digest(value)

    private fun repoRoot(): File {
        var dir: File? = File("").absoluteFile
        while (dir != null && !File(dir, "settings.gradle.kts").exists()) dir = dir.parentFile
        return requireNotNull(dir) { "repository root not found" }
    }

    private fun hex(value: ByteArray) = value.joinToString("") { (it.toInt() and 255).toString(16).padStart(2, '0') }
    private fun unhex(value: String): ByteArray {
        require(value.length % 2 == 0) { "odd hex" }
        return ByteArray(value.length / 2) { value.substring(it * 2, it * 2 + 2).toInt(16).toByte() }
    }

    private fun toJson(value: Any?, indent: String = ""): String = when (value) {
        null -> "null"
        is String -> "\"" + value.flatMap { c ->
            when {
                c == '"' -> listOf('\\', '"'); c == '\\' -> listOf('\\', '\\')
                c.code < 0x20 || c.code > 0x7e -> "\\u%04x".format(c.code).toList()
                else -> listOf(c)
            }
        }.joinToString("") + "\""
        is Boolean, is Int, is Long -> value.toString()
        is Map<*, *> -> if (value.isEmpty()) "{}" else value.entries.joinToString(",\n", "{\n", "\n$indent}") { (k, v) ->
            "$indent  " + toJson(k.toString()) + ": " + toJson(v, "$indent  ")
        }
        is List<*> -> if (value.isEmpty()) "[]" else if (value.all { it !is Map<*, *> && it !is List<*> })
            value.joinToString(", ", "[", "]") { toJson(it) }
        else value.joinToString(",\n", "[\n", "\n$indent]") { "$indent  " + toJson(it, "$indent  ") }
        else -> error("unsupported ${value::class}")
    }
}

private const val WATCH_CHALLENGE_LAYOUT =
    "bytes(domain) || bytes(session_id) || bytes(next_sequence_key); bytes(x) = u64_be(len(x)) || x"

// --- WatchSession Open challenge ------------------------------------------------------------

/**
 * The Open challenge under both negotiated versions, signed by key a (public key [publicA]).
 * "rawOk" is the Kotlin server (and watch_challenge_version 0): ktcrypto over the raw material.
 * "v1Ok" is the Go server (watch_challenge_version 1): the prefixed preimage, low-S only.
 */
@Suppress("LongParameterList")
private suspend fun watchChallengeFixture(
    publicA: ByteArray,
    signA: (ByteArray) -> ByteArray,
    signB: (ByteArray) -> ByteArray,
    highS: (ByteArray) -> ByteArray,
    verify: suspend (ByteArray, ByteArray, ByteArray) -> Boolean,
    hex: (ByteArray) -> String,
): Map<String, Any?> {
    val session = ByteArray(16) { (it + 1).toByte() }
    val material = ByteArray(32) { (0x40 + it).toByte() }
    val v1 = WatchChallengeSigning.contextV1(session, material)
    val other = WatchChallengeSigning.contextV1(ByteArray(16) { 9 }, material)
    val cases = linkedMapOf(
        "prefixed" to signA(v1),
        "raw" to signA(material),
        "prefixed for another session" to signA(other),
        "prefixed high-S" to highS(signA(v1)),
        "raw high-S" to highS(signA(material)),
        "prefixed by another key" to signB(v1),
    )
    return linkedMapOf(
        "domain" to WatchChallengeSigning.DOMAIN_V1,
        "version" to WatchChallengeSigning.V1,
        "layout" to WATCH_CHALLENGE_LAYOUT,
        "sessionId" to hex(session), "material" to hex(material), "publicKey" to hex(publicA),
        "preimage" to hex(v1),
        "cases" to cases.map { (name, sig) ->
            linkedMapOf("name" to name, "signature" to hex(sig), "rawOk" to verify(publicA, material, sig),
                "v1Ok" to (P256Signatures.isLowS(sig) && verify(publicA, v1, sig)))
        },
    )
}
