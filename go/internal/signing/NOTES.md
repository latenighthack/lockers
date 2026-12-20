# internal/signing: parity notes

Port of the Kotlin reference at `b7c2f389`: `api` `LockerSigning` / `SessionSigning` /
`RoomKeying`, and from `server`: `LockVerifier`, `SessionProofVerifier` (the
`Authorized*Server` wrappers), `ProtocolValidation`, `CpuAdmission.keyShape` /
`signatureShape`, and the WatchSession Open challenge check. Dependency versions that
matter: ktcrypto **0.0.9** (not 0.0.4) and ktbuf **1.1.12**. Lockers 0.1.23 moved to
ktcrypto **0.1.1**, whose `verify` rejects signatures that are not exactly 64 bytes (item 2).

Three of the ported quirks (items 1, 2 and 9 below) are now **fixed in the Go server only**
(user decision #12); the Kotlin server is unchanged. See [Signing fixes](#signing-fixes-go-only)
for the rules, the connector negotiation and compatibility.

## Signing fixes (Go only)

| # | Kotlin server (unchanged) | Go server |
|---|---|---|
| 1 | Open signs the raw 32-byte `next_key_material` | Open signs `bytes("lockers/watch-challenge/v1") ‖ bytes(session_id) ‖ bytes(next_key_material)`; raw is rejected |
| 2 | `verify` accepts high-S (`s > n/2`) | `VerifyP256` accepts only `1 ≤ s ≤ n/2` at every call site |
| 9 | Unlock of a missing or already-unlocked scope answers `Ok` without verifying | The signature is verified anyway; `Ok` only if it verifies |

**Low-S (item 2).** `VerifyP256` rejects any signature with `s > n/2`, so writes, ratchets,
grants, unlocks, session proofs, owner-read attestations and the Open challenge all need low-S.
No ktcrypto platform normalises when signing (JVM and Android use BouncyCastle, JS uses
WebCrypto, Apple uses CryptoKit; checked at ktcrypto 0.1.1 and 0.2.0). So the connector
normalises every signature it produces (`internal/LowSSigning.kt`, via the api module's
`P256Signatures.lowS`), and also normalises app-supplied `RoomReadAuthority` attestations
before sending them. The Kotlin server accepts either form, so low-S is safe against it. The
Go test signers (`testkit.Key.Sign` and the package-local helpers) normalise too;
`testkit.Key.SignHighS` produces the rejected twin. Only signatures the connector already
persisted before this change (a frozen pending write or ratchet replayed later) can still be
high-S; they were produced against the Kotlin server, and the Go server is unreleased.

**Unlock with nothing to unlock (item 9): a verified idempotent success.** When the scope has no
row, or its row is unlocked at `parent_lock_version`, there is no lock key to check against
(retiring a lock clears its key). The Go server verifies the signature against the public key
the `Signature` itself carries, over the same preimage a real unlock signs
(`lockers/v2/unlock` with `parent_lock_version` for `signing_version` 2, `lockers/v1/unlock`
for 0 and 1). If it verifies, the answer is `OK` (as in Kotlin). Otherwise the answer is
`SIGNATURE_INVALID`. That includes a missing embedded key, an empty signature, a signature
for another version or scope, a key that did not sign, and high-S. This proves the caller
holds a key and signed this exact unlock. It does not prove the caller ever held the scope's
authority, which is fine because nothing changes, and `GetLockScope` already discloses the
scope state. We chose this over a not-found after a valid signature because a valid
connector then sees the same `OK` from both servers, so an unlock retried after a lost reply
stays idempotent. Wire status is unchanged: a missing or mis-shaped signature is still
`INVALID_ARGUMENT` from the shape check, and every verification failure is
`SIGNATURE_INVALID`, the unlock RPC's existing permission-denied result. The stale guard
still runs first: a retry at the old version after a committed unlock is
`UPDATE_LOCAL_VERSION` on both servers. The connector always embeds its key and signs, so it
needed no change beyond low-S.

**Open challenge (item 1): negotiated.** `room.v1.CapabilitiesResponse.watch_challenge_version`
(field 17, additive) tells the connector how to sign:

- `0` or absent: raw `next_key_material`. This is the Kotlin server, and Go builds from
  before this change.
- `1`: the domain-prefixed preimage above (`WatchChallengeContext`, Kotlin
  `WatchChallengeSigning.contextV1`). This is the Go server.

The connector reads Capabilities before its first signed Open (a Create signs nothing), caches
the value per `Stream`, and re-reads it after any `INVALID_SEQUENCE`. A server upgrade or
downgrade behind the same endpoint therefore costs one rejected open, not the session. If
Capabilities answers `UNIMPLEMENTED` or `NOT_FOUND`, the connector signs raw. The Go server
always enforces version 1. **Compatibility:** a connector from before this change signs raw.
Against the new Go server it gets `INVALID_SEQUENCE` on every Open, and after three in a row
it abandons the session and creates a new one (Create needs no signature). It keeps working,
but loses the old session's queued inbox on each reconnect. This is accepted because the Go
server is unreleased: ship the connector with (or before) the server. The Go server reports
the version in Capabilities instead of echoing it in the Open request, so a raw-signed Open
cannot be told apart from a bad signature. Both get the same recovery reply.

Fixtures: `signing-v1-cases.json` now records Kotlin outcomes (`ok`, `outcome`) and, where Go
deliberately differs, `goOk` / `goOutcome`. Its `watchChallenge` section holds the v1
preimage and signatures under both checks (`rawOk` = Kotlin, `v1Ok` = Go). Both fixture
generators sign low-S, like the connector, and add explicit high-S cases.

## Fixtures

- `docs/protocol/signing-v1.json` comes from `api/.../SigningGoldenTest` (legacy V1 vectors).
- `docs/protocol/signing-v1-cases.json` comes from
  `server/src/test/kotlin/com/latenighthack/lockers/server/GoSigningFixturesTest.kt`. Its
  signatures use a seeded nonce, so the file is reproducible. The Kotlin test fails if the
  committed file drifts. To regenerate:
  `LOCKERS_WRITE_GO_FIXTURES=1 ./gradlew :server:test --tests com.latenighthack.lockers.server.GoSigningFixturesTest --rerun`.
  The file has these sections: preimages; ktbuf re-encodings; ktcrypto verify results (with the Go `goOk`);
  key, room and signature-shape validation; `LockVerifier` scenarios (outcomes plus the
  full lock table after each step); `SessionProofVerifier` scenarios; and proof-guarded
  request decoding with end-to-end authorize.

- `docs/protocol/owner-read-v1.json` comes from
  `server/src/test/kotlin/com/latenighthack/lockers/server/OwnerReadFixturesTest.kt`. It holds owner-read
  attestation preimages and signatures, and the unsigned ktbuf bytes and digests of the requests that carry
  an owner attestation. `owner_fixtures_test.go` checks it. To regenerate, use the same
  `LOCKERS_WRITE_GO_FIXTURES=1` recipe with that test class. See `docs/go/OWNER-ONLY.md`.

## Algorithms

| What | Algorithm |
|---|---|
| Signatures | ECDSA on secp256r1 (P-256) with SHA-256 of the preimage. On the wire: raw `r‖s`, 64 bytes. The Go server requires low-S (`s ≤ n/2`). |
| Public keys | SEC1 compressed, 33 bytes, prefix `02`/`03`, must decode on the curve. |
| Content hash | `SHA-256(sealed.payload.enclosure.inner_payload)`. A delete signs an empty hash. |
| Session request digest | `SHA-256(ktbuf(request with proof field absent))` |
| Replay identity | `SHA-256(ktbuf(SessionId message) ‖ nonce)` |
| Public-keyed room id | `compressed key (33) ‖ 0x6B` (34 bytes) |

## Preimage layout

A preimage is a sequence of elements:

- `bytes(x)` = 8-byte big-endian length, then `x`.
- `long(x)` = 8-byte big-endian two's complement.
- `scope` = `long(kind) long(keyspace or 0) bytes(locker_raw_value)`. `kind` is a sign-extended int32 enum value.

The first element is always `bytes(domain)`. An absent keyspace encodes as `0`.

| Function | Elements after the domain |
|---|---|
| `lockers/v1/write` | room, locker, `long` ks, `long` version, contentHash |
| `lockers/v1/ratchet` | room, locker, `long` ks, `long` version, newPublicKey |
| `lockers/v1/grant` | room, scope, childPublicKey |
| `lockers/v1/unlock` | room, scope |
| `lockers/v2/write` | room, locker, `long` ks, `long` parentVersion, `long` lockVersion (row version), contentHash, `ktbuf(Notification)` (empty if absent) |
| `lockers/v2/ratchet` | room, locker, `long` ks, `long` parentVersion, `long` lockVersion (row version), newPublicKey, `long` n, then n × `ktbuf(SharedKey)` |
| `lockers/v2/grant` | room, scope, childPublicKey, `long` authorityVersion (parent **state** `lock_version`), `long` scopeVersion (target **row** version) |
| `lockers/v2/unlock` | room, scope, `long` lockVersion (= parentLockVersion = row version) |
| `lockers/v2/session/<op>` | sessionId raw, requestDigest, `long` issuedAtMs, nonce |
| `lockers/watch-challenge/v1` | sessionId raw, next_key_material (Go server only; negotiated) |

`<op>` is one of `subscription`, `subscribe-and-snapshot`, `register-push`,
`unregister-push` or `destroy-session`.

## What the server accepts on the wire

**The DER/raw question.** The memory note about ktcrypto 0.0.4 (`sign()` emits DER while
`verify()` expects raw) is out of date. The pinned 0.0.9 `sign()` converts BouncyCastle's
DER output to raw `r‖s`, and `verify()` still takes raw `r‖s`. Every RPC entry point
checks the signature shape before any crypto runs: `writeSignature`, enclosure signature,
ratchet, grant `parent_signature`, unlock, session proof and Open
`sequence_key_signature`. The rule is that the signature is either empty or exactly 64
bytes, with `signing_version` in 0..2, an encoded `Signature` of at most 256 bytes, and
any embedded public key 33 bytes with prefix `02`/`03`. So the server accepts exactly a
64-byte raw `r‖s`, and DER (70–72 bytes) is rejected by the shape check. If DER bytes
ever reached `verify`, they would just be split into two garbage halves and fail. The
fixtures cover both paths.

## ktbuf re-encoding (what is actually signed and hashed)

Kotlin never signs or hashes the bytes it received. It decodes them into generated
classes and calls `toByteArray()`. `wire.go` reproduces this for `Notification`,
`SharedKey`, `Signature`, `SessionProof`, `SessionId` and the five proof-guarded
requests. The rules:

- Field order:
  - Known fields are emitted in **.proto declaration order, not field-number order**.
  - Every **oneof is emitted before all other fields**. For example, `SubscriptionRequest`
    encodes as `10|11, 1, 2, 3`, and `Register/UnregisterSessionRequest` as `3, 1, 2`.
    A protobuf-go `proto.Marshal` of the same message hashes differently. Use
    `DecodeProofRequest`.
  - Unknown fields are appended after all known fields.
- Unknown fields:
  - Unknown fields, including known numbers with the wrong wire type and groups, are
    kept but re-encoded with minimal varints. protobuf-go keeps them verbatim instead.
- Scalars and defaults:
  - Default values (0, empty) are dropped.
  - A present but empty sub-message is still emitted as `tag 00`.
  - int32 and enum values are truncated from the varint and re-emitted sign-extended
    (10 bytes when negative). Unknown enum values are preserved.
- Repeated occurrences:
  - Scalars, bytes and strings: the last value wins.
  - Sub-messages are merged. Their unknown bytes are concatenated in arrival order.
  - Setting a different oneof member replaces the current one.
- Decode errors (a decode error rejects the whole request):
  - invalid UTF-8 in a string, including CESU-encoded surrogates;
  - a tag above 2³²−1, field number 0, or wire type 6 or 7;
  - a stray or mismatched end-group;
  - a varint longer than 10 bytes, or a 10th byte greater than 1;
  - a truncated field.
- Not emulated: ktbuf's work budget (1M units) and 16 MiB cap. Depth (64) is counted
  relative to the message being canonicalized. These limits belong to the RPC decoder.

## Kotlin behaviours that look like bugs (ported faithfully, flagged)

1. **(Fixed in Go, see Signing fixes.) The Open challenge has no domain separation.** WatchSession Open verifies a
   signature over the raw 32-byte `next_key_material`. All other preimages start with a
   length-prefixed domain, so they cannot collide with it. Still, the session key signs
   bare server-chosen bytes.
2. **(Fixed in Go, see Signing fixes.) ktcrypto `verify` accepts high-S signatures.** Up to 0.0.9 it also split any length
   at `len/2` (a trailing odd byte ignored, zero-padded halves accepted). Since 0.0.10 it
   requires exactly 64 bytes, and `VerifyP256` and `signing-v1-cases.json` follow that. The
   64-byte shape checks at every call site already made the length laxness unreachable, so
   only high-S malleability remains. Nothing keys on signature bytes, so this is harmless.
3. **`LockVerifier.verifySig` accepts more key encodings.** Stored keys are decoded with
   BouncyCastle `decodePoint`, which also accepts uncompressed (`04`) and hybrid
   (`06`/`07`) points. Only legacy rows that skipped `ProtocolValidation.publicKey` could
   hit this. `DecodePublicKey` mirrors it.
4. **The replay identity ignores the operation and the issue time.** Reusing a nonce on
   the same session is rejected for any operation. The used-proof lookup also ignores
   expiry, and pruning (at most 256 rows per table per call) only runs after some
   *other* proof verifies. So a burned nonce stays burned until a later accepted proof
   prunes it. In the fixture, "fresh proof after prune" is rejected.
5. **The replay identity hashes the encoded `SessionId`, unknown fields included.** The
   same signed proof would yield a different identity under a different `session_id`
   encoding. This is safe only because the request digest covers that same encoding.
6. **A V2 write signs the re-encoded Notification.** A present but empty Notification
   signs the same as an absent one under V2. Under V0/V1 it still counts as present and
   makes the write INVALID.
7. **An unsigned TOFU room-root claim can be placed above locked descendants.** In an
   unclaimed, non-public-keyed room, anyone can establish the ROOM lock even though
   KEYSPACE/LOCKER locks held by other keys exist. Unlocking the room then retires every
   descendant. See the fixture "sibling scopes survive revocation".
8. **Parent key precedence.** When a parent lock exists, only the parent key is tried.
   The room authority key is not a fallback, so a public-keyed room's key cannot grant
   below an existing room lock. If the parent has no public key, the room key is used.
9. **(Fixed in Go, see Signing fixes.) Unlock returns `Ok` without verifying a signature**
   when the scope has no row, or when its row is already unlocked at the given version.
10. **V2 with an empty signature takes the unsigned path.** A grant with
    `signing_version = 2` and an empty signature still has to match
    `authority_version`/`scope_version`, then follows the TOFU rules.
11. **V0/V1 are accepted only at incarnation 1.** That covers writes, ratchets and
    unlocks at lock version 1, and grants only when `scopeVersion == 0` and the parent's
    `lock_version` is at most 1. A V1 ratchet cannot carry shared keys.
12. **Capacity is checked after signature verification, inside the transaction.**
    Kotlin throws `RESOURCE_EXHAUSTED`; Go returns `ErrProofCapacityExhausted`, and the
    transaction must abort. Legacy rows with no owner are charged to every session.
13. **`DESTROY` falls back to the revoked key.** It uses the key remembered for a
    destroyed session, and that key is only remembered if it was a valid public key.
14. **Retiring a lock at `Long.MAX_VALUE`** throws an `IllegalStateException` in
    Kotlin. Go returns `ErrIncarnationExhausted`, and the caller must roll back.
15. **`applyRatchet` compares raw stored bytes.** It rejects the ratchet if the stored
    `LockState` bytes changed since the caller resolved the lock. Go compares the
    decoded `LockState` structurally (`equalLockState`).

## Not ported here (belongs to other layers)

- `CpuAdmission` token-bucket charging.
- Request-size and envelope limits outside the messages above, and grant size (≤ 1024 B).
- `LockerWireValidation`.
- Storage and transactions. `LockStore` and `ProofStore` are interfaces, and every call
  must run inside the caller's room or session-authority transaction.
