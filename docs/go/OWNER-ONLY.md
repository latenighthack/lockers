# Owner-only access policy (Go server)

The Go server can mark keyspaces as **owner-only**. Their lockers can be read, snapshotted and delivered
live only to a session that proves it holds the scope's effective lock key. Only `lockersd` and `go/lockers`
enforce this. The Kotlin server ignores every field it adds. Nothing changes for keyspaces the policy leaves
open, which is the default.

## Plugging in a policy

A policy is a pure, cheap function of identifiers. It runs on every read and delivery.

```go
// Either in Config …
lockers.Config{AccessPolicy: func(room []byte, ks int32) lockers.Access { … }}

// … or on any registered Extension (optional interface, detected by type assertion):
func (e *SocialExt) AccessPolicy(room []byte, ks int32) lockers.Access {
	if ks == profilePrivateKeyspace { return lockers.AccessOwnerOnly }
	return lockers.AccessOpen
}
```

- When there are several sources, owner-only wins.
- Keyspaces outside the int32 range, and the reserved `math.MinInt32`, are always open.
- For `lockersd`, `--owner-only-keyspaces 2,3` (env `LOCKERS_OWNER_ONLY_KEYSPACES`) marks those keyspaces
  owner-only in every room.
- In a cluster, every node gets the same policy through `Host.open`.

Connector side (KMP `commonMain`):

```kotlin
LockersClient.create(..., readAuthority = RoomReadAuthority { room, keyspace, preimage ->
    Signature(publicKey = Secp256R1Key.PublicKey(accountKey.publicKey.encode()),
        signature = accountKey.privateKey.sign(preimage), signingVersion = 2)   // or null: send unchanged
})
```

The hook runs before GetLocker, GetLockers, GetAllLockers, SubscribeAndSnapshot and Subscription(Subscribe).
When it returns a signature, the connector:

1. picks the session proof nonce;
2. builds the preimage;
3. sets `owner_attestation`, `session_id` and `proof` on the request;
4. signs the session proof over the request, which now includes the attestation.

With the default (`null`) hook, requests are byte-for-byte unchanged.

### Reads before the session opens

An attestation is bound to a session, so an attested read needs one. After an app restart the client
can be ready (cached data, accepted calls) while it is still offline. With a hook configured,
GetLocker, GetLockers and GetAllLockers whose scope the hook says needs proof wait for the session to
open and are then attested. Before this fix they went out unattested and the server denied them.

```kotlin
object SocialReadAuthority : RoomReadAuthority {
    override suspend fun attest(room: RoomId, keyspace: LockerKeyspace?, preimage: ByteArray) = /* sign */
    // Open keyspaces never wait for a session. The default, true, waits for every read.
    override fun requiresAttestation(room: RoomId, keyspace: LockerKeyspace?) =
        keyspace == null || keyspace.value in OWNER_ONLY_KEYSPACES
}
```

- `requiresAttestation(room, keyspace)` is a non-suspending default method (`= true`); `keyspace` is null
  for a whole-room read. Return false for open keyspaces so their reads are sent at once. They are still
  attested when a session already exists.
- The wait honours caller cancellation (wrap the call in `withTimeout` to bound it). It ends with
  `StreamFailedException` or `StreamClosedException` if the client fails or closes first.
- **Session replacement:** if the read was attested under a session that is no longer current when the
  server answers `PERMISSION_DENIED` "Owner attestation required", the connector re-attests once with the
  current session and retries. A whole-room GetAllLockers is filtered rather than denied, so it is
  re-run once if the session changed before it was answered. A denial of a read signed under the
  current session is a genuine refusal and is never retried.
- SubscribeAndSnapshot and Subscription(Subscribe) carry the session they were issued for. The
  subscription controller only issues them while a session is open and re-issues every desired room
  for each new session, so a subscribe requested while offline is attested once the session opens.

## Wire additions (additive, wire-compatible)

| Message | Fields |
|---|---|
| `common.v1.OwnerAttestation` | `Signature signature = 1` |
| `SubscriptionRequest`, `SubscribeAndSnapshotRequest` | `owner_attestation = 21` |
| `GetLockerRequest`, `GetLockersRequest` | `session_id = 3`, `proof = 4`, `owner_attestation = 5` |
| `GetAllLockersRequest` | `session_id = 12`, `proof = 13`, `owner_attestation = 14` |

Session proof operations for the new unary proofs are `get-locker`, `get-lockers` and `get-all-lockers`.
Subscribe and snapshot keep `subscription` and `subscribe-and-snapshot`. The proof is the usual
`lockers/v2/session/<op>` proof over `SHA-256(ktbuf(request with proof absent))`. The server checks it with
`signing.Authorize`: the session must exist and the key must match, the proof must be fresh, and its nonce is
burned, so a replay is rejected.

## Attestation preimage

```
bytes("lockers/owner-read/v1") ‖ bytes(room) ‖ int32_be(keyspace) ‖ bytes(session_id) ‖ bytes(proof.nonce)
```

- `bytes(x)` is an 8-byte big-endian length followed by `x`.
- `room` is the raw RoomId value and `session_id` the raw SessionId value.
- `keyspace` is 4 bytes, or `0x80000000` (`Int.MIN_VALUE`) for a whole-room request.
- `proof.nonce` binds the attestation to this one request.

The preimage is built by Kotlin `com.latenighthack.lockers.common.OwnerReadSigning.context` and Go
`signing.OwnerReadContext`. The signature is raw `r‖s` P-256 over SHA-256 of the preimage.

Fixtures are in `docs/protocol/owner-read-v1.json`, generated by
`server/src/test/.../OwnerReadFixturesTest.kt`. That test fails on drift. To regenerate:
`LOCKERS_WRITE_GO_FIXTURES=1 ./gradlew :server:test --tests com.latenighthack.lockers.server.OwnerReadFixturesTest --rerun`.
The Go side, `go/internal/signing/owner_fixtures_test.go`, checks three things against that file: the
preimages, the signatures, and that Go's ktbuf re-encoding of each request equals the Kotlin bytes (so the
proof digests agree).

## Scope and key rules

| Request | Scope | Attestation |
|---|---|---|
| GetLocker | the locker's keyspace | required if owner-only |
| GetLockers | the single keyspace if all ids share one, else the whole room | required if any id is owner-only |
| GetAllLockers with a keyspace | that keyspace | required if owner-only |
| GetAllLockers for the whole room | whole room | optional. If valid, the owner sees everything. If missing or invalid, the response silently leaves out owner-only keyspaces. |
| SubscribeAndSnapshot | its single keyspace if it names one, else the whole room | keyspace scope: required if owner-only. Whole room: optional, filtered like GetAllLockers. A present but invalid attestation is denied. |
| Subscription(Subscribe) | whole room | optional. Sets the subscription's owner verification. |
| Unsubscribe, writes, GetLockScope, GetWriteOutcome | — | not gated |

The signing key depends on the scope:

- **Keyspace scope:** the effective lock key, which is the KEYSPACE lock if there is one, else the ROOM lock.
  This uses the same parent resolution as writes (`LockVerifier.ResolveReadAuthority`).
- **Whole room:** the ROOM lock key only. A whole-room owner view exposes every owner-only keyspace, so a
  per-keyspace owner cannot unlock the whole room.

An owner-only scope with no effective lock, or a lock with no public key, is always denied.

Every failure returns the same response: `PERMISSION_DENIED` with the message "Owner attestation required".
That covers a missing attestation or proof, a wrong session, a wrong key, a replayed nonce, a stale proof
and an unlocked scope. The body and details are identical in every case, so the response does not reveal
whether a locker exists.

## Snapshots, delivery and replay

- **Owner verification:** a subscription stores `owner_verified` and `owner_keyspace` (NULL means whole room).
  Every subscribe updates them, so a later subscribe without an attestation downgrades the subscription.
- **Snapshot paging:** continuation tokens from the owner view are bound to a different op than the filtered
  view, so a non-owner can't page through an owner snapshot.
- **Delivery:** the worker computes owner-only status from the event's room and keyspace. `ResolveGroups` then
  returns only subscriptions whose verification covers that keyspace.
- **Session replay and live send:** owner-only inbox rows are acked without being sent unless the session's
  current subscription covers them. This catches rows that were queued before a downgrade.
- **Version conflicts:** PostLockerChange and DeleteLocker conflicts in an owner-only keyspace leave out
  `ExistingLocker` unless the write is signed by the effective key. Otherwise a conflict would be a read path.
- **Key ratchet:** after a ratchet, new attestations must use the new key. Existing subscriptions keep their
  verification until they subscribe again.

## Cluster (L4)

- Reads are served locally by any node from the shared store, and enforced there.
- Writes forwarded to the owning node (`fwd=1`) carry the full request, including any attestation and proof.
  The owning node applies the same conflict hiding.
- Delivery filtering runs in the delivery worker, which has the policy on every node.

## Storage

The migration is `go/internal/store/sqlstore/migrations/{sqlite,postgres}/0003_subscription_owner_verification.sql`.
It adds `subscriptions.owner_verified` (NOT NULL, default false) and `subscriptions.owner_keyspace` (nullable).
memstore has the same semantics. The conformance tests live in `storetest` ("subscription owner verification",
"owner-only events resolve only covering subscriptions").

## Tests

- `go/lockerstest/owner_test.go` runs on memory, sqlite and postgres and covers:
  - a denial table where every failure has identical bytes;
  - GetLockers and GetAllLockers scopes, SubscribeAndSnapshot, live delivery, replay after downgrade, and
    re-verification;
  - conflict hiding and a key ratchet.
- `go/lockers/cluster_owner_pg_test.go` covers forwarded writes and reads on both nodes.
- `go/internal/delivery` unit test `TestOwnerOnlyEventsReachOnlyVerifiedSubscriptions`.
- Connector, go mode only: `OwnerOnlyAccessTests` (see [CONNECTOR-SUITE.md](CONNECTOR-SUITE.md)).
- Connector unit tests (all targets): `OwnerReadAttestorTest` covers waiting for the session, open scopes,
  cancellation and the session-replacement retry.
