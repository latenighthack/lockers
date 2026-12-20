// Package signing ports the Lockers signing and session-authentication verification
// logic from the Kotlin reference (api LockerSigning/SessionSigning, server
// LockVerifier, SessionProofVerifier, ProtocolValidation and ktcrypto's P-256
// verify). Everything here is pure: callers inject time, storage and transactions.
//
// See NOTES.md for byte layouts and the Kotlin behaviours that are ported as-is.
package signing

import "encoding/binary"

// Signing domains. V1 functions remain byte-for-byte stable; V2 binds the authority
// incarnation.
const (
	DomainWrite     = "lockers/v1/write"
	DomainRatchet   = "lockers/v1/ratchet"
	DomainGrant     = "lockers/v1/grant"
	DomainUnlock    = "lockers/v1/unlock"
	DomainWriteV2   = "lockers/v2/write"
	DomainRatchetV2 = "lockers/v2/ratchet"
	DomainGrantV2   = "lockers/v2/grant"
	DomainUnlockV2  = "lockers/v2/unlock"
)

// Lock scope kinds (common.v1.LockScopeKind values).
const (
	ScopeLocker   int32 = 0
	ScopeKeyspace int32 = 1
	ScopeRoom     int32 = 2
)

// LockerID is common.v1.LockerId. An absent keyspace is identical to keyspace 0 in
// every signed and stored form.
type LockerID struct {
	Raw      []byte
	Keyspace int64
}

// Scope is common.v1.LockScope. An absent keyspace is identical to 0.
type Scope struct {
	Kind      int32
	Keyspace  int64
	LockerRaw []byte
}

// preimage builds the canonical encoding: every byte array is prefixed with its length
// as an 8-byte big-endian integer, and every scalar is an 8-byte big-endian two's
// complement integer. The domain string is the first byte array.
type preimage []byte

func newPreimage(domain string) preimage { return preimage(nil).bytes([]byte(domain)) }

func (p preimage) long(v int64) preimage { return binary.BigEndian.AppendUint64(p, uint64(v)) }

func (p preimage) bytes(v []byte) preimage { return append(p.long(int64(len(v))), v...) }

// scope encodes kind (sign-extended int32), keyspace and locker raw value.
func (p preimage) scope(s Scope) preimage {
	return p.long(int64(s.Kind)).long(s.Keyspace).bytes(s.LockerRaw)
}

// WriteContext is LockerSigning.writeContext: signed by the locker's current key for a
// content write (or a delete, with an empty content hash).
func WriteContext(room []byte, locker LockerID, version int64, contentHash []byte) []byte {
	return newPreimage(DomainWrite).bytes(room).bytes(locker.Raw).long(locker.Keyspace).long(version).bytes(contentHash)
}

// RatchetContext is LockerSigning.ratchetContext: signed by the OLD key when rotating to
// newPublicKey alongside a write at version.
func RatchetContext(room []byte, locker LockerID, version int64, newPublicKey []byte) []byte {
	return newPreimage(DomainRatchet).bytes(room).bytes(locker.Raw).long(locker.Keyspace).long(version).bytes(newPublicKey)
}

// GrantContext is LockerSigning.grantContext: signed by the parent (or room) key to
// delegate write authority to childPublicKey at scope.
func GrantContext(room []byte, scope Scope, childPublicKey []byte) []byte {
	return newPreimage(DomainGrant).bytes(room).scope(scope).bytes(childPublicKey)
}

// UnlockContext is LockerSigning.unlockContext: signed by the current lock key.
func UnlockContext(room []byte, scope Scope) []byte {
	return newPreimage(DomainUnlock).bytes(room).scope(scope)
}

// WriteContextV2 is LockerSigning.writeContextV2. notification is the ktbuf encoding of
// the request's Notification (see CanonicalNotification); an absent notification and an
// empty one both contribute a zero-length array.
func WriteContextV2(room []byte, locker LockerID, parentVersion, lockVersion int64, contentHash, notification []byte) []byte {
	return newPreimage(DomainWriteV2).bytes(room).bytes(locker.Raw).long(locker.Keyspace).long(parentVersion).
		long(lockVersion).bytes(contentHash).bytes(notification)
}

// RatchetContextV2 is LockerSigning.ratchetContextV2. sharedKeys are the ktbuf encodings
// of each SharedKey, in request order (see ParseSharedKey).
func RatchetContextV2(room []byte, locker LockerID, parentVersion, lockVersion int64, newPublicKey []byte, sharedKeys [][]byte) []byte {
	p := newPreimage(DomainRatchetV2).bytes(room).bytes(locker.Raw).long(locker.Keyspace).long(parentVersion).
		long(lockVersion).bytes(newPublicKey).long(int64(len(sharedKeys)))
	for _, key := range sharedKeys {
		p = p.bytes(key)
	}
	return p
}

// GrantContextV2 is LockerSigning.grantContextV2.
func GrantContextV2(room []byte, scope Scope, childPublicKey []byte, authorityVersion, scopeVersion int64) []byte {
	return newPreimage(DomainGrantV2).bytes(room).scope(scope).bytes(childPublicKey).long(authorityVersion).long(scopeVersion)
}

// UnlockContextV2 is LockerSigning.unlockContextV2.
func UnlockContextV2(room []byte, scope Scope, lockVersion int64) []byte {
	return newPreimage(DomainUnlockV2).bytes(room).scope(scope).long(lockVersion)
}

// Session proof operations (SessionSigning constants).
const (
	OpSubscription   = "subscription"
	OpSnapshot       = "subscribe-and-snapshot"
	OpRegisterPush   = "register-push"
	OpUnregisterPush = "unregister-push"
	OpDestroy        = "destroy-session"
)

// SessionContext is SessionSigning.context: the bytes a V2 unary session proof signs.
// sessionID is the raw SessionId value; requestDigest is SHA-256 of the request
// encoded with its proof field absent.
func SessionContext(operation string, sessionID, requestDigest []byte, issuedAtMs int64, nonce []byte) []byte {
	return newPreimage("lockers/v2/session/" + operation).bytes(sessionID).bytes(requestDigest).long(issuedAtMs).bytes(nonce)
}

// DomainWatchChallenge is the WatchSession Open challenge domain (Go server only;
// Kotlin api WatchChallengeSigning produces the same bytes).
const DomainWatchChallenge = "lockers/watch-challenge/v1"

// WatchChallengeVersion is the challenge signing version the Go server advertises in
// CapabilitiesResponse.watch_challenge_version and enforces on every Open.
const WatchChallengeVersion int32 = 1

// WatchChallengeContext is the preimage a WatchSession Open signs under challenge
// version 1:
//
//	bytes("lockers/watch-challenge/v1") ‖ bytes(sessionID) ‖ bytes(nextKeyMaterial)
//
// where bytes(x) is an 8-byte big-endian length then x, sessionID is the raw
// SessionId value and nextKeyMaterial is the next_sequence_key the server last
// returned for that session.
func WatchChallengeContext(sessionID, nextKeyMaterial []byte) []byte {
	return newPreimage(DomainWatchChallenge).bytes(sessionID).bytes(nextKeyMaterial)
}
