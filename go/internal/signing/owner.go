package signing

import (
	"context"
	"encoding/binary"
	"math"
)

// DomainOwnerRead is the owner-read attestation domain (Go-only enforcement;
// Kotlin api OwnerReadSigning produces the same bytes).
const DomainOwnerRead = "lockers/owner-read/v1"

// OwnerReadWholeRoom is the keyspace sentinel of a whole-room attestation. It is
// reserved: a keyspace with this value can never be owner-only.
const OwnerReadWholeRoom int32 = math.MinInt32

// Session proof operations of the owner-read unary requests.
const (
	OpGetLocker     = "get-locker"
	OpGetLockers    = "get-lockers"
	OpGetAllLockers = "get-all-lockers"
)

// OwnerReadContext is the preimage an owner attestation signs:
//
//	bytes("lockers/owner-read/v1") ‖ bytes(room) ‖ int32_be(keyspace) ‖ bytes(sessionID) ‖ bytes(nonce)
//
// where bytes(x) is an 8-byte big-endian length then x. keyspace is
// OwnerReadWholeRoom for a whole-room request; sessionID is the raw SessionId
// value and nonce the request's session proof nonce.
func OwnerReadContext(room []byte, keyspace int32, sessionID, nonce []byte) []byte {
	p := newPreimage(DomainOwnerRead).bytes(room)
	p = binary.BigEndian.AppendUint32(p, uint32(keyspace))
	return p.bytes(sessionID).bytes(nonce)
}

// ResolveReadAuthority returns the active lock whose key owns a read scope:
// for a keyspace, its KEYSPACE lock or else the ROOM lock (the same parent
// resolution a LOCKER-scope grant uses); for the whole room (whole=true), the
// ROOM lock. It returns nil when the scope has no effective lock. LOCKER-scope
// locks never own a read scope.
func (v *LockVerifier) ResolveReadAuthority(ctx context.Context, room []byte, keyspace int64, whole bool) (*Lock, error) {
	if whole {
		l, err := v.Store.GetLock(ctx, room, int64(ScopeRoom), 0, []byte{})
		if err != nil {
			return nil, err
		}
		return active(l), nil
	}
	return v.resolveParent(ctx, room, int64(ScopeLocker), keyspace)
}

// VerifyOwnerRead checks an owner attestation signature (raw r‖s, 64 bytes)
// against the authority lock's key. A lock without a key never verifies.
func VerifyOwnerRead(lock *Lock, room []byte, keyspace int32, sessionID, nonce, signature []byte) bool {
	if lock == nil || !lock.State.Locked || !lock.State.HasPublicKey || len(signature) != SignatureLength {
		return false
	}
	return VerifyP256(lock.State.PublicKey, OwnerReadContext(room, keyspace, sessionID, nonce), signature)
}
