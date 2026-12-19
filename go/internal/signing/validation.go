package signing

import "bytes"

// Trust-boundary limits (ProtocolValidation).
const (
	MaxIDBytes           = 128
	MaxNotificationBytes = 64 * 1024
	MaxEnvelopeBytes     = 8 * 1024 * 1024
	MaxSharedKeys        = 1024
	MaxEncryptedKeyBytes = 4096
	MaxPushTitleBytes    = 512
	MaxPushBodyBytes     = 4096
	MaxSignatureBytes    = 256 // encoded Signature message
	MaxSessionProofBytes = 512 // encoded SessionProof message
	SignatureLength      = 64  // raw r‖s
	SessionNonceLength   = 32

	// PublicKeyedMarker suffixes a 33-byte compressed key to form a public-keyed room id.
	PublicKeyedMarker byte = 0x6B
)

// ValidIdentity is ProtocolValidation.identity: an opaque id of 1..128 bytes.
func ValidIdentity(raw []byte) bool { return len(raw) >= 1 && len(raw) <= MaxIDBytes }

// ValidPublicKey is ProtocolValidation.publicKey: exactly a 33-byte compressed point
// that decodes on secp256r1 (and re-encodes to itself, which always holds for a
// successfully decoded compressed point).
func ValidPublicKey(raw []byte) bool {
	if len(raw) != 33 || (raw[0] != 2 && raw[0] != 3) {
		return false
	}
	_, ok := DecodePublicKey(raw)
	return ok
}

// KeyShape is CpuAdmission.keyShape: the cheap pre-crypto shape check.
func KeyShape(raw []byte) bool { return raw != nil && len(raw) == 33 && (raw[0] == 2 || raw[0] == 3) }

// RoomAuthorityKey is RoomKeying.authorityKey: the embedded key bytes when room is
// shaped as public-keyed (34 bytes ending in the marker), else nil. Callers still
// decode the bytes before trusting them.
func RoomAuthorityKey(room []byte) []byte {
	if len(room) != 34 || room[33] != PublicKeyedMarker {
		return nil
	}
	return room[:33]
}

// PublicKeyedRoom is RoomKeying.publicKeyed.
func PublicKeyedRoom(compressedPublicKey []byte) []byte {
	return append(append([]byte{}, compressedPublicKey...), PublicKeyedMarker)
}

// ValidRoom is ProtocolValidation.room.
func ValidRoom(room []byte) bool {
	if !ValidIdentity(room) {
		return false
	}
	if key := RoomAuthorityKey(room); key != nil {
		return ValidPublicKey(key)
	}
	return true
}

// ValidScope is ProtocolValidation.scope (nil scope is invalid).
func ValidScope(s *Scope) bool {
	if s == nil {
		return false
	}
	switch s.Kind {
	case ScopeLocker:
		return ValidIdentity(s.LockerRaw)
	case ScopeKeyspace:
		return len(s.LockerRaw) == 0
	case ScopeRoom:
		return len(s.LockerRaw) == 0 && s.Keyspace == 0
	}
	return false
}

// ValidSignature is ProtocolValidation.signature.
func ValidSignature(sig *Signature, required bool) bool {
	if sig == nil {
		return !required
	}
	return sig.EncodedSize <= MaxSignatureBytes && sig.Version >= 0 && sig.Version <= 2 &&
		(len(sig.Bytes) == 0 && !required || len(sig.Bytes) == SignatureLength) &&
		(!sig.HasPublicKey || ValidPublicKey(sig.PublicKey))
}

// SignatureShape is CpuAdmission.signatureShape: ValidSignature with the cheap key
// shape check instead of point decoding.
func SignatureShape(sig *Signature, required bool) bool {
	if sig == nil {
		return !required
	}
	return sig.EncodedSize <= MaxSignatureBytes && sig.Version >= 0 && sig.Version <= 2 &&
		(len(sig.Bytes) == SignatureLength || len(sig.Bytes) == 0 && !required) &&
		(!sig.HasPublicKey || KeyShape(sig.PublicKey))
}

// ValidSharedKeys is ProtocolValidation.sharedKeys.
func ValidSharedKeys(keys []SharedKey) bool {
	if len(keys) > MaxSharedKeys {
		return false
	}
	for _, k := range keys {
		if !k.HasKeyID || !ValidIdentity(k.KeyID) || len(k.EncryptedKey) < 1 || len(k.EncryptedKey) > MaxEncryptedKeyBytes {
			return false
		}
	}
	return true
}

// ValidNotification is ProtocolValidation.notification (nil is valid).
func ValidNotification(n *Notification) bool {
	return n == nil || len(n.Encoded) <= MaxNotificationBytes && n.TitleBytes <= MaxPushTitleBytes && n.BodyBytes <= MaxPushBodyBytes
}

func equalBytes(a, b []byte) bool { return bytes.Equal(a, b) }
