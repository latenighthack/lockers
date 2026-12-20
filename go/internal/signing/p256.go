package signing

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"math/big"
)

// DecodePublicKey mirrors ktcrypto 0.0.9 Secp256r1PublicKey.decode (BouncyCastle
// ECCurve.decodePoint on secp256r1): 33-byte compressed (02/03), 65-byte uncompressed
// (04) and 65-byte hybrid (06/07, whose prefix parity must match y) points are accepted
// when they lie on the curve. Everything else, including the point at infinity, fails.
func DecodePublicKey(encoded []byte) (*ecdsa.PublicKey, bool) {
	curve := elliptic.P256()
	var uncompressed []byte
	switch {
	case len(encoded) == 33 && (encoded[0] == 2 || encoded[0] == 3):
		x, y := elliptic.UnmarshalCompressed(curve, encoded)
		if x == nil {
			return nil, false
		}
		uncompressed = make([]byte, 65)
		uncompressed[0] = 4
		x.FillBytes(uncompressed[1:33])
		y.FillBytes(uncompressed[33:])
	case len(encoded) == 65 && encoded[0] == 4:
		uncompressed = encoded
	case len(encoded) == 65 && (encoded[0] == 6 || encoded[0] == 7):
		if encoded[64]&1 != encoded[0]&1 {
			return nil, false
		}
		uncompressed = append([]byte{4}, encoded[1:]...)
	default:
		return nil, false
	}
	key, err := ecdsa.ParseUncompressedPublicKey(curve, uncompressed)
	if err != nil {
		return nil, false
	}
	return key, true
}

// p256HalfOrder is n/2 (floor) for the P-256 group order n. A signature is low-S
// when 1 <= s <= p256HalfOrder.
var p256HalfOrder = new(big.Int).Rsh(elliptic.P256().Params().N, 1)

// IsLowS reports whether a 64-byte raw r‖s signature has s <= n/2. Other lengths
// are not low-S.
func IsLowS(signature []byte) bool {
	if len(signature) != SignatureLength {
		return false
	}
	return new(big.Int).SetBytes(signature[SignatureLength/2:]).Cmp(p256HalfOrder) <= 0
}

// NormalizeLowS returns a copy of a 64-byte raw r‖s signature with s replaced by
// n−s when s > n/2. Both forms verify for the same key and message, so this never
// changes what was signed. Other lengths, and s outside [1, n-1], are returned as a
// copy unchanged.
func NormalizeLowS(signature []byte) []byte {
	out := append([]byte(nil), signature...)
	if len(out) != SignatureLength || IsLowS(out) {
		return out
	}
	n := elliptic.P256().Params().N
	s := new(big.Int).SetBytes(out[SignatureLength/2:])
	if s.Cmp(n) >= 0 {
		return out
	}
	s.Sub(n, s).FillBytes(out[SignatureLength/2:])
	return out
}

// VerifyP256 is ECDSA over P-256 with SHA-256 of message, where signature is exactly
// 64 bytes of raw r‖s, each an unsigned big-endian half. Any other length fails, r or
// s outside [1, n-1] fail, and DER-encoded signatures are not understood. Any
// public-key decoding failure is a verification failure.
//
// Unlike ktcrypto (and so the Kotlin server), high-S signatures (s > n/2) are
// rejected: the Go server accepts exactly one encoding of each signature. The
// connector normalises every signature it produces to low-S (P256Signatures in the
// api module), which the Kotlin server also accepts. See NOTES.md, "Signing fixes".
//
// The RPC layer additionally requires len(signature) == 64 (SignatureShape /
// ValidSignature) before any of the call sites reach this function.
func VerifyP256(publicKey, message, signature []byte) bool {
	key, ok := DecodePublicKey(publicKey)
	if !ok || len(signature) != SignatureLength || !IsLowS(signature) {
		return false
	}
	k := SignatureLength / 2
	r := new(big.Int).SetBytes(signature[:k])
	s := new(big.Int).SetBytes(signature[k : 2*k])
	digest := sha256.Sum256(message)
	return ecdsa.Verify(key, digest[:], r, s)
}
