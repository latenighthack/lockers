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

// VerifyP256 mirrors ktcrypto 0.0.9 Secp256r1PublicKey.verify (JVM): ECDSA over P-256
// with SHA-256 of message, where signature is raw r‖s split at len/2 into two unsigned
// big-endian halves. Exactly as in Kotlin, an odd trailing byte is ignored, halves may
// carry leading zero bytes, high-S values are accepted, and r or s outside [1, n-1]
// fail. DER-encoded signatures are not understood (they fail as garbage halves). Any
// public-key decoding failure is a verification failure.
//
// The RPC layer additionally requires len(signature) == 64 (SignatureShape /
// ValidSignature) before any of the call sites reach this function.
func VerifyP256(publicKey, message, signature []byte) bool {
	key, ok := DecodePublicKey(publicKey)
	if !ok {
		return false
	}
	k := len(signature) / 2
	if k == 0 {
		return false
	}
	r := new(big.Int).SetBytes(signature[:k])
	s := new(big.Int).SetBytes(signature[k : 2*k])
	digest := sha256.Sum256(message)
	return ecdsa.Verify(key, digest[:], r, s)
}
