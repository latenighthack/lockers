package push

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
)

// RFC 8188 / RFC 8291 aes128gcm constants. Like the Kotlin provider
// (com.interaso:webpush 1.1.0) every message is a single record of the
// default 4096-octet size with no padding beyond the mandatory delimiter.
const (
	webPushRecordSize = 4096
	webPushSaltLen    = 16
	webPushKeyIDLen   = 65 // uncompressed P-256 point
	webPushHeaderLen  = webPushSaltLen + 4 + 1 + webPushKeyIDLen
	// webPushMaxPlaintext is the largest plaintext one record holds: the
	// record minus header, GCM tag (16) and the delimiter octet.
	webPushMaxPlaintext = webPushRecordSize - webPushHeaderLen - 16 - 1
)

var (
	errWebPushKey     = errors.New("push: web push subscription key is not a P-256 point")
	errWebPushAuth    = errors.New("push: web push auth secret must be 16 octets")
	errWebPushTooBig  = errors.New("push: web push payload exceeds one record")
	webPushKeyInfoTag = []byte("WebPush: info\x00")
	webPushCEKInfo    = []byte("Content-Encoding: aes128gcm\x00")
	webPushNonceInfo  = []byte("Content-Encoding: nonce\x00")
)

// encryptWebPush encrypts plaintext for one subscription (RFC 8291 section 3
// with the aes128gcm content coding of RFC 8188). uaPublic is the
// subscription's 65-octet p256dh and authSecret its 16-octet auth secret.
// asPriv and salt are the per-message ephemeral key and salt; pass nil to
// generate them (tests pin them to replay the RFC 8291 appendix A vector).
func encryptWebPush(plaintext, uaPublic, authSecret []byte, asPriv *ecdh.PrivateKey, salt []byte) ([]byte, error) {
	if len(authSecret) != 16 {
		return nil, errWebPushAuth
	}
	if len(plaintext) > webPushMaxPlaintext {
		return nil, errWebPushTooBig
	}
	curve := ecdh.P256()
	if len(uaPublic) != webPushKeyIDLen {
		return nil, errWebPushKey
	}
	uaKey, err := curve.NewPublicKey(uaPublic)
	if err != nil {
		return nil, errWebPushKey
	}
	if asPriv == nil {
		if asPriv, err = curve.GenerateKey(rand.Reader); err != nil {
			return nil, err
		}
	}
	if salt == nil {
		salt = make([]byte, webPushSaltLen)
		if _, err := rand.Read(salt); err != nil {
			return nil, err
		}
	}
	asPublic := asPriv.PublicKey().Bytes()
	secret, err := asPriv.ECDH(uaKey)
	if err != nil {
		return nil, errWebPushKey
	}

	// PRK_key = HKDF-Extract(auth_secret, ecdh_secret);
	// IKM = HKDF-Expand(PRK_key, "WebPush: info\0" || ua_public || as_public, 32).
	prkKey, err := hkdf.Extract(sha256.New, secret, authSecret)
	if err != nil {
		return nil, err
	}
	keyInfo := append(append(append([]byte{}, webPushKeyInfoTag...), uaPublic...), asPublic...)
	ikm, err := hkdf.Expand(sha256.New, prkKey, string(keyInfo), 32)
	if err != nil {
		return nil, err
	}
	prk, err := hkdf.Extract(sha256.New, ikm, salt)
	if err != nil {
		return nil, err
	}
	cek, err := hkdf.Expand(sha256.New, prk, string(webPushCEKInfo), 16)
	if err != nil {
		return nil, err
	}
	nonce, err := hkdf.Expand(sha256.New, prk, string(webPushNonceInfo), 12)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(cek)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}

	out := make([]byte, 0, webPushHeaderLen+len(plaintext)+1+gcm.Overhead())
	out = append(out, salt...)
	out = binary.BigEndian.AppendUint32(out, webPushRecordSize)
	out = append(out, byte(len(asPublic)))
	out = append(out, asPublic...)
	record := append(append(make([]byte, 0, len(plaintext)+1), plaintext...), 0x02) // last-record delimiter
	return gcm.Seal(out, nonce, record, nil), nil
}
