package push

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/binary"
	"errors"
)

// decryptWebPush is the user agent's side, for tests: it recovers the
// plaintext of a body produced by encryptWebPush with the subscription's
// private key and auth secret.
func decryptWebPush(body []byte, uaPriv *ecdh.PrivateKey, authSecret []byte) ([]byte, error) {
	if len(body) < webPushHeaderLen+16+1 {
		return nil, errors.New("push: web push body too short")
	}
	salt := body[:webPushSaltLen]
	if rs := binary.BigEndian.Uint32(body[webPushSaltLen:]); rs != webPushRecordSize {
		return nil, errors.New("push: unexpected web push record size")
	}
	idLen := int(body[webPushSaltLen+4])
	if idLen != webPushKeyIDLen || len(body) < webPushSaltLen+5+idLen {
		return nil, errors.New("push: bad web push key id")
	}
	asPublic := body[webPushSaltLen+5 : webPushSaltLen+5+idLen]
	ct := body[webPushSaltLen+5+idLen:]
	asKey, err := ecdh.P256().NewPublicKey(asPublic)
	if err != nil {
		return nil, err
	}
	secret, err := uaPriv.ECDH(asKey)
	if err != nil {
		return nil, err
	}
	prkKey, _ := hkdf.Extract(sha256.New, secret, authSecret)
	keyInfo := append(append(append([]byte{}, webPushKeyInfoTag...), uaPriv.PublicKey().Bytes()...), asPublic...)
	ikm, _ := hkdf.Expand(sha256.New, prkKey, string(keyInfo), 32)
	prk, _ := hkdf.Extract(sha256.New, ikm, salt)
	cek, _ := hkdf.Expand(sha256.New, prk, string(webPushCEKInfo), 16)
	nonce, _ := hkdf.Expand(sha256.New, prk, string(webPushNonceInfo), 12)
	block, _ := aes.NewCipher(cek)
	gcm, _ := cipher.NewGCM(block)
	pt, err := gcm.Open(nil, nonce, ct, nil)
	if err != nil {
		return nil, err
	}
	for i := len(pt) - 1; i >= 0; i-- {
		if pt[i] == 0x02 {
			return pt[:i], nil
		}
		if pt[i] != 0 {
			break
		}
	}
	return nil, errors.New("push: web push record has no delimiter")
}
