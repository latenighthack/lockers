package signing

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"strings"
	"testing"
)

type testKey struct {
	priv *ecdsa.PrivateKey
	pub  []byte
}

func newTestKey(t *testing.T) testKey {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ecdh, err := priv.PublicKey.ECDH()
	if err != nil {
		t.Fatal(err)
	}
	u := ecdh.Bytes() // 04 ‖ x ‖ y
	pub := append([]byte{2 | u[64]&1}, u[1:33]...)
	return testKey{priv, pub}
}

// sign produces the wire form clients send: raw 64-byte r‖s.
func (k testKey) sign(t *testing.T, message []byte) []byte {
	t.Helper()
	digest := sha256.Sum256(message)
	r, s, err := ecdsa.Sign(rand.Reader, k.priv, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	out := make([]byte, 64)
	r.FillBytes(out[:32])
	s.FillBytes(out[32:])
	return out
}

func TestVerifyP256RawOnly(t *testing.T) {
	k, other := newTestKey(t), newTestKey(t)
	msg := []byte("lockers")
	sig := k.sign(t, msg)
	if !VerifyP256(k.pub, msg, sig) {
		t.Fatal("raw signature must verify")
	}
	if VerifyP256(other.pub, msg, sig) || VerifyP256(k.pub, []byte("lockerz"), sig) {
		t.Fatal("wrong key or message must fail")
	}
	digest := sha256.Sum256(msg)
	der, err := ecdsa.SignASN1(rand.Reader, k.priv, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	if VerifyP256(k.pub, msg, der) {
		t.Fatal("DER signatures are not accepted")
	}
	if !ValidPublicKey(k.pub) || ValidPublicKey(k.pub[:32]) {
		t.Fatal("public key validation")
	}
}

func TestVerifyWriteBindsNotificationAndIncarnation(t *testing.T) {
	k := newTestKey(t)
	room, locker, hash := []byte{1}, LockerID{Raw: []byte{2}}, ContentHash([]byte("x"))
	lock := &Lock{Version: 1, State: LockState{Locked: true, HasPublicKey: true, PublicKey: k.pub}}
	n, err := ParseNotification([]byte{0x0a, 0x03, 0x0a, 0x01, 'a'})
	if err != nil {
		t.Fatal(err)
	}
	v2 := NewSignature(k.sign(t, WriteContextV2(room, locker, 0, 1, hash, n.Encoded)), 2, nil, false)
	if got := VerifyWrite(lock, room, locker, 0, hash, v2, n); got != WriteOK {
		t.Fatalf("v2: %v", got)
	}
	if got := VerifyWrite(lock, room, locker, 0, hash, v2, nil); got != WriteInvalid {
		t.Fatalf("v2 without notification: %v", got)
	}
	v1 := NewSignature(k.sign(t, WriteContext(room, locker, 0, hash)), 1, nil, false)
	empty, _ := ParseNotification(nil)
	if got := VerifyWrite(lock, room, locker, 0, hash, v1, empty); got != WriteInvalid {
		t.Fatalf("v1 with empty notification: %v", got)
	}
	if got := VerifyWrite(lock, room, locker, 0, hash, v1, nil); got != WriteOK {
		t.Fatalf("v1: %v", got)
	}
	lock.Version = 2
	if got := VerifyWrite(lock, room, locker, 0, hash, v1, nil); got != WriteInvalid {
		t.Fatalf("v1 at incarnation 2: %v", got)
	}
	if got := VerifyWrite(lock, room, locker, 0, hash, NewSignature(nil, 2, nil, false), nil); got != WriteRequired {
		t.Fatalf("empty signature: %v", got)
	}
}

func TestNotificationAndSharedKeyValidation(t *testing.T) {
	title := strings.Repeat("é", 257) // 514 UTF-8 bytes
	wire := append([]byte{0x0a, 0x85, 0x04, 0x0a, 0x82, 0x04}, title...)
	n, err := ParseNotification(wire)
	if err != nil {
		t.Fatal(err)
	}
	if n.TitleBytes != 514 || ValidNotification(n) {
		t.Fatalf("title bytes %d must exceed the 512-byte limit", n.TitleBytes)
	}
	if _, err := ParseNotification([]byte{0x0a, 0x03, 0x0a, 0x01, 0xff}); err == nil {
		t.Fatal("invalid UTF-8 must be rejected")
	}
	ok, _ := ParseSharedKey([]byte{0x0a, 0x03, 0x0a, 0x01, 0x02, 0x12, 0x01, 0x03})
	noID, _ := ParseSharedKey([]byte{0x12, 0x01, 0x03})
	if !ValidSharedKeys([]SharedKey{ok}) || ValidSharedKeys([]SharedKey{ok, noID}) {
		t.Fatal("shared key validation")
	}
}

type failingStore struct{ *memProofStore }

var errStore = errors.New("store down")

func (failingStore) ProofUsed(context.Context, [32]byte) (bool, error) { return false, errStore }

func TestAuthorizeUsesInjectedClockAndPropagatesStoreErrors(t *testing.T) {
	k := newTestKey(t)
	sid := NewSessionID([]byte{7})
	now := int64(1_000_000)
	request := []byte{1, 2}
	nonce := make([]byte, 32)
	digest := sha256.Sum256(request)
	sig := k.sign(t, SessionContext(OpSnapshot, sid.Raw, digest[:], now, nonce))
	proof := &SessionProof{IssuedAtMs: now, Nonce: nonce, Signature: NewSignature(sig, 2, nil, false), EncodedSize: 100}
	req := ProofRequest{Operation: OpSnapshot, SessionID: sid, Proof: proof, EncodedRequest: request}
	newStore := func() *memProofStore {
		return &memProofStore{sessions: map[string][]byte{string(sid.Raw): k.pub}, revoked: map[string][]byte{}, used: map[[32]byte]usedProof{}}
	}

	if d, err := Authorize(context.Background(), newStore(), req, now+ProofWindowMs+1, DefaultProofLimits); err != nil || d.Accepted {
		t.Fatalf("stale proof accepted: %+v %v", d, err)
	}
	store := newStore()
	d, err := Authorize(context.Background(), store, req, now+ProofWindowMs, DefaultProofLimits)
	if err != nil || !d.Accepted || d.ExpiresAt != now+65_000 || d.Identity != ProofIdentity(sid, nonce) {
		t.Fatalf("fresh proof: %+v %v", d, err)
	}
	if d, _ := Authorize(context.Background(), store, req, now, DefaultProofLimits); d.Accepted {
		t.Fatal("replay accepted")
	}
	if _, err := Authorize(context.Background(), failingStore{newStore()}, req, now, DefaultProofLimits); !errors.Is(err, errStore) {
		t.Fatalf("store error not propagated: %v", err)
	}
	if d, _ := Authorize(context.Background(), newStore(), ProofRequest{Operation: OpSnapshot, SessionID: sid}, now, DefaultProofLimits); d.Accepted {
		t.Fatal("missing proof accepted")
	}
}
