package signing

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math/big"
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
	out = NormalizeLowS(out)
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

func TestLowSOnly(t *testing.T) {
	k := newTestKey(t)
	msg := []byte("lockers")
	n := elliptic.P256().Params().N
	half := new(big.Int).Rsh(n, 1)
	for i := 0; i < 32; i++ {
		sig := k.sign(t, msg) // normalised
		if !IsLowS(sig) || !VerifyP256(k.pub, msg, sig) {
			t.Fatal("a low-S signature must verify")
		}
		high := append([]byte(nil), sig...)
		s := new(big.Int).SetBytes(high[32:])
		new(big.Int).Sub(n, s).FillBytes(high[32:])
		if IsLowS(high) || VerifyP256(k.pub, msg, high) {
			t.Fatal("the high-S twin must be rejected")
		}
		if got := NormalizeLowS(high); !bytes.Equal(got, sig) {
			t.Fatalf("normalise high-S: got %x want %x", got, sig)
		}
		if got := NormalizeLowS(sig); !bytes.Equal(got, sig) {
			t.Fatal("normalising a low-S signature is the identity")
		}
	}
	edge := make([]byte, 64)
	edge[0] = 1
	half.FillBytes(edge[32:])
	if !IsLowS(edge) {
		t.Fatal("s = n/2 is low-S")
	}
	new(big.Int).Add(half, big.NewInt(1)).FillBytes(edge[32:])
	if IsLowS(edge) {
		t.Fatal("s = n/2 + 1 is high-S")
	}
	if got := NormalizeLowS(edge); new(big.Int).SetBytes(got[32:]).Cmp(half) != 0 {
		t.Fatal("n - (n/2 + 1) = n/2")
	}
	n.FillBytes(edge[32:])
	if got := NormalizeLowS(edge); !bytes.Equal(got, edge) {
		t.Fatal("s >= n is left alone")
	}
	if IsLowS(edge[:63]) || len(NormalizeLowS(edge[:63])) != 63 {
		t.Fatal("other lengths are not low-S and are returned unchanged")
	}
}

func TestWatchChallengeContext(t *testing.T) {
	got := hex.EncodeToString(WatchChallengeContext([]byte{1, 2}, []byte{9, 9, 9}))
	want := "000000000000001a6c6f636b6572732f77617463682d6368616c6c656e67652f7631" +
		"000000000000000201020000000000000003090909"
	if got != want {
		t.Fatalf("got %s want %s", got, want)
	}
	k := newTestKey(t)
	sid, material := []byte("session"), bytes.Repeat([]byte{7}, 32)
	prefixed := &Signature{Bytes: k.sign(t, WatchChallengeContext(sid, material))}
	raw := &Signature{Bytes: k.sign(t, material)}
	if !VerifySequenceSignature(k.pub, sid, material, prefixed) {
		t.Fatal("a prefixed challenge signature must verify")
	}
	if VerifySequenceSignature(k.pub, sid, material, raw) {
		t.Fatal("a raw-signed challenge must be rejected")
	}
	if VerifySequenceSignature(k.pub, []byte("other"), material, prefixed) {
		t.Fatal("the challenge is bound to the session id")
	}
	if !VerifyRawSequenceSignature(k.pub, material, raw) || VerifyRawSequenceSignature(k.pub, material, prefixed) {
		t.Fatal("raw (Kotlin) verification")
	}
}

func TestUnlockVerifiesSignatureWhenNothingToUnlock(t *testing.T) {
	ctx := context.Background()
	owner, other := newTestKey(t), newTestKey(t)
	room := []byte("room")
	ks := &Scope{Kind: ScopeKeyspace, Keyspace: 3}
	sigFor := func(k testKey, version int32, lockVersion int64, embed bool) *Signature {
		msg := UnlockContextV2(room, *ks, lockVersion)
		if version < 2 {
			msg = UnlockContext(room, *ks)
		}
		s := &Signature{Bytes: k.sign(t, msg), Version: version}
		if embed {
			s.HasPublicKey, s.PublicKey = true, k.pub
		}
		return s
	}
	high := func(s *Signature) *Signature {
		c := *s
		c.Bytes = append([]byte(nil), s.Bytes...)
		n := elliptic.P256().Params().N
		new(big.Int).Sub(n, new(big.Int).SetBytes(c.Bytes[32:])).FillBytes(c.Bytes[32:])
		return &c
	}
	check := func(name string, v *LockVerifier, sig *Signature, version int64, want UnlockOutcome) {
		t.Helper()
		got, err := v.ApplyUnlock(ctx, room, ks, sig, version)
		if err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("%s: got %s want %s", name, got, want)
		}
	}

	// A scope with no row.
	missing := &LockVerifier{Store: &memLockStore{rows: map[string]Lock{}}}
	check("missing, unsigned", missing, nil, 0, UnlockSignatureInvalid)
	check("missing, empty signature", missing, &Signature{Version: 2, HasPublicKey: true, PublicKey: owner.pub}, 0, UnlockSignatureInvalid)
	check("missing, no embedded key", missing, sigFor(owner, 2, 0, false), 0, UnlockSignatureInvalid)
	check("missing, v2 signed", missing, sigFor(owner, 2, 0, true), 0, UnlockOK)
	check("missing, v1 signed", missing, sigFor(owner, 1, 0, true), 0, UnlockOK)
	check("missing, signed for another version", missing, sigFor(owner, 2, 1, true), 0, UnlockSignatureInvalid)
	check("missing, high-S", missing, high(sigFor(owner, 2, 0, true)), 0, UnlockSignatureInvalid)
	check("missing, unknown signing version", missing, &Signature{Bytes: sigFor(owner, 2, 0, true).Bytes, Version: 3, HasPublicKey: true, PublicKey: owner.pub}, 0, UnlockSignatureInvalid)
	wrongKey := sigFor(owner, 2, 0, true)
	wrongKey.PublicKey = other.pub
	check("missing, embedded key did not sign", missing, wrongKey, 0, UnlockSignatureInvalid)

	// Lock, unlock, then unlock again at the retired (unlocked) incarnation.
	store := &memLockStore{rows: map[string]Lock{}}
	v := &LockVerifier{Store: store}
	if out, err := v.ApplyLock(ctx, room, LockGrant{Scope: ks, HasPublicKey: true, PublicKey: owner.pub}, 0); err != nil || out.Result != LockOK {
		t.Fatalf("lock: %v %v", out.Result, err)
	}
	check("locked, high-S", v, high(sigFor(owner, 2, 1, true)), 1, UnlockSignatureInvalid)
	check("locked, wrong key", v, sigFor(other, 2, 1, true), 1, UnlockSignatureInvalid)
	check("locked, owner", v, sigFor(owner, 2, 1, true), 1, UnlockOK)
	check("retry of the same unlock is stale", v, sigFor(owner, 2, 1, true), 1, UnlockStale)
	check("unlocked, unsigned", v, nil, 2, UnlockSignatureInvalid)
	check("unlocked, signed by the former owner", v, sigFor(owner, 2, 2, true), 2, UnlockOK)
	check("unlocked, signed by any key", v, sigFor(other, 2, 2, true), 2, UnlockOK)
	check("unlocked, invalid signature", v, &Signature{Bytes: make([]byte, 64), Version: 2, HasPublicKey: true, PublicKey: owner.pub}, 2, UnlockSignatureInvalid)
	if l, _ := store.GetLock(ctx, room, int64(ScopeKeyspace), 3, []byte{}); l == nil || l.Version != 2 || l.State.Locked {
		t.Fatalf("no-op unlocks must not change the row: %+v", l)
	}
}
