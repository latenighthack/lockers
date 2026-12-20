package lockers_test

import (
	"context"
	"strings"
	"testing"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/testkit"
	"github.com/latenighthack/lockers/go/lockerstest"
)

// lockWire drives LockLocker, UnlockLocker and GetLockScope over the real
// ktbuf HTTP wire (testkit.Call), as a connector would.
type lockWire struct {
	t    *testing.T
	base string
	room []byte
}

func wireScope(kind commonv1.LockScopeKind, keyspace int64, locker string) *commonv1.LockScope {
	s := &commonv1.LockScope{Kind: kind, LockerRawValue: []byte(locker)}
	if kind != commonv1.LockScopeKind_LOCK_SCOPE_ROOM {
		s.Keyspace = &commonv1.LockerKeyspace{Value: keyspace}
	}
	return s
}

func signScope(s *commonv1.LockScope) signing.Scope {
	return signing.Scope{Kind: int32(s.Kind), Keyspace: s.GetKeyspace().GetValue(), LockerRaw: s.LockerRawValue}
}

func (w *lockWire) lock(grant *commonv1.LockGrant, parent int64) *roomv1.LockLockerResponse {
	w.t.Helper()
	resp := &roomv1.LockLockerResponse{}
	st, err := testkit.Call(context.Background(), w.base, "room.v1.Room", "LockLocker",
		&roomv1.LockLockerRequest{RoomId: &commonv1.RoomId{RawValue: w.room}, Grant: grant, ParentLockVersion: parent}, resp)
	if err != nil || st != "0" {
		w.t.Fatalf("LockLocker: status %q err %v", st, err)
	}
	return resp
}

// tofu is an unsigned (trust-on-first-use) grant for key at scope.
func tofu(scope *commonv1.LockScope, key testkit.Key) *commonv1.LockGrant {
	return &commonv1.LockGrant{Scope: scope, PublicKey: &commonv1.Secp256R1Key_PublicKey{RawValue: key.Public()}}
}

// delegated is a V2 grant of child at scope signed by parent, which holds
// authority lock version authorityVersion over the scope's incarnation scopeVersion.
func (w *lockWire) delegated(scope *commonv1.LockScope, child, parent testkit.Key, authorityVersion, scopeVersion int64) *commonv1.LockGrant {
	msg := signing.GrantContextV2(w.room, signScope(scope), child.Public(), authorityVersion, scopeVersion)
	return &commonv1.LockGrant{Scope: scope, PublicKey: &commonv1.Secp256R1Key_PublicKey{RawValue: child.Public()},
		ParentSignature: &commonv1.Signature{SigningVersion: 2, Signature: parent.Sign(msg)}, AuthorityVersion: authorityVersion, ScopeVersion: scopeVersion}
}

// unlock sends UnlockLocker and returns the result and the grpc status.
func (w *lockWire) unlock(scope *commonv1.LockScope, sig *commonv1.Signature, parent int64) (*roomv1.UnlockLockerResponse, string) {
	w.t.Helper()
	resp := &roomv1.UnlockLockerResponse{}
	st, err := testkit.Call(context.Background(), w.base, "room.v1.Room", "UnlockLocker",
		&roomv1.UnlockLockerRequest{RoomId: &commonv1.RoomId{RawValue: w.room}, Scope: scope, Signature: sig, ParentLockVersion: parent}, resp)
	if err != nil {
		w.t.Fatal(err)
	}
	return resp, st
}

// unlockV2 signs an unlock the way the connector does: V2 preimage, low-S, with
// the signing key embedded (the Go server verifies a no-op unlock against it).
func (w *lockWire) unlockV2(key testkit.Key, scope *commonv1.LockScope, lockVersion int64) *commonv1.Signature {
	return &commonv1.Signature{SigningVersion: 2, Signature: key.Sign(signing.UnlockContextV2(w.room, signScope(scope), lockVersion)),
		PublicKey: &commonv1.Secp256R1Key_PublicKey{RawValue: key.Public()}}
}

func (w *lockWire) scope(scope *commonv1.LockScope) *roomv1.GetLockScopeResponse {
	w.t.Helper()
	resp := &roomv1.GetLockScopeResponse{}
	st, err := testkit.Call(context.Background(), w.base, "room.v1.Room", "GetLockScope",
		&roomv1.GetLockScopeRequest{RoomId: &commonv1.RoomId{RawValue: w.room}, Scope: scope}, resp)
	if err != nil || st != "0" {
		w.t.Fatalf("GetLockScope: status %q err %v", st, err)
	}
	return resp
}

const (
	scRoom     = commonv1.LockScopeKind_LOCK_SCOPE_ROOM
	scKeyspace = commonv1.LockScopeKind_LOCK_SCOPE_KEYSPACE
	scLocker   = commonv1.LockScopeKind_LOCK_SCOPE_LOCKER
)

// TestUnlockLockerWire matches RoomServiceImpl.unlockLocker /
// LockVerifier.applyUnlock over the wire: stale guards, signature domains,
// idempotence, cascading retirement of descendant locks and incarnation
// counting.
func TestUnlockLockerWire(t *testing.T) {
	srv := lockerstest.Start(t)
	w := &lockWire{t: t, base: srv.URL, room: []byte("unlock-wire-room")}
	k1, k2, k3, stranger := testkit.NewKey(t), testkit.NewKey(t), testkit.NewKey(t), testkit.NewKey(t)
	room, ks7, locker := wireScope(scRoom, 0, ""), wireScope(scKeyspace, 7, ""), wireScope(scLocker, 7, "item")

	// Establish ROOM (TOFU, k1) -> KEYSPACE 7 (k2) -> LOCKER (k3).
	if r := w.lock(tofu(room, k1), 0); r.Result != roomv1.LockLockerResponse_OK || r.LockState.LockVersion != 1 || !r.LockState.Locked {
		t.Fatalf("room lock: %v", r)
	}
	if r := w.lock(w.delegated(ks7, k2, k1, 1, 0), 0); r.Result != roomv1.LockLockerResponse_OK || r.LockState.LockVersion != 1 {
		t.Fatalf("keyspace lock: %v", r)
	}
	if r := w.lock(w.delegated(locker, k3, k2, 1, 0), 0); r.Result != roomv1.LockLockerResponse_OK {
		t.Fatalf("locker lock: %v", r)
	}

	// A signature from a key that does not hold the lock is refused and nothing changes.
	if r, st := w.unlock(room, w.unlockV2(stranger, room, 1), 1); st != "0" || r.Result != roomv1.UnlockLockerResponse_SIGNATURE_INVALID {
		t.Fatalf("stranger: %s %v", st, r)
	}
	// The owner's own signature in its high-S (malleated) form is refused: the Go
	// server accepts low-S only (the Kotlin server accepts both).
	ownerHigh := w.unlockV2(k1, room, 1)
	ownerHigh.Signature = k1.SignHighS(signing.UnlockContextV2(w.room, signScope(room), 1))
	if r, st := w.unlock(room, ownerHigh, 1); st != "0" || r.Result != roomv1.UnlockLockerResponse_SIGNATURE_INVALID {
		t.Fatalf("high-S: %s %v", st, r)
	}
	// V2 binds the lock version: a signature for version 5 does not unlock version 1.
	if r, _ := w.unlock(room, w.unlockV2(k1, room, 5), 1); r.Result != roomv1.UnlockLockerResponse_SIGNATURE_INVALID {
		t.Fatalf("wrong signed version: %v", r)
	}
	// A child key cannot unlock its parent.
	if r, _ := w.unlock(room, w.unlockV2(k2, room, 1), 1); r.Result != roomv1.UnlockLockerResponse_SIGNATURE_INVALID {
		t.Fatalf("child key: %v", r)
	}
	// The optimistic-concurrency guard: a stale parent_lock_version is UPDATE_LOCAL_VERSION.
	if r, _ := w.unlock(room, w.unlockV2(k1, room, 0), 0); r.Result != roomv1.UnlockLockerResponse_UPDATE_LOCAL_VERSION {
		t.Fatalf("stale version: %v", r)
	}
	if got := w.scope(room).ScopeState; !got.Locked || got.LockVersion != 1 {
		t.Fatalf("failed unlocks must not change the lock: %v", got)
	}

	// Unlocking the keyspace retires it (version 2, unlocked) but not its parent.
	if r, st := w.unlock(ks7, w.unlockV2(k2, ks7, 1), 1); st != "0" || r.Result != roomv1.UnlockLockerResponse_OK {
		t.Fatalf("keyspace unlock: %s %v", st, r)
	}
	if got := w.scope(ks7).ScopeState; got.Locked || got.LockVersion != 2 {
		t.Fatalf("retired keyspace incarnation: %v", got)
	}
	if got := w.scope(room).ScopeState; !got.Locked || got.LockVersion != 1 {
		t.Fatalf("parent untouched: %v", got)
	}
	// Re-establish keyspace 7 (version 3), then unlock the ROOM: every locked descendant retires too.
	if r := w.lock(w.delegated(ks7, k2, k1, 1, 2), 2); r.Result != roomv1.LockLockerResponse_OK || r.LockState.LockVersion != 3 {
		t.Fatalf("relock keyspace: %v", r)
	}
	if r, st := w.unlock(room, w.unlockV2(k1, room, 1), 1); st != "0" || r.Result != roomv1.UnlockLockerResponse_OK {
		t.Fatalf("room unlock: %s %v", st, r)
	}
	if got := w.scope(room).ScopeState; got.Locked || got.LockVersion != 2 {
		t.Fatalf("room incarnation: %v", got)
	}
	if got := w.scope(ks7).ScopeState; got.Locked || got.LockVersion != 4 {
		t.Fatalf("a locked descendant retires with its ancestor: %v", got)
	}
	if got := w.scope(locker).ScopeState; got.Locked || got.LockVersion != 2 {
		t.Fatalf("locker descendant: %v", got)
	}

	// Unlocking an unlocked scope at its current incarnation, or a scope never
	// locked, is a verified idempotent OK: the signature must verify against its
	// embedded key over the same V2 preimage. The stale guard still applies first.
	if r, _ := w.unlock(room, w.unlockV2(k1, room, 2), 2); r.Result != roomv1.UnlockLockerResponse_OK {
		t.Fatalf("already unlocked: %v", r)
	}
	never := wireScope(scKeyspace, 99, "")
	if r, _ := w.unlock(never, w.unlockV2(k1, never, 0), 0); r.Result != roomv1.UnlockLockerResponse_OK {
		t.Fatalf("never locked: %v", r)
	}
	noKey := w.unlockV2(k1, never, 0)
	noKey.PublicKey = nil
	forged := w.unlockV2(k1, never, 0)
	forged.PublicKey = &commonv1.Secp256R1Key_PublicKey{RawValue: k2.Public()}
	highS := w.unlockV2(k1, never, 0)
	highS.Signature = k1.SignHighS(signing.UnlockContextV2(w.room, signScope(never), 0))
	for name, sig := range map[string]*commonv1.Signature{
		"already unlocked, signed for another version": w.unlockV2(k1, room, 1),
		"already unlocked, no embedded key":            func() *commonv1.Signature { s := w.unlockV2(k1, room, 2); s.PublicKey = nil; return s }(),
		"never locked, no embedded key":                noKey,
		"never locked, embedded key did not sign":      forged,
		"never locked, high-S":                         highS,
		"never locked, zero signature":                 {SigningVersion: 2, Signature: make([]byte, 64), PublicKey: &commonv1.Secp256R1Key_PublicKey{RawValue: k1.Public()}},
	} {
		version := int64(0)
		target := never
		if strings.HasPrefix(name, "already") {
			version, target = 2, room
		}
		if r, st := w.unlock(target, sig, version); st != "0" || r.Result != roomv1.UnlockLockerResponse_SIGNATURE_INVALID {
			t.Fatalf("%s: %s %v", name, st, r)
		}
	}
	if got := w.scope(room).ScopeState; got.Locked || got.LockVersion != 2 {
		t.Fatalf("no-op unlocks never change the row: %v", got)
	}
	if r, _ := w.unlock(room, w.unlockV2(k1, room, 1), 1); r.Result != roomv1.UnlockLockerResponse_UPDATE_LOCAL_VERSION {
		t.Fatalf("stale against the new incarnation: %v", r)
	}
	// The scope can be locked again at the next incarnation.
	if r := w.lock(tofu(room, k2), 2); r.Result != roomv1.LockLockerResponse_OK || r.LockState.LockVersion != 3 {
		t.Fatalf("relock after unlock: %v", r)
	}
}

// TestUnlockLockerLegacySignatureAndShapes covers the V1 domain (valid only
// for lock version 1) and the request-shape results.
func TestUnlockLockerLegacySignatureAndShapes(t *testing.T) {
	srv := lockerstest.Start(t)
	w := &lockWire{t: t, base: srv.URL, room: []byte("unlock-legacy-room")}
	k := testkit.NewKey(t)
	room := wireScope(scRoom, 0, "")
	v1 := func(version int32) *commonv1.Signature {
		return &commonv1.Signature{SigningVersion: version, Signature: k.Sign(signing.UnlockContext(w.room, signScope(room)))}
	}

	if r := w.lock(tofu(room, k), 0); r.Result != roomv1.LockLockerResponse_OK {
		t.Fatal(r)
	}
	// The V1 domain is accepted at lock version 1 (signing_version 0 or 1).
	if r, _ := w.unlock(room, v1(1), 1); r.Result != roomv1.UnlockLockerResponse_OK {
		t.Fatalf("V1 unlock at version 1: %v", r)
	}
	// After an unlock-relock cycle the lock is at version 3: V1 no longer verifies, V2 does.
	if r := w.lock(tofu(room, k), 2); r.Result != roomv1.LockLockerResponse_OK || r.LockState.LockVersion != 3 {
		t.Fatalf("relock: %v", r)
	}
	if r, _ := w.unlock(room, v1(0), 3); r.Result != roomv1.UnlockLockerResponse_SIGNATURE_INVALID {
		t.Fatalf("V1 signature at version 3: %v", r)
	}
	// A signing version outside 0..2 fails the shape check (INVALID_ARGUMENT).
	if _, st := w.unlock(room, &commonv1.Signature{SigningVersion: 3, Signature: k.Sign([]byte("x"))}, 3); st != "3" {
		t.Fatalf("unknown signing version: status %s", st)
	}
	if r, _ := w.unlock(room, w.unlockV2(k, room, 3), 3); r.Result != roomv1.UnlockLockerResponse_OK {
		t.Fatalf("V2 unlock at version 3: %v", r)
	}

	good := w.unlockV2(k, room, 4)
	// A negative guard version is a validation failure, reported as SIGNATURE_INVALID.
	if r, st := w.unlock(room, good, -1); st != "0" || r.Result != roomv1.UnlockLockerResponse_SIGNATURE_INVALID {
		t.Fatalf("negative version: %s %v", st, r)
	}
	// Missing signature or a malformed one is INVALID_ARGUMENT (3).
	if _, st := w.unlock(room, nil, 4); st != "3" {
		t.Fatalf("missing signature: status %s", st)
	}
	if _, st := w.unlock(room, &commonv1.Signature{SigningVersion: 2, Signature: []byte("short")}, 4); st != "3" {
		t.Fatalf("malformed signature: status %s", st)
	}
	// An invalid scope (a LOCKER scope without a locker id) is INVALID_ARGUMENT too.
	if _, st := w.unlock(wireScope(scLocker, 7, ""), good, 4); st != "3" {
		t.Fatalf("invalid scope: status %s", st)
	}
	// Missing room or scope: UNKNOWN_ERROR with grpc status OK.
	resp := &roomv1.UnlockLockerResponse{}
	if st, err := testkit.Call(context.Background(), w.base, "room.v1.Room", "UnlockLocker",
		&roomv1.UnlockLockerRequest{Scope: room, Signature: good}, resp); err != nil || st != "0" || resp.Result != roomv1.UnlockLockerResponse_UNKNOWN_ERROR {
		t.Fatalf("missing room: %s %v %v", st, resp, err)
	}
	resp = &roomv1.UnlockLockerResponse{}
	if st, err := testkit.Call(context.Background(), w.base, "room.v1.Room", "UnlockLocker",
		&roomv1.UnlockLockerRequest{RoomId: &commonv1.RoomId{RawValue: w.room}, Signature: good}, resp); err != nil || st != "0" || resp.Result != roomv1.UnlockLockerResponse_UNKNOWN_ERROR {
		t.Fatalf("missing scope: %s %v %v", st, resp, err)
	}
}

// TestGetLockScopeWire matches RoomServiceImpl.getLockScope: the scope's
// stored state (including retired incarnations) plus the nearest locked
// ancestor's state, INVALID for a malformed request.
func TestGetLockScopeWire(t *testing.T) {
	srv := lockerstest.Start(t)
	w := &lockWire{t: t, base: srv.URL, room: []byte("scope-wire-room")}
	k1, k2, k3 := testkit.NewKey(t), testkit.NewKey(t), testkit.NewKey(t)
	room, ks7, ks8, locker := wireScope(scRoom, 0, ""), wireScope(scKeyspace, 7, ""), wireScope(scKeyspace, 8, ""), wireScope(scLocker, 7, "item")

	// Nothing locked: both states absent.
	if got := w.scope(ks7); got.Result != roomv1.GetLockScopeResponse_OK || got.ScopeState != nil || got.ParentState != nil {
		t.Fatalf("empty: %v", got)
	}

	w.lock(tofu(room, k1), 0)
	w.lock(w.delegated(ks7, k2, k1, 1, 0), 0)
	w.lock(w.delegated(locker, k3, k2, 1, 0), 0)

	// ROOM: its own state, no parent.
	got := w.scope(room)
	if got.ScopeState == nil || !got.ScopeState.Locked || got.ScopeState.LockVersion != 1 || got.ParentState != nil ||
		string(got.ScopeState.PublicKey.RawValue) != string(k1.Public()) {
		t.Fatalf("room: %v", got)
	}
	// KEYSPACE: own state and the ROOM lock as parent.
	got = w.scope(ks7)
	if got.ScopeState == nil || string(got.ScopeState.PublicKey.RawValue) != string(k2.Public()) ||
		got.ParentState == nil || string(got.ParentState.PublicKey.RawValue) != string(k1.Public()) || got.ParentState.LockVersion != 1 {
		t.Fatalf("keyspace: %v", got)
	}
	// A keyspace with no lock of its own still reports the room as its parent.
	if got = w.scope(ks8); got.ScopeState != nil || got.ParentState == nil || got.ParentState.LockVersion != 1 {
		t.Fatalf("unlocked keyspace: %v", got)
	}
	// LOCKER: the nearest locked ancestor is the keyspace, not the room.
	got = w.scope(locker)
	if got.ScopeState == nil || string(got.ScopeState.PublicKey.RawValue) != string(k3.Public()) ||
		got.ParentState == nil || string(got.ParentState.PublicKey.RawValue) != string(k2.Public()) {
		t.Fatalf("locker: %v", got)
	}
	// Once the keyspace is unlocked the locker's parent falls back to the room,
	// and the keyspace reports its retired incarnation (unlocked, version 2).
	if r, _ := w.unlock(ks7, w.unlockV2(k2, ks7, 1), 1); r.Result != roomv1.UnlockLockerResponse_OK {
		t.Fatal(r)
	}
	if got = w.scope(locker); got.ParentState == nil || string(got.ParentState.PublicKey.RawValue) != string(k1.Public()) {
		t.Fatalf("locker after keyspace unlock: %v", got)
	}
	if got = w.scope(ks7); got.ScopeState == nil || got.ScopeState.Locked || got.ScopeState.LockVersion != 2 {
		t.Fatalf("retired keyspace: %v", got)
	}

	// Malformed requests answer INVALID with grpc status OK.
	for name, req := range map[string]*roomv1.GetLockScopeRequest{
		"missing room":                     {Scope: room},
		"missing scope":                    {RoomId: &commonv1.RoomId{RawValue: w.room}},
		"locker scope without a locker id": {RoomId: &commonv1.RoomId{RawValue: w.room}, Scope: wireScope(scLocker, 7, "")},
		"room scope with a keyspace":       {RoomId: &commonv1.RoomId{RawValue: w.room}, Scope: &commonv1.LockScope{Kind: scRoom, Keyspace: &commonv1.LockerKeyspace{Value: 3}}},
		"keyspace scope with a locker id":  {RoomId: &commonv1.RoomId{RawValue: w.room}, Scope: &commonv1.LockScope{Kind: scKeyspace, LockerRawValue: []byte("x")}},
		"unknown scope kind":               {RoomId: &commonv1.RoomId{RawValue: w.room}, Scope: &commonv1.LockScope{Kind: 9}},
	} {
		resp := &roomv1.GetLockScopeResponse{}
		if st, err := testkit.Call(context.Background(), w.base, "room.v1.Room", "GetLockScope", req, resp); err != nil || st != "0" ||
			resp.Result != roomv1.GetLockScopeResponse_INVALID || resp.ScopeState != nil {
			t.Errorf("%s: status %s result %v err %v", name, st, resp.Result, err)
		}
	}
	// An over-long room identity is INVALID_ARGUMENT (validateRead).
	big := make([]byte, 4096)
	if st, _ := testkit.Call(context.Background(), w.base, "room.v1.Room", "GetLockScope",
		&roomv1.GetLockScopeRequest{RoomId: &commonv1.RoomId{RawValue: big}, Scope: room}, &roomv1.GetLockScopeResponse{}); st != "3" {
		t.Errorf("oversized room id: status %s", st)
	}
}
