package signing

import (
	"context"
	"crypto/sha256"
	"errors"
	"math"
)

// LockGrant is common.v1.LockGrant. HasPublicKey reports whether public_key was present.
type LockGrant struct {
	Scope            *Scope
	PublicKey        []byte
	HasPublicKey     bool
	ParentSignature  *Signature
	AuthorityVersion int64
	ScopeVersion     int64
}

// LockState is common.v1.LockState (the value stored per scope).
type LockState struct {
	Locked       bool
	Scope        *Scope
	HasPublicKey bool
	PublicKey    []byte
	Chain        []LockGrant
	RatchetKeys  []SharedKey
	LockVersion  int64
}

// Lock is one storage.v1.ServerLock row: the authority incarnation of one scope. Rows
// are never deleted; unlocking retires the row into a new, unlocked incarnation.
type Lock struct {
	Kind      int64
	Keyspace  int64
	LockerRaw []byte
	Version   int64
	State     LockState
}

// LockStore is the persistence LockVerifier needs. Every LockVerifier call must run
// inside one transaction that serializes the room hierarchy (Kotlin LockStore.atomic);
// that transaction is the caller's responsibility.
type LockStore interface {
	GetLock(ctx context.Context, room []byte, kind, keyspace int64, lockerRaw []byte) (*Lock, error)
	AllLocksInRoom(ctx context.Context, room []byte) ([]Lock, error)
	SaveLock(ctx context.Context, room []byte, lock Lock) error
}

// LockVerifier ports server LockVerifier: effective-lock resolution, write-signature
// verification, delegation / TOFU / public-keyed-room authorization at lock
// establishment, unlock and key ratcheting.
type LockVerifier struct{ Store LockStore }

// WriteVerdict is LockVerifier.WriteVerdict.
type WriteVerdict int

const (
	WriteOK WriteVerdict = iota
	WriteRequired
	WriteInvalid
)

func (v WriteVerdict) String() string { return [...]string{"OK", "REQUIRED", "INVALID"}[v] }

// LockOutcome is LockVerifier.LockOutcome; State is set for LockOK and LockStale.
type LockOutcome struct {
	Result LockResult
	State  LockState
}

type LockResult int

const (
	LockOK LockResult = iota
	LockStale
	LockNotAuthorized
)

func (r LockResult) String() string { return [...]string{"Ok", "Stale", "NotAuthorized"}[r] }

type UnlockOutcome int

const (
	UnlockOK UnlockOutcome = iota
	UnlockStale
	UnlockSignatureInvalid
)

func (o UnlockOutcome) String() string { return [...]string{"Ok", "Stale", "SignatureInvalid"}[o] }

// RatchetOutcome is LockVerifier.RatchetOutcome; State is set when OK.
type RatchetOutcome struct {
	OK    bool
	State LockState
}

// Ratchet is room.v1.PostLockerChangeRequest.Ratchet. NewPublicKey nil means absent.
type Ratchet struct {
	NewPublicKey  []byte
	NewSharedKeys []SharedKey
	Signature     *Signature
}

func normalizedScope(s Scope) (kind, keyspace int64, locker []byte) {
	kind = int64(s.Kind)
	if kind != int64(ScopeRoom) {
		keyspace = s.Keyspace
	}
	if kind == int64(ScopeLocker) {
		locker = s.LockerRaw
	} else {
		locker = []byte{}
	}
	return
}

func active(l *Lock) *Lock {
	if l != nil && l.State.Locked {
		return l
	}
	return nil
}

// ContentHash is LockVerifier.contentHash: SHA-256 of the enclosure's inner payload.
func ContentHash(innerPayload []byte) []byte {
	h := sha256.Sum256(innerPayload)
	return h[:]
}

// RoomHasLocks reports whether any scope in the room is currently locked.
func (v *LockVerifier) RoomHasLocks(ctx context.Context, room []byte) (bool, error) {
	locks, err := v.Store.AllLocksInRoom(ctx, room)
	if err != nil {
		return false, err
	}
	for _, l := range locks {
		if l.State.Locked {
			return true, nil
		}
	}
	return false, nil
}

// ScopeState returns the stored state of exactly scope (locked or not), or nil.
func (v *LockVerifier) ScopeState(ctx context.Context, room []byte, scope Scope) (*LockState, error) {
	kind, keyspace, locker := normalizedScope(scope)
	l, err := v.Store.GetLock(ctx, room, kind, keyspace, locker)
	if err != nil || l == nil {
		return nil, err
	}
	return &l.State, nil
}

// ResolveEffective returns the most specific active lock covering a write to
// (keyspace, lockerRaw): LOCKER over KEYSPACE over ROOM, or nil when open.
func (v *LockVerifier) ResolveEffective(ctx context.Context, room []byte, keyspace int64, lockerRaw []byte) (*Lock, error) {
	for _, q := range []struct {
		kind, keyspace int64
		locker         []byte
	}{{int64(ScopeLocker), keyspace, lockerRaw}, {int64(ScopeKeyspace), keyspace, []byte{}}, {int64(ScopeRoom), 0, []byte{}}} {
		l, err := v.Store.GetLock(ctx, room, q.kind, q.keyspace, q.locker)
		if err != nil {
			return nil, err
		}
		if a := active(l); a != nil {
			return a, nil
		}
	}
	return nil, nil
}

func (v *LockVerifier) resolveParent(ctx context.Context, room []byte, kind, keyspace int64) (*Lock, error) {
	switch kind {
	case int64(ScopeLocker):
		l, err := v.Store.GetLock(ctx, room, int64(ScopeKeyspace), keyspace, []byte{})
		if err != nil {
			return nil, err
		}
		if a := active(l); a != nil {
			return a, nil
		}
		fallthrough
	case int64(ScopeKeyspace):
		l, err := v.Store.GetLock(ctx, room, int64(ScopeRoom), 0, []byte{})
		if err != nil {
			return nil, err
		}
		return active(l), nil
	}
	return nil, nil
}

// VerifyWrite is LockVerifier.verifyWrite. lock is the effective lock; notification is
// nil when the request carries none (a present-but-empty Notification is non-nil).
func VerifyWrite(lock *Lock, room []byte, locker LockerID, parentVersion int64, contentHash []byte,
	sig *Signature, notification *Notification) WriteVerdict {
	if !lock.State.HasPublicKey {
		return WriteInvalid
	}
	if sig == nil || len(sig.Bytes) == 0 {
		return WriteRequired
	}
	var ctx []byte
	switch sig.Version {
	case 0, 1:
		if lock.Version != 1 || notification != nil {
			return WriteInvalid
		}
		ctx = WriteContext(room, locker, parentVersion, contentHash)
	case 2:
		var encoded []byte
		if notification != nil {
			encoded = notification.Encoded
		}
		ctx = WriteContextV2(room, locker, parentVersion, lock.Version, contentHash, encoded)
	default:
		return WriteInvalid
	}
	if VerifyP256(lock.State.PublicKey, ctx, sig.Bytes) {
		return WriteOK
	}
	return WriteInvalid
}

// ApplyLock is LockVerifier.applyLock (establishment only; rotation is a ratchet).
func (v *LockVerifier) ApplyLock(ctx context.Context, room []byte, grant LockGrant, parentLockVersion int64) (LockOutcome, error) {
	notAuthorized := LockOutcome{Result: LockNotAuthorized}
	if !ValidRoom(room) || !ValidScope(grant.Scope) || !grant.HasPublicKey || !ValidPublicKey(grant.PublicKey) ||
		parentLockVersion < 0 || grant.AuthorityVersion < 0 || grant.ScopeVersion < 0 {
		return notAuthorized, nil
	}
	scope := *grant.Scope
	kind, keyspace, locker := normalizedScope(scope)

	existing, err := v.Store.GetLock(ctx, room, kind, keyspace, locker)
	if err != nil {
		return LockOutcome{}, err
	}
	if existing != nil && existing.State.Locked {
		return LockOutcome{Result: LockStale, State: existing.State}, nil
	}
	var scopeVersion int64
	if existing != nil {
		scopeVersion = existing.Version
	}
	if parentLockVersion != scopeVersion || scopeVersion == math.MaxInt64 {
		state := LockState{Scope: &scope}
		if existing != nil {
			state = existing.State
		}
		return LockOutcome{Result: LockStale, State: state}, nil
	}

	roomKey := RoomAuthorityKey(room) // ValidRoom already proved it decodes when present
	parent, err := v.resolveParent(ctx, room, kind, keyspace)
	if err != nil {
		return LockOutcome{}, err
	}
	var parentKey []byte
	var authorityVersion int64
	if parent != nil {
		if parent.State.HasPublicKey {
			parentKey = parent.State.PublicKey
		}
		authorityVersion = parent.State.LockVersion
	}
	var sig []byte
	var sigVersion int32
	if grant.ParentSignature != nil {
		sig, sigVersion = grant.ParentSignature.Bytes, grant.ParentSignature.Version
	}
	signed := len(sig) > 0

	var message []byte
	if grant.ParentSignature != nil && sigVersion == 2 {
		if grant.AuthorityVersion != authorityVersion || grant.ScopeVersion != scopeVersion {
			return notAuthorized, nil
		}
		message = GrantContextV2(room, scope, grant.PublicKey, authorityVersion, scopeVersion)
	} else {
		if signed && (scopeVersion != 0 || authorityVersion > 1 || grant.AuthorityVersion != 0 || grant.ScopeVersion != 0 ||
			(sigVersion != 0 && sigVersion != 1)) {
			return notAuthorized, nil
		}
		message = GrantContext(room, scope, grant.PublicKey)
	}

	var chain []LockGrant
	switch {
	case signed && parent != nil && parent.State.HasPublicKey:
		if !VerifyP256(parentKey, message, sig) {
			return notAuthorized, nil
		}
		chain = append(append([]LockGrant{}, parent.State.Chain...), grant)
	case signed && roomKey != nil && VerifyP256(roomKey, message, sig):
		chain = []LockGrant{grant}
	case signed:
		return notAuthorized, nil
	default:
		// Unsigned establishment is possible only in an unclaimed hierarchy.
		if roomKey != nil || parent != nil {
			return notAuthorized, nil
		}
		chain = []LockGrant{grant}
	}

	newVersion := scopeVersion + 1
	state := LockState{Locked: true, Scope: &scope, HasPublicKey: true, PublicKey: grant.PublicKey, Chain: chain,
		RatchetKeys: []SharedKey{}, LockVersion: newVersion}
	if err := v.Store.SaveLock(ctx, room, Lock{Kind: kind, Keyspace: keyspace, LockerRaw: locker, Version: newVersion, State: state}); err != nil {
		return LockOutcome{}, err
	}
	return LockOutcome{Result: LockOK, State: state}, nil
}

// ApplyUnlock is LockVerifier.applyUnlock. Unlocking retires the scope and every locked
// descendant into new, unlocked incarnations.
//
// Unlike Kotlin, a signature is verified even when there is nothing to unlock (the scope
// has no row, or its row is already unlocked at parentLockVersion): see
// verifyNoopUnlock. Such a request answers UnlockOK (a verified idempotent success)
// only when the signature verifies, and UnlockSignatureInvalid otherwise.
func (v *LockVerifier) ApplyUnlock(ctx context.Context, room []byte, scope *Scope, sig *Signature, parentLockVersion int64) (UnlockOutcome, error) {
	if !ValidRoom(room) || !ValidScope(scope) || parentLockVersion < 0 {
		return UnlockSignatureInvalid, nil
	}
	kind, keyspace, locker := normalizedScope(*scope)
	existing, err := v.Store.GetLock(ctx, room, kind, keyspace, locker)
	if err != nil {
		return 0, err
	}
	if existing == nil {
		return verifyNoopUnlock(room, *scope, sig, parentLockVersion), nil
	}
	if existing.Version != parentLockVersion {
		return UnlockStale, nil
	}
	if !existing.State.Locked {
		return verifyNoopUnlock(room, *scope, sig, parentLockVersion), nil
	}
	if existing.Version == math.MaxInt64 {
		return UnlockStale, nil
	}
	if !existing.State.HasPublicKey {
		return UnlockSignatureInvalid, nil
	}
	var message []byte
	if sig == nil {
		return UnlockSignatureInvalid, nil
	}
	switch sig.Version {
	case 0, 1:
		if existing.Version != 1 {
			return UnlockSignatureInvalid, nil
		}
		message = UnlockContext(room, *scope)
	case 2:
		message = UnlockContextV2(room, *scope, parentLockVersion)
	default:
		return UnlockSignatureInvalid, nil
	}
	if len(sig.Bytes) == 0 || !VerifyP256(existing.State.PublicKey, message, sig.Bytes) {
		return UnlockSignatureInvalid, nil
	}

	if err := v.retire(ctx, room, *existing); err != nil {
		return 0, err
	}
	locks, err := v.Store.AllLocksInRoom(ctx, room)
	if err != nil {
		return 0, err
	}
	for _, child := range locks {
		descendant := child.Kind < kind && (kind == int64(ScopeRoom) || child.Keyspace == keyspace)
		if descendant && child.State.Locked {
			if err := v.retire(ctx, room, child); err != nil {
				return 0, err
			}
		}
	}
	return UnlockOK, nil
}

// verifyNoopUnlock checks the signature of an unlock that has nothing to retire. No lock
// key exists for the scope (it was never locked, or retiring it cleared the key), so
// the signature is verified against the public key the Signature itself carries, over
// the same preimage a real unlock signs: UnlockContextV2(room, scope,
// parentLockVersion) for version 2, UnlockContext(room, scope) for versions 0 and 1.
// This proves the caller holds a key and signed this exact (room, scope, version)
// unlock; it does not prove the caller ever held the scope's authority, which is fine
// because nothing changes. A missing or empty signature, a missing embedded key, an
// unknown signing version or a signature that does not verify (including high-S)
// answers UnlockSignatureInvalid.
func verifyNoopUnlock(room []byte, scope Scope, sig *Signature, parentLockVersion int64) UnlockOutcome {
	if sig == nil || len(sig.Bytes) == 0 || !sig.HasPublicKey || !ValidPublicKey(sig.PublicKey) {
		return UnlockSignatureInvalid
	}
	var message []byte
	switch sig.Version {
	case 0, 1:
		message = UnlockContext(room, scope)
	case 2:
		message = UnlockContextV2(room, scope, parentLockVersion)
	default:
		return UnlockSignatureInvalid
	}
	if !VerifyP256(sig.PublicKey, message, sig.Bytes) {
		return UnlockSignatureInvalid
	}
	return UnlockOK
}

// ErrIncarnationExhausted mirrors Kotlin's check() in retire: an unlock that would
// overflow a (descendant) lock's version fails the whole operation, so the caller's
// transaction must roll back.
var ErrIncarnationExhausted = errors.New("signing: authority incarnation exhausted")

func (v *LockVerifier) retire(ctx context.Context, room []byte, lock Lock) error {
	if lock.Version >= math.MaxInt64 {
		return ErrIncarnationExhausted
	}
	version := lock.Version + 1
	lock.Version = version
	lock.State = LockState{Scope: lock.State.Scope, LockVersion: version}
	return v.Store.SaveLock(ctx, room, lock)
}

// ApplyRatchet is LockVerifier.applyRatchet: rotate the effective lock's key, signed by
// the current (old) key. lock is the effective lock observed by the caller; the ratchet
// is refused if the stored row has since changed.
func (v *LockVerifier) ApplyRatchet(ctx context.Context, lock *Lock, room []byte, locker LockerID, parentVersion int64, ratchet Ratchet) (RatchetOutcome, error) {
	current, err := v.Store.GetLock(ctx, room, lock.Kind, lock.Keyspace, lock.LockerRaw)
	if err != nil {
		return RatchetOutcome{}, err
	}
	if current == nil || current.Version != lock.Version || !equalLockState(current.State, lock.State) {
		return RatchetOutcome{}, nil
	}
	if !ValidRoom(room) || !ValidIdentity(locker.Raw) || parentVersion < 0 ||
		!ValidPublicKey(ratchet.NewPublicKey) || !ValidSharedKeys(ratchet.NewSharedKeys) {
		return RatchetOutcome{}, nil
	}
	state := current.State
	if !state.HasPublicKey {
		return RatchetOutcome{}, nil
	}
	sig := ratchet.Signature
	if sig == nil || len(sig.Bytes) == 0 {
		return RatchetOutcome{}, nil
	}
	if current.Version == math.MaxInt64 {
		return RatchetOutcome{}, nil
	}
	var message []byte
	switch sig.Version {
	case 0, 1:
		if current.Version != 1 || len(ratchet.NewSharedKeys) != 0 {
			return RatchetOutcome{}, nil
		}
		message = RatchetContext(room, locker, parentVersion, ratchet.NewPublicKey)
	case 2:
		encoded := make([][]byte, len(ratchet.NewSharedKeys))
		for i, k := range ratchet.NewSharedKeys {
			encoded[i] = k.Encoded
		}
		message = RatchetContextV2(room, locker, parentVersion, current.Version, ratchet.NewPublicKey, encoded)
	default:
		return RatchetOutcome{}, nil
	}
	if !VerifyP256(state.PublicKey, message, sig.Bytes) {
		return RatchetOutcome{}, nil
	}
	state.HasPublicKey, state.PublicKey = true, ratchet.NewPublicKey
	state.RatchetKeys = ratchet.NewSharedKeys
	state.LockVersion++
	next := *current
	next.State, next.Version = state, current.Version+1
	if err := v.Store.SaveLock(ctx, room, next); err != nil {
		return RatchetOutcome{}, err
	}
	return RatchetOutcome{OK: true, State: state}, nil
}

func equalScope(a, b *Scope) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Kind == b.Kind && a.Keyspace == b.Keyspace && equalBytes(a.LockerRaw, b.LockerRaw)
}

func equalSig(a, b *Signature) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Version == b.Version && equalBytes(a.Bytes, b.Bytes) && a.HasPublicKey == b.HasPublicKey && equalBytes(a.PublicKey, b.PublicKey)
}

// equalLockState stands in for Kotlin's comparison of the stored LockState bytes.
func equalLockState(a, b LockState) bool {
	if a.Locked != b.Locked || !equalScope(a.Scope, b.Scope) || a.HasPublicKey != b.HasPublicKey ||
		!equalBytes(a.PublicKey, b.PublicKey) || a.LockVersion != b.LockVersion ||
		len(a.Chain) != len(b.Chain) || len(a.RatchetKeys) != len(b.RatchetKeys) {
		return false
	}
	for i := range a.Chain {
		x, y := a.Chain[i], b.Chain[i]
		if !equalScope(x.Scope, y.Scope) || x.HasPublicKey != y.HasPublicKey || !equalBytes(x.PublicKey, y.PublicKey) ||
			!equalSig(x.ParentSignature, y.ParentSignature) || x.AuthorityVersion != y.AuthorityVersion || x.ScopeVersion != y.ScopeVersion {
			return false
		}
	}
	for i := range a.RatchetKeys {
		if !equalBytes(a.RatchetKeys[i].Encoded, b.RatchetKeys[i].Encoded) {
			return false
		}
	}
	return true
}
