package room

import (
	"context"
	"slices"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/store"
)

// lockView implements signing.LockStore over one room inside one store
// transaction. Reads see the room's lock rows plus every save staged by this
// request; saves are staged as store.LockPut and committed by CommitBatch in the
// same transaction. Stored states are serialized common.v1.LockState messages,
// kept exactly as Kotlin stores them (including keyspace presence), so replies
// return the bytes a Kotlin server would.
type lockView struct {
	rtx  store.ReadTx
	wtx  store.Tx // nil for read-only use
	room []byte
	base store.CommitBatch // Room/Partition/Fence/Actor/Now for flushes

	loaded bool
	rows   map[string]*lockRow
	// pending puts not yet committed, and every scope changed by this request.
	pending     []store.LockPut
	pendingKeys map[string]bool
	modified    map[string]bool
	verified    map[string]store.Version

	// Presence hints: the proto message each converted scope/grant came from.
	scopes     map[*signing.Scope]*commonv1.LockScope
	grants     map[*signing.Scope]*commonv1.LockGrant
	scopeOrder []*signing.Scope
}

type lockRow struct {
	lock  signing.Lock
	state *commonv1.LockState // exact stored message
}

func newLockView(rtx store.ReadTx, wtx store.Tx, room []byte) *lockView {
	return &lockView{rtx: rtx, wtx: wtx, room: room, rows: map[string]*lockRow{}, pendingKeys: map[string]bool{},
		modified: map[string]bool{}, verified: map[string]store.Version{},
		scopes: map[*signing.Scope]*commonv1.LockScope{}, grants: map[*signing.Scope]*commonv1.LockGrant{}}
}

func lockKey(kind, keyspace int64, locker []byte) string {
	return string([]byte{byte(kind)}) + lockerKeyString(keyspace, locker)
}

func normalized(kind, keyspace int64, locker []byte) (int64, int64, []byte) {
	switch kind {
	case int64(signing.ScopeRoom):
		return kind, 0, []byte{}
	case int64(signing.ScopeKeyspace):
		return kind, keyspace, []byte{}
	}
	if locker == nil {
		locker = []byte{}
	}
	return kind, keyspace, locker
}

func (v *lockView) load() error {
	if v.loaded {
		return nil
	}
	rows, err := v.rtx.GetLocks(store.RoomID(v.room))
	if err != nil {
		return storeStatus(err)
	}
	for _, r := range rows {
		state := &commonv1.LockState{}
		if err := proto.Unmarshal(r.State, state); err != nil {
			return dataLoss("Invalid lock state")
		}
		kind, ks, locker := normalized(int64(r.Scope.Kind), r.Scope.Keyspace, r.Scope.Locker)
		v.rows[lockKey(kind, ks, locker)] = &lockRow{
			lock:  signing.Lock{Kind: kind, Keyspace: ks, LockerRaw: locker, Version: int64(r.Version), State: v.stateOf(state)},
			state: state,
		}
	}
	v.loaded = true
	return nil
}

// ---------- signing.LockStore ----------

func (v *lockView) GetLock(_ context.Context, _ []byte, kind, keyspace int64, lockerRaw []byte) (*signing.Lock, error) {
	if err := v.load(); err != nil {
		return nil, err
	}
	kind, keyspace, lockerRaw = normalized(kind, keyspace, lockerRaw)
	r, ok := v.rows[lockKey(kind, keyspace, lockerRaw)]
	if !ok {
		return nil, nil
	}
	l := r.lock
	return &l, nil
}

func (v *lockView) AllLocksInRoom(context.Context, []byte) ([]signing.Lock, error) {
	if err := v.load(); err != nil {
		return nil, err
	}
	out := make([]signing.Lock, 0, len(v.rows))
	for _, r := range v.rows {
		out = append(out, r.lock)
	}
	slices.SortFunc(out, func(a, b signing.Lock) int {
		return compareStrings(lockKey(a.Kind, a.Keyspace, a.LockerRaw), lockKey(b.Kind, b.Keyspace, b.LockerRaw))
	})
	return out, nil
}

func compareStrings(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func (v *lockView) SaveLock(_ context.Context, _ []byte, l signing.Lock) error {
	if v.wtx == nil {
		panic("room: lock save on a read-only view")
	}
	if err := v.load(); err != nil {
		return err
	}
	kind, ks, locker := normalized(l.Kind, l.Keyspace, l.LockerRaw)
	key := lockKey(kind, ks, locker)
	if v.pendingKeys[key] {
		if err := v.flush(); err != nil {
			return err
		}
	}
	prev := v.rows[key]
	state := v.protoState(l.State)
	encoded, err := proto.MarshalOptions{Deterministic: true}.Marshal(state)
	if err != nil {
		return err
	}
	v.pending = append(v.pending, store.LockPut{
		Scope:           store.LockScope{Kind: store.ScopeKind(kind), Keyspace: ks, Locker: store.LockerID(locker)},
		ExpectedVersion: store.Version(l.Version - 1),
		Locked:          l.State.Locked,
		State:           encoded,
		Establish:       l.State.Locked && (prev == nil || !prev.lock.State.Locked),
	})
	v.pendingKeys[key] = true
	v.modified[key] = true
	l.Kind, l.Keyspace, l.LockerRaw = kind, ks, locker
	v.rows[key] = &lockRow{lock: l, state: state}
	return nil
}

// flush commits staged lock puts (inside the caller's transaction) so the same
// scope can be saved again by this request.
func (v *lockView) flush() error {
	if len(v.pending) == 0 {
		return nil
	}
	b := v.base
	b.Op, b.RequestDigest, b.Outcome, b.Writes, b.Events, b.Work, b.Guards = nil, nil, nil, nil, nil, nil, nil
	b.Locks = v.take()
	_, err := v.wtx.CommitBatch(b)
	return err
}

// take returns the staged puts and clears them.
func (v *lockView) take() []store.LockPut {
	out := v.pending
	v.pending = nil
	v.pendingKeys = map[string]bool{}
	return out
}

// verify records that authority was checked against lock (a guard at commit).
func (v *lockView) verify(l *signing.Lock) {
	if l == nil {
		return
	}
	v.verified[lockKey(l.Kind, l.Keyspace, l.LockerRaw)] = store.Version(l.Version)
}

// guards returns guards for verified scopes this request did not change.
func (v *lockView) guards() []store.LockGuard {
	var out []store.LockGuard
	for key, version := range v.verified {
		if v.modified[key] {
			continue
		}
		r := v.rows[key]
		if r == nil {
			continue
		}
		out = append(out, store.LockGuard{Scope: store.LockScope{Kind: store.ScopeKind(r.lock.Kind), Keyspace: r.lock.Keyspace,
			Locker: store.LockerID(r.lock.LockerRaw)}, Version: version})
		if len(out) == 64 {
			break
		}
	}
	slices.SortFunc(out, func(a, b store.LockGuard) int {
		return compareStrings(lockKey(int64(a.Scope.Kind), a.Scope.Keyspace, a.Scope.Locker),
			lockKey(int64(b.Scope.Kind), b.Scope.Keyspace, b.Scope.Locker))
	})
	return out
}

// ---------- reads used by the service ----------

// stored returns the exact stored state of a scope row, or nil.
func (v *lockView) stored(kind, keyspace int64, locker []byte) (*commonv1.LockState, error) {
	if err := v.load(); err != nil {
		return nil, err
	}
	kind, keyspace, locker = normalized(kind, keyspace, locker)
	if r, ok := v.rows[lockKey(kind, keyspace, locker)]; ok {
		return r.state, nil
	}
	return nil, nil
}

func (v *lockView) protoOf(l *signing.Lock) *commonv1.LockState {
	if l == nil {
		return nil
	}
	if r, ok := v.rows[lockKey(l.Kind, l.Keyspace, l.LockerRaw)]; ok && r.lock.Version == l.Version {
		return r.state
	}
	return v.protoState(l.State)
}

// effective returns the most specific locked scope covering a locker.
func (v *lockView) effective(keyspace int64, locker []byte) (*signing.Lock, error) {
	verifier := signing.LockVerifier{Store: v}
	return verifier.ResolveEffective(context.Background(), v.room, keyspace, locker)
}

// effectiveState is lockStateFor: the effective lock's stored state, or nil.
func (v *lockView) effectiveState(keyspace int64, locker []byte) (*commonv1.LockState, error) {
	l, err := v.effective(keyspace, locker)
	if err != nil || l == nil {
		return nil, err
	}
	return v.protoOf(l), nil
}

// parentState is LockVerifier.parentState.
func (v *lockView) parentState(scope *commonv1.LockScope) (*commonv1.LockState, error) {
	ks := scope.GetKeyspace().GetValue()
	var candidates [][3]int64
	switch int64(scope.Kind) {
	case int64(signing.ScopeLocker):
		candidates = [][3]int64{{int64(signing.ScopeKeyspace), ks}, {int64(signing.ScopeRoom), 0}}
	case int64(signing.ScopeKeyspace):
		candidates = [][3]int64{{int64(signing.ScopeRoom), 0}}
	}
	for _, c := range candidates {
		state, err := v.stored(c[0], c[1], nil)
		if err != nil {
			return nil, err
		}
		if state != nil && state.Locked {
			return state, nil
		}
	}
	return nil, nil
}

// ---------- proto <-> signing conversion with presence hints ----------

func (v *lockView) registerScope(p *commonv1.LockScope) *signing.Scope {
	if p == nil {
		return nil
	}
	s := scopeOf(p)
	ptr := &s
	v.scopes[ptr] = p
	v.scopeOrder = append(v.scopeOrder, ptr)
	return ptr
}

// grantOf converts a proto grant and remembers it for exact re-encoding.
func (v *lockView) grantOf(g *commonv1.LockGrant) signing.LockGrant {
	out := signing.LockGrant{Scope: v.registerScope(g.Scope), ParentSignature: sigOf(g.ParentSignature),
		AuthorityVersion: g.AuthorityVersion, ScopeVersion: g.ScopeVersion}
	if g.PublicKey != nil {
		out.HasPublicKey, out.PublicKey = true, g.PublicKey.RawValue
		if out.PublicKey == nil {
			out.PublicKey = []byte{}
		}
	}
	if out.Scope != nil {
		v.grants[out.Scope] = g
	}
	return out
}

func (v *lockView) stateOf(p *commonv1.LockState) signing.LockState {
	s := signing.LockState{Locked: p.Locked, Scope: v.registerScope(p.Scope), LockVersion: p.LockVersion}
	if p.PublicKey != nil {
		s.HasPublicKey, s.PublicKey = true, p.PublicKey.RawValue
	}
	for _, g := range p.Chain {
		s.Chain = append(s.Chain, v.grantOf(g))
	}
	for _, k := range p.RatchetKeys {
		if sk, err := sharedKeyOf(k); err == nil {
			s.RatchetKeys = append(s.RatchetKeys, sk)
		}
	}
	return s
}

func (v *lockView) protoScope(s *signing.Scope) *commonv1.LockScope {
	if s == nil {
		return nil
	}
	if p, ok := v.scopes[s]; ok {
		return p
	}
	for i := len(v.scopeOrder) - 1; i >= 0; i-- {
		if c := v.scopeOrder[i]; c.Kind == s.Kind && c.Keyspace == s.Keyspace && string(c.LockerRaw) == string(s.LockerRaw) {
			return v.scopes[c]
		}
	}
	out := &commonv1.LockScope{Kind: commonv1.LockScopeKind(s.Kind), LockerRawValue: s.LockerRaw}
	if s.Kind != signing.ScopeRoom || s.Keyspace != 0 {
		out.Keyspace = &commonv1.LockerKeyspace{Value: s.Keyspace}
	}
	return out
}

func (v *lockView) protoGrant(g signing.LockGrant) *commonv1.LockGrant {
	if g.Scope != nil {
		if p, ok := v.grants[g.Scope]; ok {
			return p
		}
	}
	out := &commonv1.LockGrant{Scope: v.protoScope(g.Scope), ParentSignature: protoSig(g.ParentSignature),
		AuthorityVersion: g.AuthorityVersion, ScopeVersion: g.ScopeVersion}
	if g.HasPublicKey {
		out.PublicKey = &commonv1.Secp256R1Key_PublicKey{RawValue: g.PublicKey}
	}
	return out
}

func (v *lockView) protoState(s signing.LockState) *commonv1.LockState {
	out := &commonv1.LockState{Locked: s.Locked, Scope: v.protoScope(s.Scope), LockVersion: s.LockVersion}
	if s.HasPublicKey {
		out.PublicKey = &commonv1.Secp256R1Key_PublicKey{RawValue: s.PublicKey}
	}
	for _, g := range s.Chain {
		out.Chain = append(out.Chain, v.protoGrant(g))
	}
	for _, k := range s.RatchetKeys {
		pk := &commonv1.SharedKey{}
		if err := proto.Unmarshal(k.Encoded, pk); err == nil {
			out.RatchetKeys = append(out.RatchetKeys, pk)
		}
	}
	return out
}
