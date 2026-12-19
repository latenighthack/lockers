package memstore

import (
	"bytes"
	"math"
	"slices"

	"github.com/latenighthack/lockers/go/internal/store"
)

// ---------- sessions ----------

func (t *tx) GetSession(id store.SessionID) (*store.Session, error) {
	if err := t.read(); err != nil {
		return nil, err
	}
	s, ok := t.st.sessions[string(id)]
	if !ok {
		return nil, nil
	}
	return &store.Session{ID: cp(s.ID), NextKeyMaterial: cp(s.NextKeyMaterial), AuthorizedPublicKey: cp(s.AuthorizedPublicKey)}, nil
}

func (t *tx) IsRevoked(id store.SessionID) (bool, error) {
	if err := t.read(); err != nil {
		return false, err
	}
	_, ok := t.st.revoked[string(id)]
	return ok, nil
}

func (t *tx) RevokedKey(id store.SessionID) ([]byte, error) {
	if err := t.read(); err != nil {
		return nil, err
	}
	return cp(t.st.revoked[string(id)]), nil
}

func (t *tx) AdmitSession(s store.Session) (store.Admission, error) {
	var out store.Admission
	err := t.write(func() error {
		if !store.ValidID(s.ID) {
			return store.Invalid("session id")
		}
		id := string(s.ID)
		if _, ok := t.st.revoked[id]; ok {
			out = store.AdmissionExists
			return nil
		}
		if _, ok := t.st.sessions[id]; ok {
			out = store.AdmissionExists
			return nil
		}
		active, revoked := int64(len(t.st.sessions)), int64(len(t.st.revoked))
		switch {
		case active+revoked >= t.limits().MaxReservedSessionIDs:
			out = store.AdmissionNamespaceExhausted
		case active >= t.limits().MaxSessions:
			out = store.AdmissionExhausted
		default:
			t.st.sessions[id] = store.Session{ID: cp(s.ID), NextKeyMaterial: cp(s.NextKeyMaterial), AuthorizedPublicKey: cp(s.AuthorizedPublicKey)}
			out = store.AdmissionCreated
		}
		return nil
	})
	return out, err
}

func (t *tx) RotateSession(expected, next store.Session) (bool, error) {
	var ok bool
	err := t.write(func() error {
		if !store.ValidID(expected.ID) || !eq(expected.ID, next.ID) {
			return store.Invalid("rotate identity")
		}
		cur, found := t.st.sessions[string(expected.ID)]
		if !found || !eq(cur.NextKeyMaterial, expected.NextKeyMaterial) || !eq(cur.AuthorizedPublicKey, expected.AuthorizedPublicKey) {
			return nil
		}
		t.st.sessions[string(next.ID)] = store.Session{ID: cp(next.ID), NextKeyMaterial: cp(next.NextKeyMaterial), AuthorizedPublicKey: cp(next.AuthorizedPublicKey)}
		ok = true
		return nil
	})
	return ok, err
}

func (t *tx) DestroySession(id store.SessionID, now store.UnixMillis) error {
	return t.write(func() error {
		if !store.ValidID(id) {
			return store.Invalid("session id")
		}
		sid := string(id)
		prior := t.st.revoked[sid]
		if s, ok := t.st.sessions[sid]; ok && len(s.AuthorizedPublicKey) > 0 {
			prior = cp(s.AuthorizedPublicKey)
		}
		t.st.revoked[sid] = prior
		delete(t.st.sessions, sid)
		for k, v := range t.st.subs {
			if eq(v.Session, id) {
				delete(t.st.subs, k)
			}
		}
		for k, v := range t.st.intents {
			if eq(v.Session, id) {
				delete(t.st.intents, k)
			}
		}
		for k := range t.st.members {
			// members are keyed (room, session)
			if memberSession(k) == sid {
				delete(t.st.members, k)
			}
		}
		for k, v := range t.st.inbox {
			if eq(v.Session, id) {
				delete(t.st.inbox, k)
			}
		}
		for k := range t.st.pushRegs {
			if pushSession(k) == sid {
				delete(t.st.pushRegs, k)
			}
		}
		for k := range t.st.pushCreds {
			if pushSession(k) == sid {
				delete(t.st.pushCreds, k)
			}
		}
		for k, v := range t.st.work {
			if len(v.Session) > 0 && eq(v.Session, id) {
				delete(t.st.work, k)
			}
		}
		for k, v := range t.st.snapshots {
			if eq(v.Session, id) {
				delete(t.st.snapshots, k)
			}
		}
		delete(t.st.gateways, sid)
		return nil
	})
}

// memberSession extracts the session part of a (room, session) key.
func memberSession(k string) string { return secondPart(k) }
func pushSession(k string) string   { return firstPart(k) }

func firstPart(k string) string {
	n := int(uint32(k[0])<<24 | uint32(k[1])<<16 | uint32(k[2])<<8 | uint32(k[3]))
	return k[4 : 4+n]
}

func secondPart(k string) string {
	n := int(uint32(k[0])<<24 | uint32(k[1])<<16 | uint32(k[2])<<8 | uint32(k[3]))
	r := k[4+n:]
	m := int(uint32(r[0])<<24 | uint32(r[1])<<16 | uint32(r[2])<<8 | uint32(r[3]))
	return r[4 : 4+m]
}

func (t *tx) ConsumeProof(p store.ProofUse, now store.UnixMillis) error {
	return t.write(func() error {
		if len(p.Identity) != store.DigestBytes || !store.ValidID(p.Session) {
			return store.Invalid("proof identity")
		}
		id := string(p.Identity)
		if old, ok := t.st.proofs[id]; ok && old.ExpiresAt > now {
			return store.ErrProofReplayed
		}
		var total, owned int64
		for _, v := range t.st.proofs {
			if v.ExpiresAt > now {
				total++
				if eq(v.Session, p.Session) {
					owned++
				}
			}
		}
		if total >= t.limits().MaxProofs {
			return store.Quota("proofs")
		}
		if owned >= t.limits().MaxProofsPerSession {
			return store.Quota("proofs per session")
		}
		t.st.proofs[id] = store.ProofUse{Identity: cp(p.Identity), Session: cp(p.Session), ExpiresAt: p.ExpiresAt}
		return nil
	})
}

// ---------- ownership fence and membership ----------

func (t *tx) checkFence(f store.Fence, now store.UnixMillis) error {
	if f.Epoch == 0 {
		if t.s.cfg.AllowUnfenced {
			return nil
		}
		return &store.OwnerError{Err: store.ErrEpochStale}
	}
	o, ok := t.st.owners[f.Partition]
	if !ok {
		return &store.OwnerError{Err: store.ErrNotOwner}
	}
	owner := o
	if o.Node != f.Node {
		if o.ExpiresAt > now {
			return &store.OwnerError{Err: store.ErrNotOwner, Owner: &owner}
		}
		return &store.OwnerError{Err: store.ErrEpochStale, Owner: &owner}
	}
	if o.Epoch != f.Epoch || o.ExpiresAt <= now {
		return &store.OwnerError{Err: store.ErrEpochStale, Owner: &owner}
	}
	return nil
}

func (t *tx) authorize(a store.Actor, room store.RoomID) error {
	if a.System {
		return nil
	}
	p, ok := t.st.policies[string(room)]
	if !ok || !p.EnforceMembership {
		return nil
	}
	if len(a.Session) == 0 {
		return store.ErrNotMember
	}
	if _, ok := t.st.members[pairKey(room, a.Session)]; !ok {
		return store.ErrNotMember
	}
	return nil
}

func (t *tx) Authorize(a store.Actor, room store.RoomID) error {
	if err := t.read(); err != nil {
		return err
	}
	return t.authorize(a, room)
}

// ---------- write path ----------

func validateBatch(b store.CommitBatch) error {
	if !store.ValidID(b.Room) {
		return store.Invalid("room id")
	}
	if b.Now < 0 {
		return store.Invalid("now")
	}
	if len(b.Writes) > store.MaxBatchItems || len(b.Events) > store.MaxBatchItems || len(b.Locks) > 64 || len(b.Guards) > 64 || len(b.Work) > 64 {
		return store.Invalid("batch size")
	}
	if b.Op != nil {
		if !store.ValidOpID(b.Op) {
			return store.Invalid("op id")
		}
		if len(b.RequestDigest) != store.DigestBytes {
			return store.Invalid("request digest")
		}
	}
	seen := map[string]bool{}
	for _, w := range b.Writes {
		if !store.ValidID(w.Key.ID) || w.ExpectedVersion < 0 {
			return store.Invalid("locker write")
		}
		k := lockerKey(nil, w.Key)
		if seen[k] {
			return store.Invalid("duplicate locker in batch")
		}
		seen[k] = true
	}
	seen = map[string]bool{}
	for _, l := range b.Locks {
		if !validScope(l.Scope) || l.ExpectedVersion < 0 {
			return store.Invalid("lock put")
		}
		k := lockKey(nil, l.Scope)
		if seen[k] {
			return store.Invalid("duplicate lock scope in batch")
		}
		seen[k] = true
	}
	for _, g := range b.Guards {
		if !validScope(g.Scope) || g.Version < 0 {
			return store.Invalid("lock guard")
		}
	}
	seen = map[string]bool{}
	for _, e := range b.Events {
		if !store.ValidID(e.ID) {
			return store.Invalid("event id")
		}
		if seen[string(e.ID)] {
			return store.Invalid("duplicate event in batch")
		}
		seen[string(e.ID)] = true
	}
	return nil
}

func (t *tx) CommitBatch(b store.CommitBatch) (store.CommitResult, error) {
	var res store.CommitResult
	err := t.write(func() error {
		if err := validateBatch(b); err != nil {
			return err
		}
		if err := t.checkFence(b.Fence, b.Now); err != nil {
			return err
		}
		if err := t.authorize(b.Actor, b.Room); err != nil {
			return err
		}
		room := string(b.Room)
		cur := t.st.roomSeq[room]
		if b.Op != nil {
			if o, ok := t.st.outcomes[pairKey(b.Room, b.Op)]; ok {
				if !eq(o.Digest, b.RequestDigest) {
					return store.ErrIdentityReuse
				}
				res = store.CommitResult{Replayed: true, Outcome: cp(o.Outcome), RoomSeq: cur}
				return nil
			}
		}
		for i, g := range b.Guards {
			var v store.Version
			if l, ok := t.st.locks[lockKey(b.Room, g.Scope)]; ok {
				v = l.Version
			}
			if v != g.Version {
				return &store.ConflictError{Kind: store.ConflictLock, Scope: g.Scope.Normalize(), Current: v, Index: i}
			}
		}
		newLocks := 0
		for i, p := range b.Locks {
			l, ok := t.st.locks[lockKey(b.Room, p.Scope)]
			if ok && p.Establish && l.Locked {
				return &store.LockHeldError{Lock: copyLock(l), Index: i}
			}
			var v store.Version
			if ok {
				v = l.Version
			} else {
				newLocks++
			}
			if v != p.ExpectedVersion || v == math.MaxInt64 {
				return &store.ConflictError{Kind: store.ConflictLock, Scope: p.Scope.Normalize(), Current: v, Index: i}
			}
		}
		newLockers := 0
		for i, w := range b.Writes {
			var v store.Version
			if l, ok := t.st.lockers[lockerKey(b.Room, w.Key)]; ok {
				v = l.Version
			} else {
				newLockers++
			}
			if v != w.ExpectedVersion || v == math.MaxInt64 {
				return &store.ConflictError{Kind: store.ConflictLocker, Locker: store.LockerKey{Keyspace: w.Key.Keyspace, ID: cp(w.Key.ID)}, Current: v, Index: i}
			}
		}
		lim := t.limits()
		if newLockers > 0 {
			if int64(len(t.st.lockers)+newLockers) > lim.MaxLockers {
				return store.Quota("lockers")
			}
			if t.countRoomLockers(b.Room)+int64(newLockers) > lim.MaxLockersPerRoom {
				return store.Quota("lockers per room")
			}
		}
		if newLocks > 0 {
			if int64(len(t.st.locks)+newLocks) > lim.MaxLocks {
				return store.Quota("locks")
			}
			if t.countRoomLocks(b.Room)+int64(newLocks) > lim.MaxLocksPerRoom {
				return store.Quota("locks per room")
			}
		}
		if int64(len(b.Events)) > math.MaxInt64-int64(cur) {
			return store.Quota("room sequence")
		}
		// Assign sequences, then enqueue delivery and extra work.
		seq := cur
		res.Seqs = make([]store.RoomSeq, len(b.Events))
		for i, e := range b.Events {
			seq++
			res.Seqs[i] = seq
			if _, exists := t.st.work[workKey(store.KindDelivery, store.WorkID(e.ID))]; exists {
				return store.ErrIdentityReuse
			}
			deadline := store.UnixMillis(0)
			if lim.DeliveryRetryWindow > 0 {
				deadline = b.Now + store.UnixMillis(lim.DeliveryRetryWindow)
			}
			if _, err := t.enqueue(store.WorkSpec{
				Kind: store.KindDelivery, ID: store.WorkID(e.ID), Partition: b.Partition, Lane: b.Room,
				Room: b.Room, Seq: seq, Payload: e.Payload, Cause: "commit", NotBefore: b.Now, Deadline: deadline,
			}, b.Now); err != nil {
				return err
			}
		}
		for _, w := range b.Work {
			if len(w.Lane) == 0 {
				w.Lane = b.Room
			}
			if w.Partition == "" {
				w.Partition = b.Partition
			}
			if len(w.Room) == 0 {
				w.Room = b.Room
			}
			if w.Seq == 0 {
				w.Seq = seq
			}
			if _, err := t.enqueue(w, b.Now); err != nil {
				return err
			}
		}
		res.Versions = make([]store.Version, len(b.Writes))
		for i, w := range b.Writes {
			l := store.Locker{Room: cp(b.Room), Key: store.LockerKey{Keyspace: w.Key.Keyspace, ID: cp(w.Key.ID)},
				Version: w.ExpectedVersion + 1, Deleted: w.Delete, Seq: seq}
			if !w.Delete {
				l.Value = cp(w.Value)
				if l.Value == nil {
					l.Value = []byte{}
				}
			}
			t.st.lockers[lockerKey(b.Room, w.Key)] = l
			res.Versions[i] = l.Version
		}
		res.LockVersions = make([]store.Version, len(b.Locks))
		for i, p := range b.Locks {
			s := p.Scope.Normalize()
			s.Locker = cp(s.Locker)
			t.st.locks[lockKey(b.Room, p.Scope)] = store.Lock{Room: cp(b.Room), Scope: s,
				Version: p.ExpectedVersion + 1, Locked: p.Locked, State: cp(p.State)}
			res.LockVersions[i] = p.ExpectedVersion + 1
		}
		if seq != cur {
			t.st.roomSeq[room] = seq
		}
		if b.Op != nil {
			t.st.outcomes[pairKey(b.Room, b.Op)] = store.WriteOutcome{
				Room: cp(b.Room), Op: cp(b.Op), Digest: cp(b.RequestDigest), Outcome: cp(b.Outcome),
				RoomSeq: seq, CommittedAt: b.Now, ExpiresAt: b.Now + store.UnixMillis(lim.OutcomeRetention),
			}
		}
		res.Outcome = cp(b.Outcome)
		res.RoomSeq = seq
		return nil
	})
	if err != nil {
		return store.CommitResult{}, err
	}
	return res, nil
}

func (t *tx) countRoomLockers(room store.RoomID) int64 {
	var n int64
	for _, l := range t.st.lockers {
		if eq(l.Room, room) {
			n++
		}
	}
	return n
}

func (t *tx) countRoomLocks(room store.RoomID) int64 {
	var n int64
	for _, l := range t.st.locks {
		if eq(l.Room, room) {
			n++
		}
	}
	return n
}

func (t *tx) ReplaceWriteOutcome(room store.RoomID, op store.OpID, fence store.Fence, outcome []byte, now store.UnixMillis) error {
	return t.write(func() error {
		if !store.ValidID(room) || !store.ValidOpID(op) {
			return store.Invalid("outcome identity")
		}
		if err := t.checkFence(fence, now); err != nil {
			return err
		}
		k := pairKey(room, op)
		o, ok := t.st.outcomes[k]
		if !ok {
			return store.ErrNotFound
		}
		o.Outcome = cp(outcome)
		t.st.outcomes[k] = o
		return nil
	})
}

// ---------- room reads ----------

func (t *tx) GetLockers(a store.Actor, room store.RoomID, keys []store.LockerKey) ([]store.Locker, error) {
	if err := t.read(); err != nil {
		return nil, err
	}
	if !store.ValidID(room) || len(keys) > store.MaxBatchItems {
		return nil, store.Invalid("get lockers")
	}
	if err := t.authorize(a, room); err != nil {
		return nil, err
	}
	out := []store.Locker{}
	for _, k := range keys {
		if l, ok := t.st.lockers[lockerKey(room, k)]; ok {
			out = append(out, copyLocker(l))
		}
	}
	return out, nil
}

func (t *tx) ListLockers(a store.Actor, room store.RoomID, keyspace *int64, after *store.LockerKey, limit int) ([]store.Locker, *store.LockerKey, error) {
	if err := t.read(); err != nil {
		return nil, nil, err
	}
	if !store.ValidID(room) || limit < 1 || limit > store.MaxBatchItems {
		return nil, nil, store.Invalid("list lockers")
	}
	if err := t.authorize(a, room); err != nil {
		return nil, nil, err
	}
	var rows []store.Locker
	for _, l := range t.st.lockers {
		if !eq(l.Room, room) || (keyspace != nil && l.Key.Keyspace != *keyspace) {
			continue
		}
		if after != nil && l.Key.Compare(*after) <= 0 {
			continue
		}
		rows = append(rows, l)
	}
	slices.SortFunc(rows, func(a, b store.Locker) int { return a.Key.Compare(b.Key) })
	var next *store.LockerKey
	if len(rows) > limit {
		rows = rows[:limit]
		k := rows[limit-1].Key
		next = &store.LockerKey{Keyspace: k.Keyspace, ID: cp(k.ID)}
	}
	out := make([]store.Locker, len(rows))
	for i, l := range rows {
		out[i] = copyLocker(l)
	}
	return out, next, nil
}

func (t *tx) GetLocks(room store.RoomID) ([]store.Lock, error) {
	if err := t.read(); err != nil {
		return nil, err
	}
	if !store.ValidID(room) {
		return nil, store.Invalid("room id")
	}
	var out []store.Lock
	for _, l := range t.st.locks {
		if eq(l.Room, room) {
			out = append(out, copyLock(l))
		}
	}
	if int64(len(out)) > t.limits().MaxLocksPerRoom {
		return nil, store.Quota("historical room lock set")
	}
	slices.SortFunc(out, func(a, b store.Lock) int {
		if a.Scope.Kind != b.Scope.Kind {
			return int(a.Scope.Kind) - int(b.Scope.Kind)
		}
		if a.Scope.Keyspace != b.Scope.Keyspace {
			if a.Scope.Keyspace < b.Scope.Keyspace {
				return -1
			}
			return 1
		}
		return bytes.Compare(a.Scope.Locker, b.Scope.Locker)
	})
	return out, nil
}

func (t *tx) RoomSeq(room store.RoomID) (store.RoomSeq, error) {
	if err := t.read(); err != nil {
		return 0, err
	}
	return t.st.roomSeq[string(room)], nil
}

func (t *tx) GetWriteOutcome(room store.RoomID, op store.OpID) (*store.WriteOutcome, error) {
	if err := t.read(); err != nil {
		return nil, err
	}
	o, ok := t.st.outcomes[pairKey(room, op)]
	if !ok {
		return nil, nil
	}
	o.Room, o.Op, o.Digest, o.Outcome = cp(o.Room), cp(o.Op), cp(o.Digest), cp(o.Outcome)
	return &o, nil
}
