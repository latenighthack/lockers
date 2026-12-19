package sqlstore

import (
	"bytes"
	"encoding/binary"
	"math"

	"github.com/latenighthack/lockers/go/internal/store"
)

// ---------- fence and membership ----------

// checkFence validates f against partition_owners. On PostgreSQL the owner
// row is read FOR SHARE and stays locked until commit: a concurrent
// ClaimPartition (an UPDATE of the same row) either committed before this
// read, and the check sees the new epoch, or waits until this transaction
// ends. FOR SHARE (not FOR UPDATE) lets commits of different rooms in one
// partition proceed concurrently.
func (t *tx) checkFence(f store.Fence, now store.UnixMillis) error {
	if f.Epoch == 0 {
		if t.s.cfg.AllowUnfenced {
			return nil
		}
		return &store.OwnerError{Err: store.ErrEpochStale}
	}
	var o store.Owner
	found, err := scanErr(t.row(`SELECT part, node_id, node_addr, epoch, expires_at FROM partition_owners WHERE part = ?`+t.d.forShare(), f.Partition).
		Scan(&o.Partition, &o.Node, &o.Addr, &o.Epoch, &o.ExpiresAt))
	if err != nil {
		return err
	}
	if !found {
		return &store.OwnerError{Err: store.ErrNotOwner}
	}
	if o.Node != f.Node {
		if o.ExpiresAt > now {
			return &store.OwnerError{Err: store.ErrNotOwner, Owner: &o}
		}
		return &store.OwnerError{Err: store.ErrEpochStale, Owner: &o}
	}
	if o.Epoch != f.Epoch || o.ExpiresAt <= now {
		return &store.OwnerError{Err: store.ErrEpochStale, Owner: &o}
	}
	return nil
}

type roomRow struct {
	seq          store.RoomSeq
	enforce      bool
	lockerCount  int64
	lockCount    int64
	existedAlrdy bool
}

// lockRoom returns the room row, creating it, locked FOR UPDATE (PG) until
// commit. Every writer of a room's lockers, locks, sequence, policy,
// members and subscriber set holds this lock, so what it reads afterwards
// is the latest committed state of the room.
func (t *tx) lockRoom(room store.RoomID) (roomRow, error) {
	var r roomRow
	q := `SELECT seq, enforce_membership, locker_count, lock_count FROM rooms WHERE room_id = ?` + t.d.forUpdate()
	found, err := scanErr(t.row(q, []byte(room)).Scan(&r.seq, &r.enforce, &r.lockerCount, &r.lockCount))
	if err != nil || found {
		r.existedAlrdy = found
		return r, err
	}
	if _, err := t.exec(`INSERT INTO rooms (room_id) VALUES (?) ON CONFLICT (room_id) DO NOTHING`, []byte(room)); err != nil {
		return r, err
	}
	err = t.row(q, []byte(room)).Scan(&r.seq, &r.enforce, &r.lockerCount, &r.lockCount)
	return r, err
}

func (t *tx) roomEnforces(room store.RoomID) (bool, error) {
	var enforce bool
	_, err := scanErr(t.row(`SELECT enforce_membership FROM rooms WHERE room_id = ?`, nn(room)).Scan(&enforce))
	return enforce, err
}

func (t *tx) isMember(room store.RoomID, session store.SessionID) (bool, error) {
	var one int
	return scanErr(t.row(`SELECT 1 FROM room_members WHERE room_id = ? AND session_id = ?`, nn(room), nn(session)).Scan(&one))
}

// authorizeWith checks membership given the room's enforcement flag.
func (t *tx) authorizeWith(a store.Actor, room store.RoomID, enforce bool) error {
	if a.System || !enforce {
		return nil
	}
	if len(a.Session) == 0 {
		return store.ErrNotMember
	}
	ok, err := t.isMember(room, a.Session)
	if err != nil {
		return err
	}
	if !ok {
		return store.ErrNotMember
	}
	return nil
}

func (t *tx) authorize(a store.Actor, room store.RoomID) error {
	if a.System {
		return nil
	}
	enforce, err := t.roomEnforces(room)
	if err != nil {
		return err
	}
	return t.authorizeWith(a, room, enforce)
}

func (t *tx) Authorize(a store.Actor, room store.RoomID) error {
	return t.read(func() error { return t.authorize(a, room) })
}

// ---------- write path ----------

func validScope(s store.LockScope) bool {
	switch s.Kind {
	case store.ScopeRoom, store.ScopeKeyspace:
		return true
	case store.ScopeLocker:
		return store.ValidID(s.Locker)
	}
	return false
}

func scopeKey(s store.LockScope) string {
	s = s.Normalize()
	b := []byte{byte(s.Kind)}
	b = binary.BigEndian.AppendUint64(b, uint64(s.Keyspace))
	return string(append(b, s.Locker...))
}

func lockerMapKey(k store.LockerKey) string {
	b := binary.BigEndian.AppendUint64(nil, uint64(k.Keyspace))
	return string(append(b, k.ID...))
}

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
		k := lockerMapKey(w.Key)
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
		k := scopeKey(l.Scope)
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

const chunk = 256

// CommitBatch locks, in order: the partition owner row (FOR SHARE, fence),
// the room row (FOR UPDATE), the room's delivery lane row, then the touched
// locker and lock rows by writing them.
func (t *tx) CommitBatch(b store.CommitBatch) (store.CommitResult, error) {
	var res store.CommitResult
	err := t.write(func() error {
		if err := validateBatch(b); err != nil {
			return err
		}
		if err := t.checkFence(b.Fence, b.Now); err != nil {
			return err
		}
		rr, err := t.lockRoom(b.Room)
		if err != nil {
			return err
		}
		if err := t.authorizeWith(b.Actor, b.Room, rr.enforce); err != nil {
			return err
		}
		cur := rr.seq
		if b.Op != nil {
			var digest, outcome []byte
			found, err := scanErr(t.row(`SELECT digest, outcome FROM write_outcomes WHERE room_id = ? AND op_id = ?`, []byte(b.Room), []byte(b.Op)).Scan(&digest, &outcome))
			if err != nil {
				return err
			}
			if found {
				if !bytes.Equal(digest, b.RequestDigest) {
					return store.ErrIdentityReuse
				}
				res = store.CommitResult{Replayed: true, Outcome: outcome, RoomSeq: cur}
				return nil
			}
		}
		// Locks: guards, then puts.
		scopes := make([]store.LockScope, 0, len(b.Guards)+len(b.Locks))
		for _, g := range b.Guards {
			scopes = append(scopes, g.Scope)
		}
		for _, p := range b.Locks {
			scopes = append(scopes, p.Scope)
		}
		locks, err := t.lockRows(b.Room, scopes)
		if err != nil {
			return err
		}
		for i, g := range b.Guards {
			var v store.Version
			if l, ok := locks[scopeKey(g.Scope)]; ok {
				v = l.Version
			}
			if v != g.Version {
				return &store.ConflictError{Kind: store.ConflictLock, Scope: g.Scope.Normalize(), Current: v, Index: i}
			}
		}
		newLocks := int64(0)
		for i, p := range b.Locks {
			l, ok := locks[scopeKey(p.Scope)]
			if ok && p.Establish && l.Locked {
				return &store.LockHeldError{Lock: l, Index: i}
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
		keys := make([]store.LockerKey, len(b.Writes))
		for i, w := range b.Writes {
			keys[i] = w.Key
		}
		versions, err := t.lockerVersions(b.Room, keys)
		if err != nil {
			return err
		}
		newLockers := int64(0)
		for i, w := range b.Writes {
			v, ok := versions[lockerMapKey(w.Key)]
			if !ok {
				newLockers++
			}
			if v != w.ExpectedVersion || v == math.MaxInt64 {
				return &store.ConflictError{Kind: store.ConflictLocker, Locker: store.LockerKey{Keyspace: w.Key.Keyspace, ID: append(store.LockerID(nil), w.Key.ID...)}, Current: v, Index: i}
			}
		}
		lim := t.limits()
		if newLockers > 0 {
			if rr.lockerCount+newLockers > lim.MaxLockersPerRoom {
				return store.Quota("lockers per room")
			}
			if err := t.capAdd(famLockers, newLockers, lim.MaxLockers); err != nil {
				return err
			}
		}
		if newLocks > 0 {
			if rr.lockCount+newLocks > lim.MaxLocksPerRoom {
				return store.Quota("locks per room")
			}
			if err := t.capAdd(famLocks, newLocks, lim.MaxLocks); err != nil {
				return err
			}
		}
		if int64(len(b.Events)) > math.MaxInt64-int64(cur) {
			return store.Quota("room sequence")
		}
		seq := cur
		res.Seqs = make([]store.RoomSeq, len(b.Events))
		if len(b.Events) > 0 {
			ids := make([][]byte, len(b.Events))
			for i, e := range b.Events {
				ids[i] = e.ID
			}
			taken, err := t.anyWork(store.KindDelivery, ids)
			if err != nil {
				return err
			}
			if taken {
				return store.ErrIdentityReuse
			}
			deadline := store.UnixMillis(0)
			if lim.DeliveryRetryWindow > 0 {
				deadline = b.Now + store.UnixMillis(lim.DeliveryRetryWindow)
			}
			specs := make([]store.WorkSpec, len(b.Events))
			for i, e := range b.Events {
				seq++
				res.Seqs[i] = seq
				specs[i] = store.WorkSpec{Kind: store.KindDelivery, ID: store.WorkID(e.ID), Partition: b.Partition, Lane: b.Room,
					Room: b.Room, Seq: seq, Payload: e.Payload, Cause: "commit", NotBefore: b.Now, Deadline: deadline}
			}
			if _, err := t.insertLaneWork(specs, b.Now); err != nil {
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
			res.Versions[i] = w.ExpectedVersion + 1
		}
		if err := t.upsertLockers(b.Room, b.Writes, seq); err != nil {
			return err
		}
		res.LockVersions = make([]store.Version, len(b.Locks))
		for i, p := range b.Locks {
			res.LockVersions[i] = p.ExpectedVersion + 1
		}
		if err := t.upsertLocks(b.Room, b.Locks); err != nil {
			return err
		}
		if seq != cur || newLockers > 0 || newLocks > 0 {
			if _, err := t.exec(`UPDATE rooms SET seq = ?, locker_count = locker_count + ?, lock_count = lock_count + ? WHERE room_id = ?`,
				int64(seq), newLockers, newLocks, []byte(b.Room)); err != nil {
				return err
			}
		}
		if b.Op != nil {
			if _, err := t.exec(`INSERT INTO write_outcomes (room_id, op_id, digest, outcome, room_seq, committed_at, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
				[]byte(b.Room), []byte(b.Op), []byte(b.RequestDigest), nn(b.Outcome), int64(seq), int64(b.Now), int64(b.Now)+lim.OutcomeRetention); err != nil {
				return err
			}
			t.expiring(b.Now + store.UnixMillis(lim.OutcomeRetention))
		}
		res.Outcome = append([]byte(nil), b.Outcome...)
		if b.Outcome == nil {
			res.Outcome = nil
		}
		res.RoomSeq = seq
		return nil
	})
	if err != nil {
		return store.CommitResult{}, err
	}
	return res, nil
}

// lockRows reads the stored lock rows of scopes.
func (t *tx) lockRows(room store.RoomID, scopes []store.LockScope) (map[string]store.Lock, error) {
	out := map[string]store.Lock{}
	for start := 0; start < len(scopes); start += chunk {
		part := scopes[start:min(start+chunk, len(scopes))]
		args := []any{[]byte(room)}
		for _, s := range part {
			s = s.Normalize()
			args = append(args, int64(s.Kind), s.Keyspace, nn(s.Locker))
		}
		rows, err := t.query(`SELECT scope_kind, keyspace, locker_id, version, locked, state FROM locks WHERE room_id = ? AND (scope_kind, keyspace, locker_id) IN `+
			t.d.valuesList(len(part), "bigint", "bigint", "bytea"), args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			l := store.Lock{Room: append(store.RoomID(nil), room...)}
			var kind int64
			if err := rows.Scan(&kind, &l.Scope.Keyspace, &l.Scope.Locker, &l.Version, &l.Locked, &l.State); err != nil {
				rows.Close()
				return nil, err
			}
			l.Scope.Kind = store.ScopeKind(kind)
			normLock(&l)
			out[scopeKey(l.Scope)] = l
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func normLock(l *store.Lock) {
	if l.Scope.Kind != store.ScopeLocker {
		l.Scope.Locker = nil
	}
	if l.State == nil {
		l.State = []byte{}
	}
}

// lockerVersions reads the stored versions of keys.
func (t *tx) lockerVersions(room store.RoomID, keys []store.LockerKey) (map[string]store.Version, error) {
	out := map[string]store.Version{}
	for start := 0; start < len(keys); start += chunk {
		part := keys[start:min(start+chunk, len(keys))]
		args := []any{[]byte(room)}
		for _, k := range part {
			args = append(args, k.Keyspace, nn(k.ID))
		}
		rows, err := t.query(`SELECT keyspace, locker_id, version FROM lockers WHERE room_id = ? AND (keyspace, locker_id) IN `+
			t.d.valuesList(len(part), "bigint", "bytea"), args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var k store.LockerKey
			var v store.Version
			if err := rows.Scan(&k.Keyspace, &k.ID, &v); err != nil {
				rows.Close()
				return nil, err
			}
			out[lockerMapKey(k)] = v
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func placeholders(rowsN, cols int) string {
	var b bytes.Buffer
	for i := range rowsN {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('(')
		for j := range cols {
			if j > 0 {
				b.WriteByte(',')
			}
			b.WriteByte('?')
		}
		b.WriteByte(')')
	}
	return b.String()
}

func (t *tx) upsertLockers(room store.RoomID, ws []store.LockerWrite, seq store.RoomSeq) error {
	for start := 0; start < len(ws); start += chunk {
		part := ws[start:min(start+chunk, len(ws))]
		args := make([]any, 0, len(part)*7)
		for _, w := range part {
			val := []byte{}
			if !w.Delete {
				val = nn(w.Value)
			}
			args = append(args, []byte(room), w.Key.Keyspace, []byte(w.Key.ID), val, int64(w.ExpectedVersion+1), w.Delete, int64(seq))
		}
		if _, err := t.exec(`INSERT INTO lockers (room_id, keyspace, locker_id, value, version, deleted, seq) VALUES `+placeholders(len(part), 7)+`
			ON CONFLICT (room_id, keyspace, locker_id) DO UPDATE SET value = excluded.value, version = excluded.version,
			deleted = excluded.deleted, seq = excluded.seq`, args...); err != nil {
			return err
		}
	}
	return nil
}

func (t *tx) upsertLocks(room store.RoomID, ps []store.LockPut) error {
	if len(ps) == 0 {
		return nil
	}
	args := make([]any, 0, len(ps)*7)
	for _, p := range ps {
		s := p.Scope.Normalize()
		args = append(args, []byte(room), int64(s.Kind), s.Keyspace, nn(s.Locker), int64(p.ExpectedVersion+1), p.Locked, nn(p.State))
	}
	_, err := t.exec(`INSERT INTO locks (room_id, scope_kind, keyspace, locker_id, version, locked, state) VALUES `+placeholders(len(ps), 7)+`
		ON CONFLICT (room_id, scope_kind, keyspace, locker_id) DO UPDATE SET version = excluded.version, locked = excluded.locked,
		state = excluded.state`, args...)
	return err
}

func (t *tx) ReplaceWriteOutcome(room store.RoomID, op store.OpID, fence store.Fence, outcome []byte, now store.UnixMillis) error {
	return t.write(func() error {
		if !store.ValidID(room) || !store.ValidOpID(op) {
			return store.Invalid("outcome identity")
		}
		if err := t.checkFence(fence, now); err != nil {
			return err
		}
		res, err := t.exec(`UPDATE write_outcomes SET outcome = ? WHERE room_id = ? AND op_id = ?`, nn(outcome), []byte(room), []byte(op))
		if err != nil {
			return err
		}
		if n, err := affected(res); err != nil || n == 0 {
			if err != nil {
				return err
			}
			return store.ErrNotFound
		}
		return nil
	})
}

// ---------- room reads ----------

const lockerCols = `keyspace, locker_id, value, version, deleted, seq`

func (t *tx) scanLockers(room store.RoomID, q string, args ...any) ([]store.Locker, error) {
	rows, err := t.query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []store.Locker{}
	for rows.Next() {
		l := store.Locker{Room: append(store.RoomID(nil), room...)}
		if err := rows.Scan(&l.Key.Keyspace, &l.Key.ID, &l.Value, &l.Version, &l.Deleted, &l.Seq); err != nil {
			return nil, err
		}
		if l.Deleted {
			l.Value = nil
		} else if l.Value == nil {
			l.Value = []byte{}
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

func (t *tx) GetLockers(a store.Actor, room store.RoomID, keys []store.LockerKey) ([]store.Locker, error) {
	var out []store.Locker
	err := t.read(func() error {
		if !store.ValidID(room) || len(keys) > store.MaxBatchItems {
			return store.Invalid("get lockers")
		}
		if err := t.authorize(a, room); err != nil {
			return err
		}
		found := map[string]store.Locker{}
		for start := 0; start < len(keys); start += chunk {
			part := keys[start:min(start+chunk, len(keys))]
			args := []any{[]byte(room)}
			for _, k := range part {
				args = append(args, k.Keyspace, nn(k.ID))
			}
			ls, err := t.scanLockers(room, `SELECT `+lockerCols+` FROM lockers WHERE room_id = ? AND (keyspace, locker_id) IN `+
				t.d.valuesList(len(part), "bigint", "bytea"), args...)
			if err != nil {
				return err
			}
			for _, l := range ls {
				found[lockerMapKey(l.Key)] = l
			}
		}
		out = []store.Locker{}
		for _, k := range keys {
			if l, ok := found[lockerMapKey(k)]; ok {
				out = append(out, copyLocker(l))
			}
		}
		return nil
	})
	return out, err
}

func copyLocker(l store.Locker) store.Locker {
	l.Room = append(store.RoomID(nil), l.Room...)
	l.Key.ID = append(store.LockerID(nil), l.Key.ID...)
	if l.Value != nil {
		l.Value = append([]byte{}, l.Value...)
	}
	return l
}

func (t *tx) ListLockers(a store.Actor, room store.RoomID, keyspace *int64, after *store.LockerKey, limit int) ([]store.Locker, *store.LockerKey, error) {
	var out []store.Locker
	var next *store.LockerKey
	err := t.read(func() error {
		if !store.ValidID(room) || limit < 1 || limit > store.MaxBatchItems {
			return store.Invalid("list lockers")
		}
		if err := t.authorize(a, room); err != nil {
			return err
		}
		q := `SELECT ` + lockerCols + ` FROM lockers WHERE room_id = ?`
		args := []any{[]byte(room)}
		if keyspace != nil {
			q += ` AND keyspace = ?`
			args = append(args, *keyspace)
		}
		if after != nil {
			q += ` AND (keyspace, locker_id) > (?, ?)`
			args = append(args, after.Keyspace, nn(after.ID))
		}
		q += ` ORDER BY keyspace, locker_id LIMIT ?`
		args = append(args, limit+1)
		rows, err := t.scanLockers(room, q, args...)
		if err != nil {
			return err
		}
		if len(rows) > limit {
			rows = rows[:limit]
			k := rows[limit-1].Key
			next = &store.LockerKey{Keyspace: k.Keyspace, ID: append(store.LockerID(nil), k.ID...)}
		}
		out = rows
		return nil
	})
	return out, next, err
}

func (t *tx) GetLocks(room store.RoomID) ([]store.Lock, error) {
	var out []store.Lock
	err := t.read(func() error {
		if !store.ValidID(room) {
			return store.Invalid("room id")
		}
		lim := t.limits().MaxLocksPerRoom
		rows, err := t.query(`SELECT scope_kind, keyspace, locker_id, version, locked, state FROM locks WHERE room_id = ?
			ORDER BY scope_kind, keyspace, locker_id LIMIT ?`, []byte(room), lim+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			l := store.Lock{Room: append(store.RoomID(nil), room...)}
			var kind int64
			if err := rows.Scan(&kind, &l.Scope.Keyspace, &l.Scope.Locker, &l.Version, &l.Locked, &l.State); err != nil {
				return err
			}
			l.Scope.Kind = store.ScopeKind(kind)
			normLock(&l)
			out = append(out, l)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if int64(len(out)) > lim {
			out = nil
			return store.Quota("historical room lock set")
		}
		return nil
	})
	return out, err
}

func (t *tx) RoomSeq(room store.RoomID) (store.RoomSeq, error) {
	var seq store.RoomSeq
	err := t.read(func() error {
		_, err := scanErr(t.row(`SELECT seq FROM rooms WHERE room_id = ?`, nn(room)).Scan(&seq))
		return err
	})
	return seq, err
}

func (t *tx) GetWriteOutcome(room store.RoomID, op store.OpID) (*store.WriteOutcome, error) {
	var out *store.WriteOutcome
	err := t.read(func() error {
		o := store.WriteOutcome{Room: append(store.RoomID(nil), room...), Op: append(store.OpID(nil), op...)}
		found, err := scanErr(t.row(`SELECT digest, outcome, room_seq, committed_at, expires_at FROM write_outcomes WHERE room_id = ? AND op_id = ?`,
			nn(room), nn(op)).Scan(&o.Digest, &o.Outcome, &o.RoomSeq, &o.CommittedAt, &o.ExpiresAt))
		if found {
			out = &o
		}
		return err
	})
	return out, err
}
