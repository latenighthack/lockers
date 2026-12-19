package sqlstore

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"math"
	"slices"

	"github.com/latenighthack/lockers/go/internal/store"
)

// Work lanes.
//
// The (kind, lane_key) row in work_lanes is the lane's lock and its
// retained-item counter (pending + leased + parked). Every operation that
// changes a lane takes this row first (FOR UPDATE on PostgreSQL), then the
// work rows; ClaimDue takes it with SKIP LOCKED so concurrent claimers
// spread over disjoint lanes instead of queueing. The lane head invariant of
// STORE-DESIGN §3 (only the oldest active row of a lane has ready_at) is
// re-established under that lock by every lane change.

const (
	stPending = int64(store.WorkPending)
	stLeased  = int64(store.WorkLeased)
	stDone    = int64(store.WorkDone)
	stParked  = int64(store.WorkParked)
)

func laneKeyOf(lane []byte, id store.WorkID) []byte {
	if len(lane) == 0 {
		return append([]byte{0}, id...)
	}
	return append([]byte{1}, lane...)
}

const workCols = `kind, work_id, part, lane, room_id, seq, session_id, payload, cause, not_before, deadline, max_attempts,
	retain_for, ord, state, attempts, lease_owner, lease_token, lease_until, cursor_pos, parked_reason, last_error,
	created_at, completed_at, lane_key, digest`

type workRow struct {
	store.WorkItem
	laneKey []byte
	digest  []byte
}

type scanner interface{ Scan(dest ...any) error }

func scanWork(s scanner) (workRow, error) {
	var w workRow
	var state int64
	err := s.Scan(&w.Kind, &w.ID, &w.Partition, &w.Lane, &w.Room, &w.Seq, &w.Session, &w.Payload, &w.Cause, &w.NotBefore,
		&w.Deadline, &w.MaxAttempts, &w.RetainFor, &w.Order, &state, &w.Attempts, &w.LeaseOwner, &w.LeaseToken,
		&w.LeaseUntil, &w.Cursor, &w.ParkedReason, &w.LastError, &w.CreatedAt, &w.CompletedAt, &w.laneKey, &w.digest)
	w.State = store.WorkState(state)
	w.Lane, w.Room, w.Session, w.Cursor = nilIfEmpty(w.Lane), nilIfEmpty(w.Room), nilIfEmpty(w.Session), nilIfEmpty(w.Cursor)
	return w, err
}

func (t *tx) getWork(kind string, id []byte, lock string) (*workRow, error) {
	w, err := scanWork(t.row(`SELECT `+workCols+` FROM work WHERE kind = ? AND work_id = ?`+lock, kind, nn(id)))
	found, err := scanErr(err)
	if !found {
		return nil, err
	}
	return &w, nil
}

// lockLane locks a lane row. With skip (claimers) a lane locked by another
// transaction is reported as not found instead of waited for.
func (t *tx) lockLane(kind string, laneKey []byte, skip bool) (bool, error) {
	lock := t.d.forUpdate()
	if skip {
		lock = t.d.skipLocked()
	}
	var n int64
	return scanErr(t.row(`SELECT retained FROM work_lanes WHERE kind = ? AND lane_key = ?`+lock, kind, laneKey).Scan(&n))
}

// bumpLane adds delta to the lane's retained counter (creating and locking
// the lane row) and returns the new value. An emptied lane row is removed.
func (t *tx) bumpLane(kind string, laneKey []byte, delta int64) (int64, error) {
	r, err := t.mutRow(`INSERT INTO work_lanes (kind, lane_key, retained) VALUES (?, ?, ?)
		ON CONFLICT (kind, lane_key) DO UPDATE SET retained = work_lanes.retained + excluded.retained RETURNING retained`, kind, laneKey, delta)
	if err != nil {
		return 0, err
	}
	var v int64
	if err := r.Scan(&v); err != nil {
		return 0, err
	}
	if v <= 0 {
		_, err = t.exec(`DELETE FROM work_lanes WHERE kind = ? AND lane_key = ? AND retained <= 0`, kind, laneKey)
	}
	return v, err
}

// recomputeHead re-establishes the lane head invariant for one lane.
func (t *tx) recomputeHead(kind string, laneKey []byte) error {
	if _, err := t.exec(`UPDATE work SET ready_at = NULL WHERE kind = ? AND lane_key = ? AND ready_at IS NOT NULL`, kind, laneKey); err != nil {
		return err
	}
	_, err := t.exec(`UPDATE work SET ready_at = CASE WHEN state = 2 AND lease_until > not_before THEN lease_until ELSE not_before END
		WHERE kind = ? AND work_id = (SELECT work_id FROM work WHERE kind = ? AND lane_key = ? AND state IN (1, 2) ORDER BY ord LIMIT 1)`,
		kind, kind, laneKey)
	return err
}

// reserveOrds returns n fresh global enqueue orders, ascending.
func (t *tx) reserveOrds(n int) ([]int64, error) {
	out := make([]int64, 0, n)
	if t.d.Postgres {
		rows, err := t.query(`SELECT nextval('lockers_work_ord') FROM generate_series(1, ?::bigint)`, int64(n))
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		for rows.Next() {
			var v int64
			if err := rows.Scan(&v); err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		slices.Sort(out)
		return out, rows.Err()
	}
	r, err := t.mutRow(`INSERT INTO capacity (family, stripe, value) VALUES (?, 0, ?)
		ON CONFLICT (family, stripe) DO UPDATE SET value = capacity.value + excluded.value RETURNING value`, famWorkOrd, int64(n))
	if err != nil {
		return nil, err
	}
	var last int64
	if err := r.Scan(&last); err != nil {
		return nil, err
	}
	for i := range n {
		out = append(out, last-int64(n)+1+int64(i))
	}
	return out, nil
}

// anyWork reports whether any (kind, id) exists.
func (t *tx) anyWork(kind string, ids [][]byte) (bool, error) {
	for start := 0; start < len(ids); start += chunk {
		part := ids[start:min(start+chunk, len(ids))]
		args := []any{kind}
		for _, id := range part {
			args = append(args, id)
		}
		var one int
		found, err := scanErr(t.row(`SELECT 1 FROM work WHERE kind = ? AND work_id IN `+t.d.inList(len(part), "bytea")+` LIMIT 1`, args...).Scan(&one))
		if err != nil || found {
			return found, err
		}
	}
	return false, nil
}

func validSpec(spec store.WorkSpec) bool {
	return !(spec.Kind == "" || len(spec.Kind) > 64 || !store.ValidID(spec.ID) || len(spec.Lane) > 256 ||
		len(spec.Room) > store.MaxIDBytes || len(spec.Session) > store.MaxIDBytes || len(spec.Cause) > 256 ||
		spec.Deadline < 0 || spec.MaxAttempts < 0 || spec.RetainFor < 0)
}

// insertLaneWork inserts new items that all share one (kind, lane), in
// order, enforcing the retained quotas. Identities must be fresh.
func (t *tx) insertLaneWork(specs []store.WorkSpec, now store.UnixMillis) ([]int64, error) {
	kind := specs[0].Kind
	laneKey := laneKeyOf(specs[0].Lane, specs[0].ID)
	n := int64(len(specs))
	lim := t.limits()
	retained, err := t.bumpLane(kind, laneKey, n)
	if err != nil {
		return nil, err
	}
	if retained > lim.MaxRetainedWorkPerLane {
		return nil, store.Quota("retained work per lane")
	}
	if err := t.capAdd(famWork, n, lim.MaxRetainedWork); err != nil {
		return nil, err
	}
	head := retained == n
	if !head {
		var one int
		active, err := scanErr(t.row(`SELECT 1 FROM work WHERE kind = ? AND lane_key = ? AND state IN (1, 2) LIMIT 1`, kind, laneKey).Scan(&one))
		if err != nil {
			return nil, err
		}
		head = !active
	}
	ords, err := t.reserveOrds(len(specs))
	if err != nil {
		return nil, err
	}
	for start := 0; start < len(specs); start += chunk {
		part := specs[start:min(start+chunk, len(specs))]
		args := make([]any, 0, 19*len(part))
		for i, s := range part {
			var ready any
			if head && start+i == 0 {
				ready = int64(s.NotBefore)
			}
			args = append(args, s.Kind, []byte(s.ID), ords[start+i], s.Partition, nn(s.Lane), laneKeyOf(s.Lane, s.ID), nn(s.Room), int64(s.Seq),
				nn(s.Session), nn(s.Payload), store.PayloadDigest(s.Payload), s.Cause, stPending, int64(s.MaxAttempts), int64(s.NotBefore),
				int64(s.Deadline), ready, s.RetainFor, int64(now))
			t.wake(s.Partition)
		}
		if _, err := t.exec(`INSERT INTO work (kind, work_id, ord, part, lane, lane_key, room_id, seq, session_id, payload, digest, cause,
			state, max_attempts, not_before, deadline, ready_at, retain_for, created_at) VALUES `+placeholders(len(part), 19), args...); err != nil {
			return nil, err
		}
	}
	return ords, nil
}

// enqueue inserts work; an existing identity with identical payload is a
// no-op, a different payload is ErrIdentityReuse.
func (t *tx) enqueue(spec store.WorkSpec, now store.UnixMillis) (store.WorkItem, error) {
	if !validSpec(spec) {
		return store.WorkItem{}, store.Invalid("work spec")
	}
	if old, err := t.getWork(spec.Kind, spec.ID, ""); err != nil || old != nil {
		if err != nil {
			return store.WorkItem{}, err
		}
		if !bytes.Equal(old.digest, store.PayloadDigest(spec.Payload)) {
			return store.WorkItem{}, store.ErrIdentityReuse
		}
		return old.WorkItem, nil
	}
	ords, err := t.insertLaneWork([]store.WorkSpec{spec}, now)
	if err != nil {
		return store.WorkItem{}, err
	}
	item := store.WorkItem{WorkSpec: spec, Order: ords[0], State: store.WorkPending, CreatedAt: now}
	item.ID = append(store.WorkID(nil), spec.ID...)
	item.Lane, item.Room, item.Session = nilIfEmpty(cp(spec.Lane)), nilIfEmpty(cp(spec.Room)), nilIfEmpty(cp(spec.Session))
	item.Payload = cp(spec.Payload)
	return item, nil
}

func cp(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append([]byte{}, b...)
}

func (t *tx) EnqueueWork(spec store.WorkSpec, now store.UnixMillis) (store.WorkItem, error) {
	var out store.WorkItem
	err := t.write(func() error {
		w, err := t.enqueue(spec, now)
		out = w
		return err
	})
	return out, err
}

func kindFilter(d *Dialect, kinds []string) (string, []any) {
	if len(kinds) == 0 {
		return "", nil
	}
	args := make([]any, len(kinds))
	for i, k := range kinds {
		args[i] = k
	}
	return ` AND kind IN ` + d.inList(len(kinds), "text"), args
}

func (t *tx) NextDue(partition string, kinds []string) (store.UnixMillis, bool, error) {
	var at store.UnixMillis
	var ok bool
	err := t.read(func() error {
		kf, kargs := kindFilter(t.d, kinds)
		var v *int64
		if err := t.row(`SELECT MIN(ready_at) FROM work WHERE part = ? AND ready_at IS NOT NULL`+kf, append([]any{partition}, kargs...)...).Scan(&v); err != nil {
			return err
		}
		if v != nil {
			at, ok = store.UnixMillis(*v), true
		}
		return nil
	})
	return at, ok, err
}

func newToken(owner string) string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return owner + ":" + hex.EncodeToString(b[:])
}

// park moves an item out of its lane; CompletedAt records the park time.
func (t *tx) park(w *workRow, reason string, now store.UnixMillis) error {
	_, err := t.exec(`UPDATE work SET state = 4, parked_reason = ?, completed_at = ?, lease_owner = '', lease_token = '', lease_until = 0,
		ready_at = NULL WHERE kind = ? AND work_id = ?`, reason, int64(now), w.Kind, []byte(w.ID))
	return err
}

// ClaimDue reads due lane heads in (ready_at, ord) order, locks each lane
// (SKIP LOCKED on PostgreSQL) and walks it in ord order like memstore.
func (t *tx) ClaimDue(req store.ClaimRequest) ([]store.Claim, error) {
	var claims []store.Claim
	err := t.write(func() error {
		claims = nil
		if req.Owner == "" || req.LeaseFor < 1 || req.LeaseFor > 30_000 || req.MaxLanes < 1 || req.MaxLanes > 64 ||
			req.PerLane < 1 || req.PerLane > 64 || req.Now < 0 || req.MaxBytes < 0 ||
			int64(req.Now) > math.MaxInt64-req.LeaseFor {
			return store.Invalid("claim bounds")
		}
		if req.Fence.Epoch != 0 {
			if req.Fence.Partition != req.Partition {
				return store.Invalid("claim fence partition")
			}
			if err := t.checkFence(req.Fence, req.Now); err != nil {
				return err
			}
		}
		budget := req.MaxBytes
		if budget == 0 {
			budget = 16 << 20
		}
		kf, kargs := kindFilter(t.d, req.Kinds)
		visited := map[string]bool{}
		var used int64
		lanes := 0
		var curReady, curOrd *int64
		for lanes < req.MaxLanes {
			q := `SELECT kind, lane_key, ready_at, ord FROM work WHERE part = ? AND ready_at IS NOT NULL AND ready_at <= ?` + kf
			args := append([]any{req.Partition, int64(req.Now)}, kargs...)
			if curReady != nil {
				q += ` AND (ready_at, ord) > (?, ?)`
				args = append(args, *curReady, *curOrd)
			}
			q += ` ORDER BY ready_at, ord LIMIT 64`
			rows, err := t.query(q, args...)
			if err != nil {
				return err
			}
			type head struct {
				kind    string
				laneKey []byte
			}
			var heads []head
			for rows.Next() {
				var h head
				var ready, ord int64
				if err := rows.Scan(&h.kind, &h.laneKey, &ready, &ord); err != nil {
					rows.Close()
					return err
				}
				curReady, curOrd = &ready, &ord
				heads = append(heads, h)
			}
			if err := rows.Close(); err != nil {
				return err
			}
			if len(heads) == 0 {
				break
			}
			for _, h := range heads {
				if lanes == req.MaxLanes {
					break
				}
				lk := h.kind + "\x00" + string(h.laneKey)
				if visited[lk] {
					continue
				}
				visited[lk] = true
				got, err := t.lockLane(h.kind, h.laneKey, true)
				if err != nil {
					return err
				}
				if !got {
					continue
				}
				claimed, stop, err := t.claimLane(h.kind, h.laneKey, req, budget, &used)
				if err != nil {
					return err
				}
				claims = append(claims, claimed...)
				if len(claimed) > 0 {
					lanes++
				}
				if stop {
					return nil
				}
			}
		}
		return nil
	})
	return claims, err
}

// claimLane walks one locked lane. stop reports that the claim byte budget
// is exhausted.
func (t *tx) claimLane(kind string, laneKey []byte, req store.ClaimRequest, budget int64, used *int64) (out []store.Claim, stop bool, err error) {
	changed := false
	defer func() {
		if err == nil && changed {
			err = t.recomputeHead(kind, laneKey)
		}
	}()
	var afterOrd int64 = math.MinInt64
	for {
		rows, err := t.query(`SELECT `+workCols+` FROM work WHERE kind = ? AND lane_key = ? AND state IN (1, 2) AND ord > ? ORDER BY ord LIMIT ?`,
			kind, laneKey, afterOrd, int64(req.PerLane+16))
		if err != nil {
			return nil, false, err
		}
		var page []workRow
		for rows.Next() {
			w, err := scanWork(rows)
			if err != nil {
				rows.Close()
				return nil, false, err
			}
			page = append(page, w)
		}
		if err := rows.Close(); err != nil {
			return nil, false, err
		}
		if len(page) == 0 {
			return out, false, nil
		}
		for i := range page {
			w := &page[i]
			afterOrd = w.Order
			if len(out) == req.PerLane {
				return out, false, nil
			}
			eligible := w.NotBefore <= req.Now && (w.State == store.WorkPending || w.LeaseUntil <= req.Now)
			if !eligible {
				return out, false, nil
			}
			if w.Deadline > 0 && req.Now >= w.Deadline {
				changed = true
				if err := t.park(w, "automatic retry deadline exceeded", req.Now); err != nil {
					return nil, false, err
				}
				continue
			}
			if (w.MaxAttempts > 0 && w.Attempts >= w.MaxAttempts) || w.Attempts == math.MaxInt32 {
				changed = true
				if err := t.park(w, "attempts exhausted", req.Now); err != nil {
					return nil, false, err
				}
				continue
			}
			size := int64(len(w.Payload))
			if size > budget {
				changed = true
				if err := t.park(w, "work exceeds the claim byte budget", req.Now); err != nil {
					return nil, false, err
				}
				continue
			}
			if *used+size > budget {
				return out, true, nil
			}
			w.State = store.WorkLeased
			w.LeaseOwner = req.Owner
			w.LeaseToken = newToken(req.Owner)
			w.LeaseUntil = req.Now + store.UnixMillis(req.LeaseFor)
			w.Attempts++
			if _, err := t.exec(`UPDATE work SET state = 2, lease_owner = ?, lease_token = ?, lease_until = ?, attempts = ? WHERE kind = ? AND work_id = ?`,
				w.LeaseOwner, w.LeaseToken, int64(w.LeaseUntil), int64(w.Attempts), kind, []byte(w.ID)); err != nil {
				return nil, false, err
			}
			changed = true
			*used += size
			out = append(out, store.Claim{Item: w.WorkItem, Token: w.LeaseToken})
		}
	}
}

// leased returns the row if c still holds its lease.
func (t *tx) leased(c store.Claim) (*workRow, error) {
	if c.Token == "" {
		return nil, store.ErrLeaseLost
	}
	w, err := t.getWork(c.Item.Kind, c.Item.ID, "")
	if err != nil {
		return nil, err
	}
	if w == nil || w.State != store.WorkLeased || w.LeaseToken != c.Token {
		return nil, store.ErrLeaseLost
	}
	return w, nil
}

// leasedLocked locks the claim's lane and re-checks the lease under it.
func (t *tx) leasedLocked(c store.Claim) (*workRow, error) {
	w, err := t.leased(c)
	if err != nil {
		return nil, err
	}
	if !t.d.Postgres {
		return w, nil
	}
	if _, err := t.lockLane(w.Kind, w.laneKey, false); err != nil {
		return nil, err
	}
	return t.leased(c)
}

func (t *tx) RenewWork(c store.Claim, now store.UnixMillis, leaseFor int64) error {
	return t.write(func() error {
		if leaseFor < 1 || leaseFor > 30_000 || int64(now) > math.MaxInt64-leaseFor {
			return store.Invalid("lease bounds")
		}
		if c.Token == "" {
			return store.ErrLeaseLost
		}
		until := int64(now) + leaseFor
		res, err := t.exec(`UPDATE work SET lease_until = ?,
			ready_at = CASE WHEN ready_at IS NULL THEN NULL WHEN ? > not_before THEN ? ELSE not_before END
			WHERE kind = ? AND work_id = ? AND state = 2 AND lease_token = ?`, until, until, until, c.Item.Kind, nn(c.Item.ID), c.Token)
		if err != nil {
			return err
		}
		if n, err := affected(res); err != nil || n == 0 {
			if err != nil {
				return err
			}
			return store.ErrLeaseLost
		}
		return nil
	})
}

// settle removes a finished item from its lane: deleted, or kept as done
// (payload dropped) for identity dedup while RetainFor lasts.
func (t *tx) settle(w *workRow, now store.UnixMillis) error {
	if w.RetainFor <= 0 {
		if _, err := t.exec(`DELETE FROM work WHERE kind = ? AND work_id = ?`, w.Kind, []byte(w.ID)); err != nil {
			return err
		}
	} else if _, err := t.exec(`UPDATE work SET state = 3, completed_at = ?, lease_owner = '', lease_token = '', lease_until = 0,
		payload = NULL, cursor_pos = NULL, ready_at = NULL WHERE kind = ? AND work_id = ?`, int64(now), w.Kind, []byte(w.ID)); err != nil {
		return err
	} else {
		t.expiring(now + store.UnixMillis(w.RetainFor))
	}
	if _, err := t.bumpLane(w.Kind, w.laneKey, -1); err != nil {
		return err
	}
	if err := t.capAdd(famWork, -1, 0); err != nil {
		return err
	}
	if w.State == store.WorkParked {
		return nil // parked rows are never lane heads
	}
	return t.recomputeHead(w.Kind, w.laneKey)
}

func (t *tx) CompleteWork(c store.Claim, now store.UnixMillis) error {
	return t.write(func() error {
		w, err := t.leasedLocked(c)
		if err != nil {
			return err
		}
		return t.settle(w, now)
	})
}

// CompleteWorks settles a set of claims with a bounded number of
// statements: lanes locked once each (in key order), the rows read and
// checked per chunk, deleted (or kept as done) per chunk, and each lane's
// counter and head updated once.
func (t *tx) CompleteWorks(cs []store.Claim, now store.UnixMillis) error {
	return t.write(func() error {
		if len(cs) > store.MaxBatchItems {
			return store.Invalid("complete batch too large")
		}
		if len(cs) == 0 {
			return nil
		}
		type laneID struct {
			kind string
			key  string
		}
		lanes := map[laneID]int64{}
		byKind := map[string][]store.Claim{}
		var kinds []string
		seen := map[string]bool{}
		for _, c := range cs {
			if c.Token == "" {
				return store.ErrLeaseLost
			}
			id := c.Item.Kind + "\x00" + string(c.Item.ID)
			if seen[id] {
				return store.Invalid("duplicate claim in complete batch")
			}
			seen[id] = true
			lanes[laneID{c.Item.Kind, string(laneKeyOf(c.Item.Lane, c.Item.ID))}]++
			if byKind[c.Item.Kind] == nil {
				kinds = append(kinds, c.Item.Kind)
			}
			byKind[c.Item.Kind] = append(byKind[c.Item.Kind], c)
		}
		order := make([]laneID, 0, len(lanes))
		for l := range lanes {
			order = append(order, l)
		}
		slices.SortFunc(order, func(a, b laneID) int {
			if a.kind != b.kind {
				if a.kind < b.kind {
					return -1
				}
				return 1
			}
			return bytes.Compare([]byte(a.key), []byte(b.key))
		})
		if t.d.Postgres {
			for _, l := range order {
				if _, err := t.lockLane(l.kind, []byte(l.key), false); err != nil {
					return err
				}
			}
		}
		var expiry store.UnixMillis
		for _, kind := range kinds {
			claims := byKind[kind]
			for start := 0; start < len(claims); start += chunk {
				part := claims[start:min(start+chunk, len(claims))]
				args := make([]any, 0, len(part)+1)
				args = append(args, kind)
				for _, c := range part {
					args = append(args, []byte(c.Item.ID))
				}
				rows, err := t.query(`SELECT work_id, state, lease_token, retain_for, lane_key FROM work WHERE kind = ? AND work_id IN `+
					t.d.inList(len(part), "bytea"), args...)
				if err != nil {
					return err
				}
				type held struct {
					state     int64
					token     string
					retainFor int64
					laneKey   []byte
				}
				got := map[string]held{}
				for rows.Next() {
					var id []byte
					var h held
					if err := rows.Scan(&id, &h.state, &h.token, &h.retainFor, &h.laneKey); err != nil {
						rows.Close()
						return err
					}
					got[string(id)] = h
				}
				if err := rows.Close(); err != nil {
					return err
				}
				var drop, keep []any
				for _, c := range part {
					h, ok := got[string(c.Item.ID)]
					if !ok || h.state != stLeased || h.token != c.Token || !bytes.Equal(h.laneKey, laneKeyOf(c.Item.Lane, c.Item.ID)) {
						return store.ErrLeaseLost
					}
					if h.retainFor <= 0 {
						drop = append(drop, []byte(c.Item.ID))
					} else {
						keep = append(keep, []byte(c.Item.ID))
						if at := now + store.UnixMillis(h.retainFor); expiry == 0 || at < expiry {
							expiry = at
						}
					}
				}
				if len(drop) > 0 {
					if _, err := t.exec(`DELETE FROM work WHERE kind = ? AND work_id IN `+t.d.inList(len(drop), "bytea"),
						append([]any{kind}, drop...)...); err != nil {
						return err
					}
				}
				if len(keep) > 0 {
					if _, err := t.exec(`UPDATE work SET state = 3, completed_at = ?, lease_owner = '', lease_token = '', lease_until = 0,
						payload = NULL, cursor_pos = NULL, ready_at = NULL WHERE kind = ? AND work_id IN `+t.d.inList(len(keep), "bytea"),
						append([]any{int64(now), kind}, keep...)...); err != nil {
						return err
					}
				}
			}
		}
		if expiry != 0 {
			t.expiring(expiry)
		}
		for _, l := range order {
			if _, err := t.bumpLane(l.kind, []byte(l.key), -lanes[l]); err != nil {
				return err
			}
		}
		if err := t.capAdd(famWork, -int64(len(cs)), 0); err != nil {
			return err
		}
		for _, l := range order {
			if err := t.recomputeHead(l.kind, []byte(l.key)); err != nil {
				return err
			}
		}
		return nil
	})
}

func (t *tx) RetryWork(c store.Claim, at store.UnixMillis, reason string) error {
	return t.write(func() error {
		if at < 0 || len(reason) > 1024 {
			return store.Invalid("retry")
		}
		w, err := t.leasedLocked(c)
		if err != nil {
			return err
		}
		if _, err := t.exec(`UPDATE work SET state = 1, lease_owner = '', lease_token = '', lease_until = 0, not_before = ?, last_error = ?
			WHERE kind = ? AND work_id = ?`, int64(at), reason, w.Kind, []byte(w.ID)); err != nil {
			return err
		}
		t.wake(w.Partition)
		return t.recomputeHead(w.Kind, w.laneKey)
	})
}

// ReleaseWork returns an unstarted claim to pending: lease cleared, the
// claim's attempt refunded, not_before, cursor and ord kept.
func (t *tx) ReleaseWork(c store.Claim) error {
	return t.write(func() error {
		w, err := t.leasedLocked(c)
		if err != nil {
			return err
		}
		if _, err := t.exec(`UPDATE work SET state = 1, lease_owner = '', lease_token = '', lease_until = 0,
			attempts = CASE WHEN attempts > 0 THEN attempts - 1 ELSE 0 END
			WHERE kind = ? AND work_id = ?`, w.Kind, []byte(w.ID)); err != nil {
			return err
		}
		t.wake(w.Partition)
		return t.recomputeHead(w.Kind, w.laneKey)
	})
}

func (t *tx) ParkWork(c store.Claim, reason string, now store.UnixMillis) error {
	return t.write(func() error {
		if reason == "" || len(reason) > 1024 {
			return store.Invalid("park reason")
		}
		w, err := t.leasedLocked(c)
		if err != nil {
			return err
		}
		if err := t.park(w, reason, now); err != nil {
			return err
		}
		return t.recomputeHead(w.Kind, w.laneKey)
	})
}

func (t *tx) AdvanceWork(c store.Claim, cursor []byte) error {
	return t.write(func() error {
		if len(cursor) > store.MaxIDBytes {
			return store.Invalid("cursor")
		}
		if c.Token == "" {
			return store.ErrLeaseLost
		}
		res, err := t.exec(`UPDATE work SET cursor_pos = ? WHERE kind = ? AND work_id = ? AND state = 2 AND lease_token = ?`,
			nn(cursor), c.Item.Kind, nn(c.Item.ID), c.Token)
		if err != nil {
			return err
		}
		if n, err := affected(res); err != nil || n == 0 {
			if err != nil {
				return err
			}
			return store.ErrLeaseLost
		}
		return nil
	})
}

// parkedLocked returns a parked item with its lane locked.
func (t *tx) parkedLocked(kind string, id store.WorkID) (*workRow, error) {
	w, err := t.getWork(kind, id, "")
	if err != nil {
		return nil, err
	}
	if w == nil || w.State != store.WorkParked {
		return nil, store.ErrNotFound
	}
	if t.d.Postgres {
		if _, err := t.lockLane(w.Kind, w.laneKey, false); err != nil {
			return nil, err
		}
		if w, err = t.getWork(kind, id, ""); err != nil {
			return nil, err
		}
		if w == nil || w.State != store.WorkParked {
			return nil, store.ErrNotFound
		}
	}
	return w, nil
}

func (t *tx) ReplayParked(kind string, id store.WorkID, now store.UnixMillis, deadline store.UnixMillis) error {
	return t.write(func() error {
		w, err := t.parkedLocked(kind, id)
		if err != nil {
			return err
		}
		if _, err := t.exec(`UPDATE work SET state = 1, attempts = 0, not_before = ?, deadline = ?, parked_reason = '', completed_at = 0
			WHERE kind = ? AND work_id = ?`, int64(now), int64(deadline), kind, []byte(id)); err != nil {
			return err
		}
		t.wake(w.Partition)
		return t.recomputeHead(kind, w.laneKey)
	})
}

func (t *tx) DiscardParked(kind string, id store.WorkID, now store.UnixMillis) error {
	return t.write(func() error {
		w, err := t.parkedLocked(kind, id)
		if err != nil {
			return err
		}
		return t.settle(w, now)
	})
}

func (t *tx) GetWork(kind string, id store.WorkID) (*store.WorkItem, error) {
	var out *store.WorkItem
	err := t.read(func() error {
		w, err := t.getWork(kind, id, "")
		if w != nil {
			out = &w.WorkItem
		}
		return err
	})
	return out, err
}

func (t *tx) ListParked(kind string, after store.WorkID, limit int) ([]store.WorkItem, error) {
	var out []store.WorkItem
	err := t.read(func() error {
		if limit < 1 || limit > 256 {
			return store.Invalid("parked page size")
		}
		q := `SELECT ` + workCols + ` FROM work WHERE state = 4 AND kind = ?`
		args := []any{kind}
		if after != nil {
			q += ` AND work_id > ?`
			args = append(args, []byte(after))
		}
		q += ` ORDER BY work_id LIMIT ?`
		rows, err := t.query(q, append(args, limit)...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			w, err := scanWork(rows)
			if err != nil {
				return err
			}
			out = append(out, w.WorkItem)
		}
		return rows.Err()
	})
	return out, err
}

// deleteSessionWork purges session-tagged work (DestroySession).
func (t *tx) deleteSessionWork(sid []byte) error {
	type lane struct {
		kind string
		key  []byte
	}
	rows, err := t.query(`SELECT DISTINCT kind, lane_key FROM work WHERE session_id = ? AND length(session_id) > 0`, sid)
	if err != nil {
		return err
	}
	var lanes []lane
	for rows.Next() {
		var l lane
		if err := rows.Scan(&l.kind, &l.key); err != nil {
			rows.Close()
			return err
		}
		lanes = append(lanes, l)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if len(lanes) == 0 {
		return nil
	}
	slices.SortFunc(lanes, func(a, b lane) int {
		if a.kind != b.kind {
			if a.kind < b.kind {
				return -1
			}
			return 1
		}
		return bytes.Compare(a.key, b.key)
	})
	for _, l := range lanes {
		if _, err := t.lockLane(l.kind, l.key, false); err != nil {
			return err
		}
	}
	dr, err := t.mutRows(`DELETE FROM work WHERE session_id = ? AND length(session_id) > 0 RETURNING kind, lane_key, state`, sid)
	if err != nil {
		return err
	}
	retained := map[string]int64{}
	var total int64
	for dr.Next() {
		var kind string
		var key []byte
		var state int64
		if err := dr.Scan(&kind, &key, &state); err != nil {
			dr.Close()
			return err
		}
		if state != stDone {
			retained[kind+"\x00"+string(key)]++
			total++
		}
	}
	if err := dr.Close(); err != nil {
		return err
	}
	for _, l := range lanes {
		if n := retained[l.kind+"\x00"+string(l.key)]; n > 0 {
			if _, err := t.bumpLane(l.kind, l.key, -n); err != nil {
				return err
			}
		}
		if err := t.recomputeHead(l.kind, l.key); err != nil {
			return err
		}
	}
	return t.capAdd(famWork, -total, 0)
}

// ---------- recipient resolution ----------

func (t *tx) ResolveGroups(req store.ResolveRequest) (store.Resolution, error) {
	var res store.Resolution
	err := t.read(func() error {
		if req.MaxRecipients < 1 || req.MaxRecipients > 1024 || req.MaxExpansionBytes < 0 {
			return store.Invalid("resolve bounds")
		}
		budget := req.MaxExpansionBytes
		if budget == 0 || budget > maxBatchExpansion {
			budget = maxBatchExpansion
		}
		w, err := t.leased(req.Claim)
		if err != nil {
			return err
		}
		if len(w.Room) == 0 {
			return store.Invalid("work item has no room")
		}
		enforce, err := t.roomEnforces(w.Room)
		if err != nil {
			return err
		}
		q := `SELECT s.session_id FROM subscriptions s JOIN sessions x ON x.session_id = s.session_id
			WHERE s.room_id = ? AND s.since_seq < ?`
		args := []any{[]byte(w.Room), int64(w.Seq)}
		if len(w.Cursor) > 0 {
			q += ` AND s.session_id > ?`
			args = append(args, []byte(w.Cursor))
		}
		if enforce {
			q += ` AND EXISTS (SELECT 1 FROM room_members m WHERE m.room_id = s.room_id AND m.session_id = s.session_id)`
		}
		if req.OwnerOnlyKeyspace != nil {
			// Owner-only keyspace: only subscriptions verified for the whole
			// room or for exactly this keyspace.
			q += ` AND s.owner_verified = ? AND (s.owner_keyspace IS NULL OR s.owner_keyspace = ?)`
			args = append(args, true, *req.OwnerOnlyKeyspace)
		}
		q += ` ORDER BY s.session_id LIMIT ?`
		args = append(args, req.MaxRecipients+1)
		rows, err := t.query(q, args...)
		if err != nil {
			return err
		}
		var eligible [][]byte
		for rows.Next() {
			var sid []byte
			if err := rows.Scan(&sid); err != nil {
				rows.Close()
				return err
			}
			eligible = append(eligible, sid)
		}
		if err := rows.Close(); err != nil {
			return err
		}
		res = store.Resolution{Cursor: cp(w.Cursor), Done: true}
		var used int64
		var page [][]byte
		for _, sid := range eligible {
			cost := store.RecipientExpansionBytes(len(w.Payload), len(sid))
			if cost > budget {
				res = store.Resolution{}
				return store.Quota("recipient expansion exceeds budget")
			}
			if len(page) == req.MaxRecipients || used+cost > budget {
				res.Done = false
				break
			}
			page = append(page, sid)
			used += cost
		}
		if len(page) == 0 {
			return nil
		}
		res.Cursor = cp(page[len(page)-1])
		type gw struct{ node, addr string }
		gws := map[string]gw{}
		args = []any{int64(req.Now)}
		for _, sid := range page {
			args = append(args, sid)
		}
		grows, err := t.query(`SELECT session_id, node_id, node_addr FROM session_gateways WHERE expires_at > ? AND session_id IN `+
			t.d.inList(len(page), "bytea"), args...)
		if err != nil {
			return err
		}
		for grows.Next() {
			var sid []byte
			var g gw
			if err := grows.Scan(&sid, &g.node, &g.addr); err != nil {
				grows.Close()
				return err
			}
			gws[string(sid)] = g
		}
		if err := grows.Close(); err != nil {
			return err
		}
		groups := map[string]*store.RecipientGroup{}
		var nodes []string
		for _, sid := range page {
			g := gws[string(sid)]
			gr, ok := groups[g.node]
			if !ok {
				gr = &store.RecipientGroup{Node: g.node, Addr: g.addr}
				groups[g.node] = gr
				nodes = append(nodes, g.node)
			}
			gr.Sessions = append(gr.Sessions, store.SessionID(sid))
		}
		slices.Sort(nodes)
		for _, n := range nodes {
			res.Groups = append(res.Groups, *groups[n])
		}
		return nil
	})
	return res, err
}
