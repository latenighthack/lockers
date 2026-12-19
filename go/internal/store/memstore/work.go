package memstore

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"math"
	"slices"

	"github.com/latenighthack/lockers/go/internal/store"
)

func laneKey(kind string, lane []byte, id store.WorkID) string {
	if len(lane) == 0 {
		return key(str(kind), []byte{0}, id)
	}
	return key(str(kind), []byte{1}, lane)
}

func active(w workRow) bool   { return w.State == store.WorkPending || w.State == store.WorkLeased }
func retained(w workRow) bool { return w.State != store.WorkDone }

// enqueue inserts work; an existing identity with identical payload is a
// no-op, a different payload is ErrIdentityReuse.
func (t *tx) enqueue(spec store.WorkSpec, now store.UnixMillis) (store.WorkItem, error) {
	if spec.Kind == "" || len(spec.Kind) > 64 || !store.ValidID(spec.ID) || len(spec.Lane) > 256 ||
		len(spec.Room) > store.MaxIDBytes || len(spec.Session) > store.MaxIDBytes || len(spec.Cause) > 256 ||
		spec.Deadline < 0 || spec.MaxAttempts < 0 || spec.RetainFor < 0 {
		return store.WorkItem{}, store.Invalid("work spec")
	}
	k := workKey(spec.Kind, spec.ID)
	digest := store.PayloadDigest(spec.Payload)
	if old, ok := t.st.work[k]; ok {
		if !bytes.Equal(old.digest, digest) {
			return store.WorkItem{}, store.ErrIdentityReuse
		}
		return copyWork(old.WorkItem), nil
	}
	lane := laneKey(spec.Kind, spec.Lane, spec.ID)
	var inLane, total int64
	for _, w := range t.st.work {
		if retained(w) {
			total++
			if w.lane == lane {
				inLane++
			}
		}
	}
	lim := t.limits()
	if inLane >= lim.MaxRetainedWorkPerLane {
		return store.WorkItem{}, store.Quota("retained work per lane")
	}
	if total >= lim.MaxRetainedWork {
		return store.WorkItem{}, store.Quota("retained work")
	}
	t.st.workOrder++
	spec.ID, spec.Lane, spec.Room, spec.Session, spec.Payload = cp(spec.ID), cp(spec.Lane), cp(spec.Room), cp(spec.Session), cp(spec.Payload)
	row := workRow{WorkItem: store.WorkItem{WorkSpec: spec, Order: t.st.workOrder, State: store.WorkPending, CreatedAt: now},
		digest: digest, lane: lane}
	t.st.work[k] = row
	return copyWork(row.WorkItem), nil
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

func kindMatch(kinds []string, k string) bool { return len(kinds) == 0 || slices.Contains(kinds, k) }

// lanes groups active rows by lane, each sorted by Order.
func (t *tx) lanes(kinds []string) map[string][]workRow {
	out := map[string][]workRow{}
	for _, w := range t.st.work {
		if active(w) && kindMatch(kinds, w.Kind) {
			out[w.lane] = append(out[w.lane], w)
		}
	}
	for _, rows := range out {
		slices.SortFunc(rows, func(a, b workRow) int { return cmpInt(a.Order, b.Order) })
	}
	return out
}

func cmpInt[T ~int64 | ~int32 | ~int](a, b T) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func (t *tx) NextDue(partition string, kinds []string) (store.UnixMillis, bool, error) {
	if err := t.read(); err != nil {
		return 0, false, err
	}
	var best store.UnixMillis
	found := false
	for _, rows := range t.lanes(kinds) {
		h := rows[0]
		if h.Partition != partition {
			continue
		}
		if d := h.DueAt(); !found || d < best {
			best, found = d, true
		}
	}
	return best, found, nil
}

func (t *tx) newToken(owner string) string {
	t.st.tokens++
	return fmt.Sprintf("%s:%d", owner, t.st.tokens)
}

func (t *tx) park(k string, w workRow, reason string, now store.UnixMillis) {
	w.State = store.WorkParked
	w.CompletedAt = now // park time (WorkItem.CompletedAt doubles as "parked at")
	w.ParkedReason = reason
	w.LeaseOwner, w.LeaseToken, w.LeaseUntil = "", "", 0
	t.st.work[k] = w
}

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
		type head struct {
			lane string
			rows []workRow
		}
		var heads []head
		for lane, rows := range t.lanes(req.Kinds) {
			h := rows[0]
			if h.Partition == req.Partition && h.DueAt() <= req.Now {
				heads = append(heads, head{lane, rows})
			}
		}
		slices.SortFunc(heads, func(a, b head) int {
			if c := cmpInt(a.rows[0].DueAt(), b.rows[0].DueAt()); c != 0 {
				return c
			}
			return cmpInt(a.rows[0].Order, b.rows[0].Order)
		})
		var used int64
		lanes := 0
	outer:
		for _, h := range heads {
			if lanes == req.MaxLanes {
				break
			}
			claimedHere := 0
			for _, w := range h.rows {
				if claimedHere == req.PerLane {
					break
				}
				k := workKey(w.Kind, w.ID)
				eligible := w.NotBefore <= req.Now && (w.State == store.WorkPending || w.LeaseUntil <= req.Now)
				if !eligible {
					break
				}
				if w.Deadline > 0 && req.Now >= w.Deadline {
					t.park(k, w, "automatic retry deadline exceeded", req.Now)
					continue
				}
				if (w.MaxAttempts > 0 && w.Attempts >= w.MaxAttempts) || w.Attempts == math.MaxInt32 {
					t.park(k, w, "attempts exhausted", req.Now)
					continue
				}
				size := int64(len(w.Payload))
				if size > budget {
					t.park(k, w, "work exceeds the claim byte budget", req.Now)
					continue
				}
				if used+size > budget {
					break outer
				}
				w.State = store.WorkLeased
				w.LeaseOwner = req.Owner
				w.LeaseToken = t.newToken(req.Owner)
				w.LeaseUntil = req.Now + store.UnixMillis(req.LeaseFor)
				w.Attempts++
				t.st.work[k] = w
				used += size
				claimedHere++
				claims = append(claims, store.Claim{Item: copyWork(w.WorkItem), Token: w.LeaseToken})
			}
			if claimedHere > 0 {
				lanes++
			}
		}
		return nil
	})
	return claims, err
}

// leased returns the row if c still holds its lease.
func (t *tx) leased(c store.Claim) (string, workRow, error) {
	k := workKey(c.Item.Kind, c.Item.ID)
	w, ok := t.st.work[k]
	if !ok || w.State != store.WorkLeased || w.LeaseToken != c.Token || c.Token == "" {
		return "", workRow{}, store.ErrLeaseLost
	}
	return k, w, nil
}

func (t *tx) RenewWork(c store.Claim, now store.UnixMillis, leaseFor int64) error {
	return t.write(func() error {
		if leaseFor < 1 || leaseFor > 30_000 || int64(now) > math.MaxInt64-leaseFor {
			return store.Invalid("lease bounds")
		}
		k, w, err := t.leased(c)
		if err != nil {
			return err
		}
		w.LeaseUntil = now + store.UnixMillis(leaseFor)
		t.st.work[k] = w
		return nil
	})
}

func (t *tx) settle(k string, w workRow, now store.UnixMillis) {
	if w.RetainFor <= 0 {
		delete(t.st.work, k)
		return
	}
	w.State = store.WorkDone
	w.CompletedAt = now
	w.LeaseOwner, w.LeaseToken, w.LeaseUntil = "", "", 0
	w.Payload = nil
	w.Cursor = nil
	t.st.work[k] = w
}

func (t *tx) CompleteWork(c store.Claim, now store.UnixMillis) error {
	return t.write(func() error {
		k, w, err := t.leased(c)
		if err != nil {
			return err
		}
		t.settle(k, w, now)
		return nil
	})
}

func (t *tx) CompleteWorks(cs []store.Claim, now store.UnixMillis) error {
	return t.write(func() error {
		if len(cs) > store.MaxBatchItems {
			return store.Invalid("complete batch too large")
		}
		seen := map[string]bool{}
		for _, c := range cs {
			k := workKey(c.Item.Kind, c.Item.ID)
			if seen[k] {
				return store.Invalid("duplicate claim in complete batch")
			}
			seen[k] = true
		}
		for _, c := range cs {
			k, w, err := t.leased(c)
			if err != nil {
				return err
			}
			t.settle(k, w, now)
		}
		return nil
	})
}

func (t *tx) RetryWork(c store.Claim, at store.UnixMillis, reason string) error {
	return t.write(func() error {
		if at < 0 || len(reason) > 1024 {
			return store.Invalid("retry")
		}
		k, w, err := t.leased(c)
		if err != nil {
			return err
		}
		w.State = store.WorkPending
		w.LeaseOwner, w.LeaseToken, w.LeaseUntil = "", "", 0
		w.NotBefore = at
		w.LastError = reason
		t.st.work[k] = w
		return nil
	})
}

func (t *tx) ParkWork(c store.Claim, reason string, now store.UnixMillis) error {
	return t.write(func() error {
		if reason == "" || len(reason) > 1024 {
			return store.Invalid("park reason")
		}
		k, w, err := t.leased(c)
		if err != nil {
			return err
		}
		t.park(k, w, reason, now)
		return nil
	})
}

func (t *tx) ReleaseWork(c store.Claim) error {
	return t.write(func() error {
		k, w, err := t.leased(c)
		if err != nil {
			return err
		}
		w.State = store.WorkPending
		w.LeaseOwner, w.LeaseToken, w.LeaseUntil = "", "", 0
		if w.Attempts > 0 {
			w.Attempts--
		}
		t.st.work[k] = w
		return nil
	})
}

func (t *tx) AdvanceWork(c store.Claim, cursor []byte) error {
	return t.write(func() error {
		if len(cursor) > store.MaxIDBytes {
			return store.Invalid("cursor")
		}
		k, w, err := t.leased(c)
		if err != nil {
			return err
		}
		w.Cursor = cp(cursor)
		t.st.work[k] = w
		return nil
	})
}

func (t *tx) ReplayParked(kind string, id store.WorkID, now store.UnixMillis, deadline store.UnixMillis) error {
	return t.write(func() error {
		k := workKey(kind, id)
		w, ok := t.st.work[k]
		if !ok || w.State != store.WorkParked {
			return store.ErrNotFound
		}
		w.State = store.WorkPending
		w.Attempts = 0
		w.NotBefore = now
		w.Deadline = deadline
		w.ParkedReason = ""
		w.CompletedAt = 0
		t.st.work[k] = w
		return nil
	})
}

func (t *tx) DiscardParked(kind string, id store.WorkID, now store.UnixMillis) error {
	return t.write(func() error {
		k := workKey(kind, id)
		w, ok := t.st.work[k]
		if !ok || w.State != store.WorkParked {
			return store.ErrNotFound
		}
		t.settle(k, w, now)
		return nil
	})
}

func (t *tx) GetWork(kind string, id store.WorkID) (*store.WorkItem, error) {
	if err := t.read(); err != nil {
		return nil, err
	}
	w, ok := t.st.work[workKey(kind, id)]
	if !ok {
		return nil, nil
	}
	out := copyWork(w.WorkItem)
	return &out, nil
}

func (t *tx) ListParked(kind string, after store.WorkID, limit int) ([]store.WorkItem, error) {
	if err := t.read(); err != nil {
		return nil, err
	}
	if limit < 1 || limit > 256 {
		return nil, store.Invalid("parked page size")
	}
	var rows []store.WorkItem
	for _, w := range t.st.work {
		if w.State == store.WorkParked && w.Kind == kind && (after == nil || bytes.Compare(w.ID, after) > 0) {
			rows = append(rows, w.WorkItem)
		}
	}
	slices.SortFunc(rows, func(a, b store.WorkItem) int { return bytes.Compare(a.ID, b.ID) })
	if len(rows) > limit {
		rows = rows[:limit]
	}
	out := make([]store.WorkItem, len(rows))
	for i, w := range rows {
		out[i] = copyWork(w)
	}
	return out, nil
}

// ---------- recipient resolution ----------

func (t *tx) ResolveGroups(req store.ResolveRequest) (store.Resolution, error) {
	if err := t.read(); err != nil {
		return store.Resolution{}, err
	}
	if req.MaxRecipients < 1 || req.MaxRecipients > 1024 || req.MaxExpansionBytes < 0 {
		return store.Resolution{}, store.Invalid("resolve bounds")
	}
	budget := req.MaxExpansionBytes
	if budget == 0 || budget > maxBatchExpansion {
		budget = maxBatchExpansion
	}
	_, w, err := t.leased(req.Claim)
	if err != nil {
		return store.Resolution{}, err
	}
	if len(w.Room) == 0 {
		return store.Resolution{}, store.Invalid("work item has no room")
	}
	var eligible []store.SessionID
	for _, s := range t.st.subs {
		if !eq(s.Room, w.Room) || s.Since >= w.Seq {
			continue
		}
		if req.OwnerOnlyKeyspace != nil && !s.Owner.Covers(*req.OwnerOnlyKeyspace) {
			continue
		}
		if len(w.Cursor) > 0 && bytes.Compare(s.Session, w.Cursor) <= 0 {
			continue
		}
		if t.sessionLive(s.Session) != nil || t.authorize(store.Actor{Session: s.Session}, w.Room) != nil {
			continue
		}
		eligible = append(eligible, s.Session)
	}
	slices.SortFunc(eligible, func(a, b store.SessionID) int { return bytes.Compare(a, b) })
	res := store.Resolution{Cursor: cp(w.Cursor), Done: true}
	var used int64
	var page []store.SessionID
	for _, sid := range eligible {
		cost := store.RecipientExpansionBytes(len(w.Payload), len(sid))
		if cost > budget {
			return store.Resolution{}, store.Quota("recipient expansion exceeds budget")
		}
		if len(page) == req.MaxRecipients || used+cost > budget {
			res.Done = false
			break
		}
		page = append(page, sid)
		used += cost
	}
	if len(page) > 0 {
		res.Cursor = cp(page[len(page)-1])
	}
	groups := map[string]*store.RecipientGroup{}
	var nodes []string
	for _, sid := range page {
		node, addr := "", ""
		if g, ok := t.st.gateways[string(sid)]; ok && g.ExpiresAt > req.Now {
			node, addr = g.Node, g.Addr
		}
		gr, ok := groups[node]
		if !ok {
			gr = &store.RecipientGroup{Node: node, Addr: addr}
			groups[node] = gr
			nodes = append(nodes, node)
		}
		gr.Sessions = append(gr.Sessions, cp(sid))
	}
	slices.Sort(nodes)
	for _, n := range nodes {
		res.Groups = append(res.Groups, *groups[n])
	}
	return res, nil
}

// ---------- ownership ----------

func (t *tx) ClaimPartition(partition, node, addr string, now store.UnixMillis, ttl int64) (store.Owner, error) {
	var out store.Owner
	err := t.write(func() error {
		if partition == "" || len(partition) > 256 || node == "" || addr == "" || ttl <= 0 || int64(now) > math.MaxInt64-ttl {
			return store.Invalid("claim partition")
		}
		expires := now + store.UnixMillis(ttl)
		cur, ok := t.st.owners[partition]
		switch {
		case !ok:
			if int64(len(t.st.owners)) >= t.limits().MaxPartitions {
				return store.Quota("partition claims")
			}
			cur = store.Owner{Partition: partition, Node: node, Addr: addr, Epoch: 1, ExpiresAt: expires}
			t.voidLeases(partition)
		case cur.Node == node && cur.ExpiresAt > now:
			cur.Addr, cur.ExpiresAt = addr, expires
		case cur.ExpiresAt <= now:
			cur = store.Owner{Partition: partition, Node: node, Addr: addr, Epoch: cur.Epoch + 1, ExpiresAt: expires}
			t.voidLeases(partition)
		default:
			out = cur
			return nil
		}
		t.st.owners[partition] = cur
		out = cur
		return nil
	})
	return out, err
}

// voidLeases returns every leased item of partition to pending with its
// token cleared (a new epoch was taken); the attempt stays counted.
func (t *tx) voidLeases(partition string) {
	for k, w := range t.st.work {
		if w.Partition == partition && w.State == store.WorkLeased {
			w.State = store.WorkPending
			w.LeaseOwner, w.LeaseToken, w.LeaseUntil = "", "", 0
			t.st.work[k] = w
		}
	}
}

func (t *tx) RenewPartitions(node string, now store.UnixMillis, ttl int64) ([]string, error) {
	var out []string
	err := t.write(func() error {
		out = []string{}
		if node == "" || ttl <= 0 {
			return store.Invalid("renew partitions")
		}
		for p, o := range t.st.owners {
			if o.Node == node && o.ExpiresAt > now {
				o.ExpiresAt = now + store.UnixMillis(ttl)
				t.st.owners[p] = o
				out = append(out, p)
			}
		}
		slices.Sort(out)
		return nil
	})
	return out, err
}

func (t *tx) ReleasePartition(partition, node string) error {
	return t.write(func() error {
		if o, ok := t.st.owners[partition]; ok && o.Node == node {
			o.ExpiresAt = 0
			t.st.owners[partition] = o
		}
		return nil
	})
}

func (t *tx) LookupPartition(partition string) (*store.Owner, error) {
	if err := t.read(); err != nil {
		return nil, err
	}
	o, ok := t.st.owners[partition]
	if !ok {
		return nil, nil
	}
	return &o, nil
}

// ---------- gateway directory ----------

func (t *tx) PutGateway(e store.GatewayEntry) error {
	return t.write(func() error {
		if !store.ValidID(e.Session) || e.Node == "" || e.Addr == "" || len(e.Attachment) > 128 {
			return store.Invalid("gateway entry")
		}
		e.Session = cp(e.Session)
		t.st.gateways[string(e.Session)] = e
		return nil
	})
}

func (t *tx) RenewGateways(node string, now store.UnixMillis, ttl int64) ([]store.SessionID, error) {
	var out []store.SessionID
	err := t.write(func() error {
		out = []store.SessionID{}
		if node == "" || ttl <= 0 {
			return store.Invalid("renew gateways")
		}
		for k, g := range t.st.gateways {
			if g.Node == node && g.ExpiresAt > now {
				g.ExpiresAt = now + store.UnixMillis(ttl)
				t.st.gateways[k] = g
				out = append(out, cp(g.Session))
			}
		}
		slices.SortFunc(out, func(a, b store.SessionID) int { return bytes.Compare(a, b) })
		return nil
	})
	return out, err
}

func (t *tx) DeleteGateway(session store.SessionID, node, attachment string) error {
	return t.write(func() error {
		g, ok := t.st.gateways[string(session)]
		if ok && g.Node == node && (attachment == "" || g.Attachment == attachment) {
			delete(t.st.gateways, string(session))
		}
		return nil
	})
}

func (t *tx) LookupGateway(session store.SessionID, now store.UnixMillis) (*store.GatewayEntry, error) {
	if err := t.read(); err != nil {
		return nil, err
	}
	g, ok := t.st.gateways[string(session)]
	if !ok || g.ExpiresAt <= now {
		return nil, nil
	}
	g.Session = cp(g.Session)
	return &g, nil
}

// ---------- push credentials ----------

func credDigest(reg []byte) []byte {
	h := sha256.New()
	if reg == nil {
		h.Write([]byte{0})
	} else {
		h.Write([]byte{1})
		h.Write(reg)
	}
	return h.Sum(nil)
}

func (t *tx) ApplyPushCredential(session store.SessionID, backend int32, reg []byte, revision int64) (bool, error) {
	var ok bool
	err := t.write(func() error {
		ok = false
		if !store.ValidID(session) {
			return store.Invalid("session id")
		}
		if _, r := t.st.revoked[string(session)]; r {
			return store.ErrRevoked
		}
		if revision < 0 || backend < 1 || backend > 3 {
			return nil
		}
		k := key(session, i64(int64(backend)))
		old, has := t.st.pushCreds[k]
		digest := credDigest(reg)
		if has && (revision < old.revision || (revision == 0 && old.revision > 0)) {
			return nil
		}
		if revision > 0 && has && old.revision == revision {
			ok = !old.invalidated && old.registered == (reg != nil) && bytes.Equal(old.digest, digest)
			return nil
		}
		if reg == nil {
			delete(t.st.pushRegs, k)
		} else {
			t.st.pushRegs[k] = store.PushRegistration{Backend: backend, Registration: cp(reg)}
		}
		if revision > 0 {
			t.st.pushCreds[k] = pushCred{revision: revision, digest: digest, registered: reg != nil}
		}
		ok = true
		return nil
	})
	return ok, err
}

func (t *tx) InvalidatePushCredential(session store.SessionID, backend int32, reg []byte) (bool, error) {
	var ok bool
	err := t.write(func() error {
		ok = false
		k := key(session, i64(int64(backend)))
		cur, has := t.st.pushRegs[k]
		if !has || !bytes.Equal(cur.Registration, reg) {
			return nil
		}
		delete(t.st.pushRegs, k)
		if c, has := t.st.pushCreds[k]; has {
			c.invalidated = true
			t.st.pushCreds[k] = c
		}
		ok = true
		return nil
	})
	return ok, err
}

func (t *tx) GetPushRegistrations(session store.SessionID) ([]store.PushRegistration, error) {
	if err := t.read(); err != nil {
		return nil, err
	}
	out := []store.PushRegistration{}
	for k, r := range t.st.pushRegs {
		if pushSession(k) == string(session) {
			out = append(out, store.PushRegistration{Backend: r.Backend, Registration: cp(r.Registration)})
		}
	}
	slices.SortFunc(out, func(a, b store.PushRegistration) int { return cmpInt(a.Backend, b.Backend) })
	return out, nil
}

// ---------- snapshots ----------

func snapshotBytes(l store.SnapshotLease) int64 {
	var n int64
	for _, p := range l.Pages {
		n += int64(len(p))
	}
	return n
}

func (t *tx) PutSnapshot(l store.SnapshotLease, now store.UnixMillis) error {
	return t.write(func() error {
		if len(l.Token) != 32 || len(l.Binding) != 32 || !store.ValidID(l.Room) || len(l.Session) > store.MaxIDBytes ||
			len(l.Pages) == 0 || l.Expiry <= now {
			return store.Invalid("snapshot lease")
		}
		if _, ok := t.st.snapshots[string(l.Token)]; ok {
			return store.ErrIdentityReuse
		}
		for k, s := range t.st.snapshots {
			if s.Expiry <= now {
				delete(t.st.snapshots, k)
			}
		}
		lim := t.limits()
		var count, inRoom, total int64
		for _, s := range t.st.snapshots {
			count++
			total += snapshotBytes(s)
			if eq(s.Room, l.Room) {
				inRoom++
			}
		}
		if count >= lim.MaxSnapshotLeases || inRoom >= lim.MaxSnapshotLeasesRoom || total+snapshotBytes(l) > lim.MaxSnapshotBytes {
			return store.Quota("snapshot leases")
		}
		pages := make([][]byte, len(l.Pages))
		for i, p := range l.Pages {
			pages[i] = cp(p)
		}
		t.st.snapshots[string(l.Token)] = store.SnapshotLease{Token: cp(l.Token), Binding: cp(l.Binding), Room: cp(l.Room),
			Session: cp(l.Session), Expiry: l.Expiry, Pages: pages}
		return nil
	})
}

func (t *tx) GetSnapshotPage(token []byte, index int, binding []byte, now store.UnixMillis) ([]byte, error) {
	if err := t.read(); err != nil {
		return nil, err
	}
	s, ok := t.st.snapshots[string(token)]
	if !ok || s.Expiry <= now || index < 1 || index > len(s.Pages) {
		return nil, store.ErrNotFound
	}
	if !bytes.Equal(s.Binding, binding) {
		return nil, store.Invalid("foreign snapshot page")
	}
	return cp(s.Pages[index-1]), nil
}

// ---------- retention ----------

type expiring struct {
	at  store.UnixMillis
	tbl byte
	key string
}

func (t *tx) expirations() []expiring {
	var out []expiring
	for k, r := range t.st.receipts {
		out = append(out, expiring{r.ExpiresAt, 0, k})
	}
	for k, w := range t.st.work {
		if w.State == store.WorkDone {
			at := w.CompletedAt + store.UnixMillis(w.RetainFor)
			out = append(out, expiring{at, 1, k})
		}
	}
	for k, o := range t.st.outcomes {
		out = append(out, expiring{o.ExpiresAt, 2, k})
	}
	for k, p := range t.st.proofs {
		out = append(out, expiring{p.ExpiresAt, 3, k})
	}
	for k, s := range t.st.snapshots {
		out = append(out, expiring{s.Expiry, 4, k})
	}
	slices.SortFunc(out, func(a, b expiring) int {
		if c := cmpInt(a.at, b.at); c != 0 {
			return c
		}
		if a.tbl != b.tbl {
			return int(a.tbl) - int(b.tbl)
		}
		return bytes.Compare([]byte(a.key), []byte(b.key))
	})
	return out
}

func (t *tx) PruneExpired(now store.UnixMillis, limit int) (int, error) {
	var n int
	err := t.write(func() error {
		n = 0
		if limit < 1 || limit > 4096 {
			return store.Invalid("prune limit")
		}
		for _, e := range t.expirations() {
			if e.at > now || n == limit {
				break
			}
			switch e.tbl {
			case 0:
				delete(t.st.receipts, e.key)
			case 1:
				delete(t.st.work, e.key)
			case 2:
				delete(t.st.outcomes, e.key)
			case 3:
				delete(t.st.proofs, e.key)
			case 4:
				delete(t.st.snapshots, e.key)
			}
			n++
		}
		return nil
	})
	return n, err
}

func (t *tx) NextExpiry() (store.UnixMillis, bool, error) {
	if err := t.read(); err != nil {
		return 0, false, err
	}
	es := t.expirations()
	if len(es) == 0 {
		return 0, false, nil
	}
	return es[0].at, true, nil
}
