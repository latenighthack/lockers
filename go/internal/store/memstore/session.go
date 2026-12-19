package memstore

import (
	"bytes"
	"slices"

	"github.com/latenighthack/lockers/go/internal/store"
)

// ---------- subscriptions ----------

func (t *tx) sessionLive(id store.SessionID) error {
	if _, ok := t.st.revoked[string(id)]; ok {
		return store.ErrRevoked
	}
	if _, ok := t.st.sessions[string(id)]; !ok {
		return store.ErrUnknownSession
	}
	return nil
}

func (t *tx) ApplyIntent(in store.SubscriptionIntent, now store.UnixMillis) (store.IntentResult, error) {
	var res store.IntentResult
	err := t.write(func() error {
		if !store.ValidID(in.Session) || !store.ValidID(in.Room) {
			return store.Invalid("intent identity")
		}
		if in.Revision < 0 {
			return store.Invalid("negative intent revision")
		}
		if err := t.sessionLive(in.Session); err != nil {
			return err
		}
		k := pairKey(in.Session, in.Room)
		existing, has := t.st.intents[k]
		floor := int64(0)
		if has {
			floor = existing.Revision
		}
		if in.Revision < floor {
			res = store.IntentResult{Revision: floor, Stale: true}
			return nil
		}
		if in.Revision > 0 && in.Revision == floor && existing.Subscribed != in.Subscribed {
			return store.ErrIdentityReuse
		}
		lim := t.limits()
		if in.Revision > floor {
			if !has {
				var total, owned int64
				for _, v := range t.st.intents {
					total++
					if eq(v.Session, in.Session) {
						owned++
					}
				}
				if total >= lim.MaxIntents || owned >= lim.MaxIntentsPerSession {
					return store.Quota("subscription intents")
				}
			}
			t.st.intents[k] = store.SubscriptionIntent{Session: cp(in.Session), Room: cp(in.Room), Revision: in.Revision, Subscribed: in.Subscribed}
		}
		if in.Subscribed {
			if err := t.authorize(store.Actor{Session: in.Session}, in.Room); err != nil {
				return err
			}
			if _, ok := t.st.subs[k]; !ok {
				var total, perSession, perRoom int64
				for _, s := range t.st.subs {
					total++
					if eq(s.Session, in.Session) {
						perSession++
					}
					if eq(s.Room, in.Room) {
						perRoom++
					}
				}
				if total >= lim.MaxSubscriptions || perSession >= lim.MaxSubscriptionsPerSess || perRoom >= lim.MaxSubscriptionsPerRoom {
					return store.Quota("subscriptions")
				}
				t.st.subs[k] = store.Subscription{Session: cp(in.Session), Room: cp(in.Room), Since: t.st.roomSeq[string(in.Room)]}
			}
			sub := t.st.subs[k]
			sub.Owner = normalizedOwner(in.Owner)
			t.st.subs[k] = sub
		} else {
			delete(t.st.subs, k)
		}
		res = store.IntentResult{Revision: in.Revision}
		return nil
	})
	return res, err
}

func (t *tx) ObserveIntent(session store.SessionID, room store.RoomID, revision int64) (store.IntentResult, error) {
	if err := t.read(); err != nil {
		return store.IntentResult{}, err
	}
	if revision < 0 || !store.ValidID(session) || !store.ValidID(room) {
		return store.IntentResult{}, store.Invalid("observe intent")
	}
	k := pairKey(session, room)
	existing, has := t.st.intents[k]
	floor := int64(0)
	if has {
		floor = existing.Revision
	}
	_, active := t.st.subs[k]
	if revision != floor || (revision > 0 && (!existing.Subscribed || !active)) {
		return store.IntentResult{Revision: floor, Stale: true}, nil
	}
	return store.IntentResult{Revision: floor}, nil
}

func (t *tx) ListSubscribers(room store.RoomID) ([]store.Subscription, error) {
	if err := t.read(); err != nil {
		return nil, err
	}
	out := t.subsWhere(func(s store.Subscription) bool { return eq(s.Room, room) })
	if int64(len(out)) > t.limits().MaxSubscriptionsPerRoom {
		return nil, store.Quota("historical room subscription set")
	}
	return out, nil
}

func (t *tx) ListSubscriptions(session store.SessionID) ([]store.Subscription, error) {
	if err := t.read(); err != nil {
		return nil, err
	}
	out := t.subsWhere(func(s store.Subscription) bool { return eq(s.Session, session) })
	if int64(len(out)) > t.limits().MaxSubscriptionsPerSess {
		return nil, store.Quota("historical session subscription set")
	}
	return out, nil
}

func (t *tx) subsWhere(f func(store.Subscription) bool) []store.Subscription {
	out := []store.Subscription{}
	for _, s := range t.st.subs {
		if f(s) {
			out = append(out, copySub(s))
		}
	}
	slices.SortFunc(out, func(a, b store.Subscription) int {
		if c := bytes.Compare(a.Room, b.Room); c != 0 {
			return c
		}
		return bytes.Compare(a.Session, b.Session)
	})
	return out
}

// ---------- membership ----------

func (t *tx) SetRoomPolicy(room store.RoomID, p store.RoomPolicy) error {
	return t.write(func() error {
		if !store.ValidID(room) {
			return store.Invalid("room id")
		}
		t.st.policies[string(room)] = p
		return nil
	})
}

func (t *tx) AddMember(room store.RoomID, session store.SessionID) error {
	return t.write(func() error {
		if !store.ValidID(room) || !store.ValidID(session) {
			return store.Invalid("member identity")
		}
		if _, ok := t.st.revoked[string(session)]; ok {
			return store.ErrRevoked
		}
		t.st.members[pairKey(room, session)] = struct{}{}
		return nil
	})
}

func (t *tx) RemoveMember(room store.RoomID, session store.SessionID) error {
	return t.write(func() error {
		if !store.ValidID(room) || !store.ValidID(session) {
			return store.Invalid("member identity")
		}
		delete(t.st.members, pairKey(room, session))
		delete(t.st.subs, pairKey(session, room))
		for k, e := range t.st.inbox {
			if eq(e.Session, session) && eq(e.Room, room) {
				delete(t.st.inbox, k)
			}
		}
		return nil
	})
}

func (t *tx) IsMember(room store.RoomID, session store.SessionID) (bool, error) {
	if err := t.read(); err != nil {
		return false, err
	}
	_, ok := t.st.members[pairKey(room, session)]
	return ok, nil
}

// ---------- inbox ----------

const maxBatchExpansion = 64 << 20

func (t *tx) AcceptInboxBatch(items []store.InboxItem, now store.UnixMillis) (store.AcceptResult, error) {
	var res store.AcceptResult
	err := t.write(func() error {
		res = store.AcceptResult{}
		if len(items) > store.MaxBatchItems {
			return store.Invalid("inbox batch too large")
		}
		var expansion int64
		for _, it := range items {
			if !store.ValidID(it.Session) || !store.ValidID(it.Event) || len(it.Room) > store.MaxIDBytes || it.Seq < 0 {
				return store.Invalid("inbox item")
			}
			expansion += store.RecipientExpansionBytes(len(it.Payload), len(it.Session))
			if expansion > maxBatchExpansion {
				return store.Quota("inbox batch expansion")
			}
		}
		live := map[string]error{}
		for _, it := range items {
			sid := string(it.Session)
			if _, done := live[sid]; done {
				continue
			}
			err := t.sessionLive(it.Session)
			if err == store.ErrUnknownSession {
				return err
			}
			live[sid] = err
		}
		type pending struct {
			idx    int
			digest []byte
		}
		var accepted []pending
		firstDigest := map[string][]byte{}
		for i, it := range items {
			ik := pairKey(it.Session, it.Event)
			digest := store.InboxDigest(it.Room, it.Seq, it.Payload)
			if d, ok := firstDigest[ik]; ok {
				if !bytes.Equal(d, digest) {
					return store.ErrIdentityReuse
				}
				res.Duplicates = append(res.Duplicates, i)
				continue
			}
			firstDigest[ik] = digest
			if live[string(it.Session)] != nil {
				res.Skipped = append(res.Skipped, i)
				continue
			}
			if r, ok := t.st.receipts[ik]; ok && r.ExpiresAt > now {
				if !bytes.Equal(r.Digest, digest) {
					return store.ErrIdentityReuse
				}
				res.Duplicates = append(res.Duplicates, i)
				continue
			}
			if e, ok := t.st.inbox[ik]; ok {
				if !bytes.Equal(store.InboxDigest(e.Room, e.Seq, e.Payload), digest) {
					return store.ErrIdentityReuse
				}
				res.Duplicates = append(res.Duplicates, i)
				continue
			}
			if len(it.Room) > 0 && t.authorize(store.Actor{Session: it.Session}, it.Room) != nil {
				res.Skipped = append(res.Skipped, i)
				continue
			}
			accepted = append(accepted, pending{i, digest})
		}
		if len(accepted) == 0 {
			return nil
		}
		lim := t.limits()
		addEvents := map[string]int64{}
		addBytes := map[string]int64{}
		var addTotalBytes int64
		for _, p := range accepted {
			it := items[p.idx]
			b := store.InboxRowBytes(it)
			if b > lim.MaxInboxBytesPerSess {
				return store.Quota("single inbox event exceeds session byte capacity")
			}
			addEvents[string(it.Session)]++
			addBytes[string(it.Session)] += b
			addTotalBytes += b
		}
		var totalEvents, totalBytes, totalReceipts int64
		sessEvents := map[string]int64{}
		sessBytes := map[string]int64{}
		sessReceipts := map[string]int64{}
		for _, e := range t.st.inbox {
			b := store.InboxRowBytes(store.InboxItem{Session: e.Session, Event: e.Event, Room: e.Room, Payload: e.Payload})
			totalEvents++
			totalBytes += b
			sessEvents[string(e.Session)]++
			sessBytes[string(e.Session)] += b
		}
		for _, r := range t.st.receipts {
			totalReceipts++
			sessReceipts[string(r.Session)]++
		}
		if totalEvents+int64(len(accepted)) > lim.MaxInboxEvents {
			return store.Quota("inbox events")
		}
		if totalBytes+addTotalBytes > lim.MaxInboxBytes {
			return store.Quota("inbox bytes")
		}
		if totalReceipts+int64(len(accepted)) > lim.MaxInboxReceipts {
			return store.Quota("inbox receipts")
		}
		for sid, n := range addEvents {
			if sessEvents[sid]+n > lim.MaxInboxEventsPerSess {
				return store.Quota("session inbox events")
			}
			if sessBytes[sid]+addBytes[sid] > lim.MaxInboxBytesPerSess {
				return store.Quota("session inbox bytes")
			}
			if sessReceipts[sid]+n > lim.MaxInboxReceiptsPerSess {
				return store.Quota("session inbox receipts")
			}
		}
		for _, p := range accepted {
			it := items[p.idx]
			ik := pairKey(it.Session, it.Event)
			t.st.inbox[ik] = store.InboxEntry{Session: cp(it.Session), Event: cp(it.Event), Room: cp(it.Room),
				Seq: it.Seq, Payload: cp(it.Payload), AcceptedAt: now}
			t.st.receipts[ik] = store.InboxReceipt{Session: cp(it.Session), Event: cp(it.Event), Digest: p.digest,
				ExpiresAt: now + store.UnixMillis(lim.ReceiptRetention)}
			res.Accepted = append(res.Accepted, p.idx)
		}
		return nil
	})
	return res, err
}

func (t *tx) sessionEntries(session store.SessionID) []store.InboxEntry {
	var out []store.InboxEntry
	for _, e := range t.st.inbox {
		if eq(e.Session, session) {
			out = append(out, e)
		}
	}
	slices.SortFunc(out, func(a, b store.InboxEntry) int { return a.Cursor().Compare(b.Cursor()) })
	return out
}

const maxEnvelopeBytes = 8 << 20

func (t *tx) ReplayInbox(session store.SessionID, after, through *store.InboxCursor, limit int, maxBytes int64) (store.InboxPage, error) {
	if err := t.read(); err != nil {
		return store.InboxPage{}, err
	}
	if !store.ValidID(session) || limit < 1 || limit > 64 || maxBytes < 0 {
		return store.InboxPage{}, store.Invalid("replay bounds")
	}
	if maxBytes == 0 || maxBytes > maxEnvelopeBytes {
		maxBytes = maxEnvelopeBytes
	}
	page := store.InboxPage{Entries: []store.InboxEntry{}}
	var used int64
	for _, e := range t.sessionEntries(session) {
		c := e.Cursor()
		if after != nil && c.Compare(*after) <= 0 {
			continue
		}
		if through != nil && c.Compare(*through) > 0 {
			break
		}
		if len(e.Room) > 0 && t.authorize(store.Actor{Session: session}, e.Room) != nil {
			continue
		}
		size := int64(len(e.Payload)) + 16
		if size > maxBytes {
			if len(page.Entries) == 0 {
				return store.InboxPage{}, store.Quota("inbox event exceeds envelope")
			}
		}
		if len(page.Entries) == limit || used+size > maxBytes {
			last := page.Entries[len(page.Entries)-1].Cursor()
			page.Next = &store.InboxCursor{Seq: last.Seq, Event: cp(last.Event)}
			return page, nil
		}
		page.Entries = append(page.Entries, copyEntry(e))
		used += size
	}
	return page, nil
}

func (t *tx) InboxHighWater(session store.SessionID) (*store.InboxCursor, error) {
	if err := t.read(); err != nil {
		return nil, err
	}
	es := t.sessionEntries(session)
	if len(es) == 0 {
		return nil, nil
	}
	c := es[len(es)-1].Cursor()
	return &store.InboxCursor{Seq: c.Seq, Event: cp(c.Event)}, nil
}

func (t *tx) GetInboxReceipt(session store.SessionID, event store.EventID) (*store.InboxReceipt, error) {
	if err := t.read(); err != nil {
		return nil, err
	}
	r, ok := t.st.receipts[pairKey(session, event)]
	if !ok {
		return nil, nil
	}
	r.Session, r.Event, r.Digest = cp(r.Session), cp(r.Event), cp(r.Digest)
	return &r, nil
}

func (t *tx) Ack(session store.SessionID, events []store.EventID) (int, error) {
	var n int
	err := t.write(func() error {
		n = 0
		if !store.ValidID(session) || len(events) > 256 {
			return store.Invalid("ack frame")
		}
		for _, e := range events {
			if !store.ValidID(e) {
				return store.Invalid("ack event id")
			}
		}
		for _, e := range events {
			k := pairKey(session, e)
			if _, ok := t.st.inbox[k]; ok {
				delete(t.st.inbox, k)
				n++
			}
		}
		return nil
	})
	return n, err
}

// normalizedOwner drops the keyspace of unverified and whole-room
// verifications (as the SQL columns do).
func normalizedOwner(o store.OwnerVerification) store.OwnerVerification {
	if !o.Verified {
		return store.OwnerVerification{}
	}
	if o.WholeRoom {
		return store.OwnerVerification{Verified: true, WholeRoom: true}
	}
	return o
}
