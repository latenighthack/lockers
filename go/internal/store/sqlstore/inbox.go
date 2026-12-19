package sqlstore

import (
	"bytes"
	"slices"

	"github.com/latenighthack/lockers/go/internal/store"
)

const maxBatchExpansion = 64 << 20

type ledger struct{ events, bytes, receipts int64 }

func pairKey(a, b []byte) string {
	return string(append(append([]byte{byte(len(a) >> 8), byte(len(a))}, a...), b...))
}

// AcceptInboxBatch share-locks the recipients' session rows (DestroySession
// waits) and locks their inbox_ledger rows FOR UPDATE in session order, so
// per-session dedup and quotas see the latest committed inbox.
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
		if len(items) == 0 {
			return nil
		}
		var sessions [][]byte
		seenS := map[string]bool{}
		for _, it := range items {
			if !seenS[string(it.Session)] {
				seenS[string(it.Session)] = true
				sessions = append(sessions, it.Session)
			}
		}
		slices.SortFunc(sessions, bytes.Compare)
		live, err := t.idSet(`SELECT session_id FROM sessions WHERE session_id IN `+t.d.inList(len(sessions), "bytea")+` ORDER BY session_id`+t.d.forShare(), sessions)
		if err != nil {
			return err
		}
		var notLive [][]byte
		for _, s := range sessions {
			if !live[string(s)] {
				notLive = append(notLive, s)
			}
		}
		revoked := map[string]bool{}
		if len(notLive) > 0 {
			if revoked, err = t.idSet(`SELECT session_id FROM revoked_sessions WHERE session_id IN `+t.d.inList(len(notLive), "bytea"), notLive); err != nil {
				return err
			}
			for _, it := range items {
				if !live[string(it.Session)] && !revoked[string(it.Session)] {
					return store.ErrUnknownSession
				}
			}
		}
		var liveIDs [][]byte
		for _, s := range sessions {
			if live[string(s)] {
				liveIDs = append(liveIDs, s)
			}
		}
		ledgers := map[string]*ledger{}
		if len(liveIDs) > 0 {
			args := make([]any, len(liveIDs))
			for i, s := range liveIDs {
				args[i] = s
			}
			rows, err := t.query(`SELECT session_id, events, bytes, receipts FROM inbox_ledger WHERE session_id IN `+t.d.inList(len(liveIDs), "bytea")+
				` ORDER BY session_id`+t.d.forUpdate(), args...)
			if err != nil {
				return err
			}
			for rows.Next() {
				var sid []byte
				var l ledger
				if err := rows.Scan(&sid, &l.events, &l.bytes, &l.receipts); err != nil {
					rows.Close()
					return err
				}
				ledgers[string(sid)] = &l
			}
			if err := rows.Close(); err != nil {
				return err
			}
		}
		// Existing receipts and pending rows of the offered identities.
		var probe []store.InboxItem
		for _, it := range items {
			if live[string(it.Session)] {
				probe = append(probe, it)
			}
		}
		receipts := map[string]store.InboxReceipt{}
		pending := map[string][]byte{} // digest of pending rows without a live receipt
		for start := 0; start < len(probe); start += chunk {
			part := probe[start:min(start+chunk, len(probe))]
			args := make([]any, 0, 2*len(part))
			for _, it := range part {
				args = append(args, []byte(it.Session), []byte(it.Event))
			}
			rows, err := t.query(`SELECT session_id, event_id, digest, expires_at FROM inbox_receipts WHERE (session_id, event_id) IN `+
				t.d.valuesList(len(part), "bytea", "bytea"), args...)
			if err != nil {
				return err
			}
			for rows.Next() {
				var r store.InboxReceipt
				if err := rows.Scan(&r.Session, &r.Event, &r.Digest, &r.ExpiresAt); err != nil {
					rows.Close()
					return err
				}
				receipts[pairKey(r.Session, r.Event)] = r
			}
			if err := rows.Close(); err != nil {
				return err
			}
			rows, err = t.query(`SELECT session_id, event_id, room_id, seq, payload FROM inbox WHERE (session_id, event_id) IN `+
				t.d.valuesList(len(part), "bytea", "bytea"), args...)
			if err != nil {
				return err
			}
			for rows.Next() {
				var s, e, room, payload []byte
				var seq store.RoomSeq
				if err := rows.Scan(&s, &e, &room, &seq, &payload); err != nil {
					rows.Close()
					return err
				}
				pending[pairKey(s, e)] = store.InboxDigest(room, seq, payload)
			}
			if err := rows.Close(); err != nil {
				return err
			}
		}
		// Membership of enforcing rooms.
		enforcing := map[string]bool{}
		var rooms [][]byte
		seenR := map[string]bool{}
		for _, it := range probe {
			if len(it.Room) > 0 && !seenR[string(it.Room)] {
				seenR[string(it.Room)] = true
				rooms = append(rooms, it.Room)
			}
		}
		if len(rooms) > 0 {
			if enforcing, err = t.idSet(`SELECT room_id FROM rooms WHERE enforce_membership = TRUE AND room_id IN `+t.d.inList(len(rooms), "bytea"), rooms); err != nil {
				return err
			}
		}
		members := map[string]bool{}
		if len(enforcing) > 0 {
			var pairs []store.InboxItem
			for _, it := range probe {
				if enforcing[string(it.Room)] {
					pairs = append(pairs, it)
				}
			}
			for start := 0; start < len(pairs); start += chunk {
				part := pairs[start:min(start+chunk, len(pairs))]
				args := make([]any, 0, 2*len(part))
				for _, it := range part {
					args = append(args, []byte(it.Room), []byte(it.Session))
				}
				rows, err := t.query(`SELECT room_id, session_id FROM room_members WHERE (room_id, session_id) IN `+
					t.d.valuesList(len(part), "bytea", "bytea"), args...)
				if err != nil {
					return err
				}
				for rows.Next() {
					var r, s []byte
					if err := rows.Scan(&r, &s); err != nil {
						rows.Close()
						return err
					}
					members[pairKey(r, s)] = true
				}
				if err := rows.Close(); err != nil {
					return err
				}
			}
		}

		type acc struct {
			idx        int
			digest     []byte
			newReceipt bool
		}
		var accepted []acc
		first := map[string][]byte{}
		for i, it := range items {
			ik := pairKey(it.Session, it.Event)
			digest := store.InboxDigest(it.Room, it.Seq, it.Payload)
			if d, ok := first[ik]; ok {
				if !bytes.Equal(d, digest) {
					return store.ErrIdentityReuse
				}
				res.Duplicates = append(res.Duplicates, i)
				continue
			}
			first[ik] = digest
			if !live[string(it.Session)] {
				res.Skipped = append(res.Skipped, i)
				continue
			}
			r, hasReceipt := receipts[ik]
			if hasReceipt && r.ExpiresAt > now {
				if !bytes.Equal(r.Digest, digest) {
					return store.ErrIdentityReuse
				}
				res.Duplicates = append(res.Duplicates, i)
				continue
			}
			if d, ok := pending[ik]; ok {
				if !bytes.Equal(d, digest) {
					return store.ErrIdentityReuse
				}
				res.Duplicates = append(res.Duplicates, i)
				continue
			}
			if len(it.Room) > 0 && enforcing[string(it.Room)] && !members[pairKey(it.Room, it.Session)] {
				res.Skipped = append(res.Skipped, i)
				continue
			}
			accepted = append(accepted, acc{i, digest, !hasReceipt})
		}
		if len(accepted) == 0 {
			return nil
		}
		lim := t.limits()
		add := map[string]*ledger{}
		var addEvents, addBytes, addReceipts int64
		for _, a := range accepted {
			it := items[a.idx]
			b := store.InboxRowBytes(it)
			if b > lim.MaxInboxBytesPerSess {
				return store.Quota("single inbox event exceeds session byte capacity")
			}
			l := add[string(it.Session)]
			if l == nil {
				l = &ledger{}
				add[string(it.Session)] = l
			}
			l.events++
			l.bytes += b
			addEvents++
			addBytes += b
			if a.newReceipt {
				l.receipts++
				addReceipts++
			}
		}
		for sid, n := range add {
			cur := ledgers[sid]
			if cur == nil {
				cur = &ledger{}
			}
			if cur.events+n.events > lim.MaxInboxEventsPerSess {
				return store.Quota("session inbox events")
			}
			if cur.bytes+n.bytes > lim.MaxInboxBytesPerSess {
				return store.Quota("session inbox bytes")
			}
			if cur.receipts+n.receipts > lim.MaxInboxReceiptsPerSess {
				return store.Quota("session inbox receipts")
			}
		}
		if err := t.capAddMany(capDelta{famInboxEvents, addEvents, lim.MaxInboxEvents},
			capDelta{famInboxBytes, addBytes, lim.MaxInboxBytes}, capDelta{famInboxReceipts, addReceipts, lim.MaxInboxReceipts}); err != nil {
			return err
		}
		for start := 0; start < len(accepted); start += chunk {
			part := accepted[start:min(start+chunk, len(accepted))]
			rowArgs := make([]any, 0, 7*len(part))
			recArgs := make([]any, 0, 4*len(part))
			for _, a := range part {
				it := items[a.idx]
				rowArgs = append(rowArgs, []byte(it.Session), int64(it.Seq), []byte(it.Event), nn(it.Room), nn(it.Payload), store.InboxRowBytes(it), int64(now))
				recArgs = append(recArgs, []byte(it.Session), []byte(it.Event), a.digest, int64(now)+lim.ReceiptRetention)
			}
			if _, err := t.exec(`INSERT INTO inbox (session_id, seq, event_id, room_id, payload, bytes, accepted_at) VALUES `+placeholders(len(part), 7), rowArgs...); err != nil {
				return err
			}
			if _, err := t.exec(`INSERT INTO inbox_receipts (session_id, event_id, digest, expires_at) VALUES `+placeholders(len(part), 4)+`
				ON CONFLICT (session_id, event_id) DO UPDATE SET digest = excluded.digest, expires_at = excluded.expires_at`, recArgs...); err != nil {
				return err
			}
			t.expiring(now + store.UnixMillis(lim.ReceiptRetention))
		}
		sids := make([]string, 0, len(add))
		for sid := range add {
			sids = append(sids, sid)
		}
		slices.Sort(sids)
		// One multi-row upsert per chunk of sessions (in session order, the
		// order the rows were locked in).
		for start := 0; start < len(sids); start += chunk {
			part := sids[start:min(start+chunk, len(sids))]
			args := make([]any, 0, 4*len(part))
			for _, sid := range part {
				n := add[sid]
				args = append(args, []byte(sid), n.events, n.bytes, n.receipts)
			}
			if _, err := t.exec(`INSERT INTO inbox_ledger (session_id, events, bytes, receipts) VALUES `+placeholders(len(part), 4)+`
				ON CONFLICT (session_id) DO UPDATE SET events = inbox_ledger.events + excluded.events,
				bytes = inbox_ledger.bytes + excluded.bytes, receipts = inbox_ledger.receipts + excluded.receipts`, args...); err != nil {
				return err
			}
		}
		for _, a := range accepted {
			res.Accepted = append(res.Accepted, a.idx)
		}
		return nil
	})
	return res, err
}

// idSet runs q with ids as arguments and returns the set of returned ids.
func (t *tx) idSet(q string, ids [][]byte) (map[string]bool, error) {
	out := map[string]bool{}
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	rows, err := t.query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id []byte
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out[string(id)] = true
	}
	return out, rows.Err()
}

// purgeInbox deletes a session's pending rows matching cond and releases
// their ledger charge.
func (t *tx) purgeInbox(sid []byte, cond string, args ...any) (int64, error) {
	var l ledger
	if _, err := scanErr(t.row(`SELECT events FROM inbox_ledger WHERE session_id = ?`+t.d.forUpdate(), sid).Scan(&l.events)); err != nil {
		return 0, err
	}
	rows, err := t.mutRows(`DELETE FROM inbox WHERE session_id = ? AND `+cond+` RETURNING bytes`, append([]any{sid}, args...)...)
	if err != nil {
		return 0, err
	}
	var n, size int64
	for rows.Next() {
		var b int64
		if err := rows.Scan(&b); err != nil {
			rows.Close()
			return 0, err
		}
		n++
		size += b
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}
	if n == 0 {
		return 0, nil
	}
	if _, err := t.exec(`UPDATE inbox_ledger SET events = events - ?, bytes = bytes - ? WHERE session_id = ?`, n, size, sid); err != nil {
		return 0, err
	}
	if err := t.capAdd(famInboxEvents, -n, 0); err != nil {
		return 0, err
	}
	return n, t.capAdd(famInboxBytes, -size, 0)
}

const maxEnvelopeBytes = 8 << 20

func (t *tx) ReplayInbox(session store.SessionID, after, through *store.InboxCursor, limit int, maxBytes int64) (store.InboxPage, error) {
	var page store.InboxPage
	err := t.read(func() error {
		if !store.ValidID(session) || limit < 1 || limit > 64 || maxBytes < 0 {
			return store.Invalid("replay bounds")
		}
		if maxBytes == 0 || maxBytes > maxEnvelopeBytes {
			maxBytes = maxEnvelopeBytes
		}
		q := `SELECT i.seq, i.event_id, i.room_id, i.payload, i.accepted_at FROM inbox i WHERE i.session_id = ?`
		args := []any{[]byte(session)}
		if after != nil {
			q += ` AND (i.seq, i.event_id) > (?, ?)`
			args = append(args, int64(after.Seq), nn(after.Event))
		}
		if through != nil {
			q += ` AND (i.seq, i.event_id) <= (?, ?)`
			args = append(args, int64(through.Seq), nn(through.Event))
		}
		q += ` AND (length(i.room_id) = 0
			OR NOT EXISTS (SELECT 1 FROM rooms r WHERE r.room_id = i.room_id AND r.enforce_membership = TRUE)
			OR EXISTS (SELECT 1 FROM room_members m WHERE m.room_id = i.room_id AND m.session_id = i.session_id))
			ORDER BY i.seq, i.event_id LIMIT ?`
		args = append(args, limit+1)
		rows, err := t.query(q, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		page = store.InboxPage{Entries: []store.InboxEntry{}}
		var used int64
		for rows.Next() {
			e := store.InboxEntry{Session: append(store.SessionID(nil), session...)}
			if err := rows.Scan(&e.Seq, &e.Event, &e.Room, &e.Payload, &e.AcceptedAt); err != nil {
				return err
			}
			e.Room = nilIfEmpty(e.Room)
			if e.Payload == nil {
				e.Payload = []byte{}
			}
			size := int64(len(e.Payload)) + 16
			if size > maxBytes && len(page.Entries) == 0 {
				page = store.InboxPage{}
				return store.Quota("inbox event exceeds envelope")
			}
			if len(page.Entries) == limit || used+size > maxBytes {
				last := page.Entries[len(page.Entries)-1].Cursor()
				page.Next = &store.InboxCursor{Seq: last.Seq, Event: append(store.EventID(nil), last.Event...)}
				return nil
			}
			page.Entries = append(page.Entries, e)
			used += size
		}
		return rows.Err()
	})
	return page, err
}

func (t *tx) InboxHighWater(session store.SessionID) (*store.InboxCursor, error) {
	var out *store.InboxCursor
	err := t.read(func() error {
		var c store.InboxCursor
		found, err := scanErr(t.row(`SELECT seq, event_id FROM inbox WHERE session_id = ? ORDER BY seq DESC, event_id DESC LIMIT 1`, nn(session)).
			Scan(&c.Seq, &c.Event))
		if found {
			out = &c
		}
		return err
	})
	return out, err
}

func (t *tx) GetInboxReceipt(session store.SessionID, event store.EventID) (*store.InboxReceipt, error) {
	var out *store.InboxReceipt
	err := t.read(func() error {
		r := store.InboxReceipt{Session: append(store.SessionID(nil), session...), Event: append(store.EventID(nil), event...)}
		found, err := scanErr(t.row(`SELECT digest, expires_at FROM inbox_receipts WHERE session_id = ? AND event_id = ?`, nn(session), nn(event)).
			Scan(&r.Digest, &r.ExpiresAt))
		if found {
			out = &r
		}
		return err
	})
	return out, err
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
		if len(events) == 0 {
			return nil
		}
		args := make([]any, len(events))
		for i, e := range events {
			args[i] = []byte(e)
		}
		removed, err := t.purgeInbox(session, `event_id IN `+t.d.inList(len(events), "bytea"), args...)
		n = int(removed)
		return err
	})
	return n, err
}
