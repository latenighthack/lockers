package sqlstore

import (
	"bytes"
	"crypto/sha256"
	"math"
	"slices"
	"strings"

	"github.com/latenighthack/lockers/go/internal/store"
)

// ---------- ownership ----------

// ClaimPartition locks the owner row FOR UPDATE. A missing row is inserted
// with ON CONFLICT DO NOTHING; losing that race re-reads the winner's row.
func (t *tx) ClaimPartition(partition, node, addr string, now store.UnixMillis, ttl int64) (store.Owner, error) {
	var out store.Owner
	err := t.write(func() error {
		if partition == "" || len(partition) > 256 || node == "" || addr == "" || ttl <= 0 || int64(now) > math.MaxInt64-ttl {
			return store.Invalid("claim partition")
		}
		expires := now + store.UnixMillis(ttl)
		for {
			var cur store.Owner
			found, err := scanErr(t.row(`SELECT part, node_id, node_addr, epoch, expires_at FROM partition_owners WHERE part = ?`+t.d.forUpdate(), partition).
				Scan(&cur.Partition, &cur.Node, &cur.Addr, &cur.Epoch, &cur.ExpiresAt))
			if err != nil {
				return err
			}
			if !found {
				res, err := t.exec(`INSERT INTO partition_owners (part, node_id, node_addr, epoch, expires_at) VALUES (?, ?, ?, 1, ?)
					ON CONFLICT (part) DO NOTHING`, partition, node, addr, int64(expires))
				if err != nil {
					return err
				}
				if n, err := affected(res); err != nil {
					return err
				} else if n == 0 {
					continue
				}
				if err := t.capAdd(famPartitions, 1, t.limits().MaxPartitions); err != nil {
					return store.Quota("partition claims")
				}
				out = store.Owner{Partition: partition, Node: node, Addr: addr, Epoch: 1, ExpiresAt: expires}
				return t.voidLeases(partition)
			}
			takeover := false
			switch {
			case cur.Node == node && cur.ExpiresAt > now:
				cur.Addr, cur.ExpiresAt = addr, expires
			case cur.ExpiresAt <= now:
				cur = store.Owner{Partition: partition, Node: node, Addr: addr, Epoch: cur.Epoch + 1, ExpiresAt: expires}
				takeover = true
			default:
				out = cur
				return nil
			}
			if _, err := t.exec(`UPDATE partition_owners SET node_id = ?, node_addr = ?, epoch = ?, expires_at = ? WHERE part = ?`,
				cur.Node, cur.Addr, int64(cur.Epoch), int64(cur.ExpiresAt), partition); err != nil {
				return err
			}
			out = cur
			if takeover {
				return t.voidLeases(partition)
			}
			return nil
		}
	})
	return out, err
}

// voidLeases returns every leased item of partition's lanes to pending with
// its token cleared (a new epoch was taken). Lanes are found through their
// leased heads (work_due), then voided whole through work_lane, so a
// lane-prefix claim (PerLane > 1) loses its followers too. A lane head's
// ready_at becomes its not_before: claimable by the new owner now.
func (t *tx) voidLeases(partition string) error {
	_, err := t.exec(`UPDATE work SET state = 1, lease_owner = '', lease_token = '', lease_until = 0,
		ready_at = CASE WHEN ready_at IS NULL THEN NULL ELSE not_before END
		WHERE state = 2 AND part = ? AND (kind, lane_key) IN
			(SELECT kind, lane_key FROM work WHERE part = ? AND ready_at IS NOT NULL AND state = 2)`, partition, partition)
	return err
}

func (t *tx) RenewPartitions(node string, now store.UnixMillis, ttl int64) ([]string, error) {
	var out []string
	err := t.write(func() error {
		out = []string{}
		if node == "" || ttl <= 0 {
			return store.Invalid("renew partitions")
		}
		rows, err := t.mutRows(`UPDATE partition_owners SET expires_at = ? WHERE node_id = ? AND expires_at > ? RETURNING part`,
			int64(now)+ttl, node, int64(now))
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var p string
			if err := rows.Scan(&p); err != nil {
				return err
			}
			out = append(out, p)
		}
		slices.Sort(out)
		return rows.Err()
	})
	return out, err
}

func (t *tx) ReleasePartition(partition, node string) error {
	return t.write(func() error {
		_, err := t.exec(`UPDATE partition_owners SET expires_at = 0 WHERE part = ? AND node_id = ?`, partition, node)
		return err
	})
}

func (t *tx) LookupPartition(partition string) (*store.Owner, error) {
	var out *store.Owner
	err := t.read(func() error {
		var o store.Owner
		found, err := scanErr(t.row(`SELECT part, node_id, node_addr, epoch, expires_at FROM partition_owners WHERE part = ?`, partition).
			Scan(&o.Partition, &o.Node, &o.Addr, &o.Epoch, &o.ExpiresAt))
		if found {
			out = &o
		}
		return err
	})
	return out, err
}

// ---------- gateway directory ----------

func (t *tx) PutGateway(e store.GatewayEntry) error {
	return t.write(func() error {
		if !store.ValidID(e.Session) || e.Node == "" || e.Addr == "" || len(e.Attachment) > 128 {
			return store.Invalid("gateway entry")
		}
		_, err := t.exec(`INSERT INTO session_gateways (session_id, node_id, node_addr, attachment, expires_at) VALUES (?, ?, ?, ?, ?)
			ON CONFLICT (session_id) DO UPDATE SET node_id = excluded.node_id, node_addr = excluded.node_addr,
			attachment = excluded.attachment, expires_at = excluded.expires_at`,
			[]byte(e.Session), e.Node, e.Addr, e.Attachment, int64(e.ExpiresAt))
		return err
	})
}

func (t *tx) RenewGateways(node string, now store.UnixMillis, ttl int64) ([]store.SessionID, error) {
	var out []store.SessionID
	err := t.write(func() error {
		out = []store.SessionID{}
		if node == "" || ttl <= 0 {
			return store.Invalid("renew gateways")
		}
		rows, err := t.mutRows(`UPDATE session_gateways SET expires_at = ? WHERE node_id = ? AND expires_at > ? RETURNING session_id`,
			int64(now)+ttl, node, int64(now))
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var s []byte
			if err := rows.Scan(&s); err != nil {
				return err
			}
			out = append(out, s)
		}
		slices.SortFunc(out, func(a, b store.SessionID) int { return bytes.Compare(a, b) })
		return rows.Err()
	})
	return out, err
}

func (t *tx) DeleteGateway(session store.SessionID, node, attachment string) error {
	return t.write(func() error {
		_, err := t.exec(`DELETE FROM session_gateways WHERE session_id = ? AND node_id = ? AND (? = '' OR attachment = ?)`,
			nn(session), node, attachment, attachment)
		return err
	})
}

func (t *tx) LookupGateway(session store.SessionID, now store.UnixMillis) (*store.GatewayEntry, error) {
	var out *store.GatewayEntry
	err := t.read(func() error {
		g := store.GatewayEntry{Session: append(store.SessionID(nil), session...)}
		found, err := scanErr(t.row(`SELECT node_id, node_addr, attachment, expires_at FROM session_gateways WHERE session_id = ? AND expires_at > ?`,
			nn(session), int64(now)).Scan(&g.Node, &g.Addr, &g.Attachment, &g.ExpiresAt))
		if found {
			out = &g
		}
		return err
	})
	return out, err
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

// ApplyPushCredential locks the live session row (if any) FOR UPDATE, which
// serializes credential revisions of one session.
func (t *tx) ApplyPushCredential(session store.SessionID, backend int32, reg []byte, revision int64) (bool, error) {
	var ok bool
	err := t.write(func() error {
		ok = false
		if !store.ValidID(session) {
			return store.Invalid("session id")
		}
		if err := t.sessionLive(session, t.d.forUpdate()); err == store.ErrRevoked {
			return err
		} else if err != nil && err != store.ErrUnknownSession {
			return err
		}
		if revision < 0 || backend < 1 || backend > 3 {
			return nil
		}
		sid := []byte(session)
		var oldRev int64
		var oldDigest []byte
		var registered, invalidated bool
		has, err := scanErr(t.row(`SELECT revision, digest, registered, invalidated FROM push_credentials WHERE session_id = ? AND backend = ?`+t.d.forUpdate(),
			sid, int64(backend)).Scan(&oldRev, &oldDigest, &registered, &invalidated))
		if err != nil {
			return err
		}
		digest := credDigest(reg)
		if has && (revision < oldRev || (revision == 0 && oldRev > 0)) {
			return nil
		}
		if revision > 0 && has && oldRev == revision {
			ok = !invalidated && registered == (reg != nil) && bytes.Equal(oldDigest, digest)
			return nil
		}
		if reg == nil {
			if _, err := t.exec(`DELETE FROM push_registrations WHERE session_id = ? AND backend = ?`, sid, int64(backend)); err != nil {
				return err
			}
		} else if _, err := t.exec(`INSERT INTO push_registrations (session_id, backend, registration) VALUES (?, ?, ?)
			ON CONFLICT (session_id, backend) DO UPDATE SET registration = excluded.registration`, sid, int64(backend), reg); err != nil {
			return err
		}
		if revision > 0 {
			if _, err := t.exec(`INSERT INTO push_credentials (session_id, backend, revision, digest, registered, invalidated) VALUES (?, ?, ?, ?, ?, FALSE)
				ON CONFLICT (session_id, backend) DO UPDATE SET revision = excluded.revision, digest = excluded.digest,
				registered = excluded.registered, invalidated = FALSE`, sid, int64(backend), revision, digest, reg != nil); err != nil {
				return err
			}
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
		res, err := t.exec(`DELETE FROM push_registrations WHERE session_id = ? AND backend = ? AND registration = ?`, nn(session), int64(backend), nn(reg))
		if err != nil {
			return err
		}
		if n, err := affected(res); err != nil || n == 0 {
			return err
		}
		if _, err := t.exec(`UPDATE push_credentials SET invalidated = TRUE WHERE session_id = ? AND backend = ?`, nn(session), int64(backend)); err != nil {
			return err
		}
		ok = true
		return nil
	})
	return ok, err
}

func (t *tx) GetPushRegistrations(session store.SessionID) ([]store.PushRegistration, error) {
	var out []store.PushRegistration
	err := t.read(func() error {
		rows, err := t.query(`SELECT backend, registration FROM push_registrations WHERE session_id = ? ORDER BY backend`, nn(session))
		if err != nil {
			return err
		}
		defer rows.Close()
		out = []store.PushRegistration{}
		for rows.Next() {
			var r store.PushRegistration
			if err := rows.Scan(&r.Backend, &r.Registration); err != nil {
				return err
			}
			out = append(out, r)
		}
		return rows.Err()
	})
	return out, err
}

// ---------- snapshots ----------

// PutSnapshot holds the "snapshots" counter row as a mutex: lease caps are
// small (128 by default) and are counted exactly.
func (t *tx) PutSnapshot(l store.SnapshotLease, now store.UnixMillis) error {
	return t.write(func() error {
		if len(l.Token) != 32 || len(l.Binding) != 32 || !store.ValidID(l.Room) || len(l.Session) > store.MaxIDBytes ||
			len(l.Pages) == 0 || l.Expiry <= now {
			return store.Invalid("snapshot lease")
		}
		if _, err := t.lockCounter(famSnapshots); err != nil {
			return err
		}
		var one int
		exists, err := scanErr(t.row(`SELECT 1 FROM snapshot_leases WHERE token = ?`, l.Token).Scan(&one))
		if err != nil {
			return err
		}
		if exists {
			return store.ErrIdentityReuse
		}
		if _, err := t.exec(`DELETE FROM snapshot_pages WHERE token IN (SELECT token FROM snapshot_leases WHERE expiry <= ?)`, int64(now)); err != nil {
			return err
		}
		if _, err := t.exec(`DELETE FROM snapshot_leases WHERE expiry <= ?`, int64(now)); err != nil {
			return err
		}
		var count, total, inRoom int64
		if err := t.row(`SELECT COUNT(*), COALESCE(SUM(bytes), 0) FROM snapshot_leases`).Scan(&count, &total); err != nil {
			return err
		}
		if err := t.row(`SELECT COUNT(*) FROM snapshot_leases WHERE room_id = ?`, []byte(l.Room)).Scan(&inRoom); err != nil {
			return err
		}
		var size int64
		for _, p := range l.Pages {
			size += int64(len(p))
		}
		lim := t.limits()
		if count >= lim.MaxSnapshotLeases || inRoom >= lim.MaxSnapshotLeasesRoom || total+size > lim.MaxSnapshotBytes {
			return store.Quota("snapshot leases")
		}
		if _, err := t.exec(`INSERT INTO snapshot_leases (token, binding, room_id, session_id, expiry, bytes, pages) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			l.Token, l.Binding, []byte(l.Room), nn(l.Session), int64(l.Expiry), size, int64(len(l.Pages))); err != nil {
			return err
		}
		t.expiring(l.Expiry)
		for start := 0; start < len(l.Pages); start += chunk {
			part := l.Pages[start:min(start+chunk, len(l.Pages))]
			args := make([]any, 0, 3*len(part))
			for i, p := range part {
				args = append(args, l.Token, int64(start+i+1), nn(p))
			}
			if _, err := t.exec(`INSERT INTO snapshot_pages (token, page_index, page) VALUES `+placeholders(len(part), 3), args...); err != nil {
				return err
			}
		}
		return nil
	})
}

func (t *tx) GetSnapshotPage(token []byte, index int, binding []byte, now store.UnixMillis) ([]byte, error) {
	var out []byte
	err := t.read(func() error {
		var bind []byte
		var expiry, pages int64
		found, err := scanErr(t.row(`SELECT binding, expiry, pages FROM snapshot_leases WHERE token = ?`, nn(token)).Scan(&bind, &expiry, &pages))
		if err != nil {
			return err
		}
		if !found || store.UnixMillis(expiry) <= now || index < 1 || int64(index) > pages {
			return store.ErrNotFound
		}
		if !bytes.Equal(bind, binding) {
			return store.Invalid("foreign snapshot page")
		}
		found, err = scanErr(t.row(`SELECT page FROM snapshot_pages WHERE token = ? AND page_index = ?`, nn(token), int64(index)).Scan(&out))
		if err != nil {
			return err
		}
		if !found {
			return store.ErrNotFound
		}
		if out == nil {
			out = []byte{}
		}
		return nil
	})
	return out, err
}

// ---------- retention ----------

// PruneExpired deletes up to limit expired rows, set-based: one bounded
// DELETE per retention table (the expiry index picks the page, so the
// statement count is independent of the page size), with the counters the
// deleted rows held released in aggregate. Tables are visited in a fixed
// order with a shared budget; a full page (n == limit) makes the expiry
// drainer run again, so a backlog in one table never hides another's.
func (t *tx) PruneExpired(now store.UnixMillis, limit int) (int, error) {
	var n int
	err := t.write(func() error {
		n = 0
		if limit < 1 || limit > 4096 {
			return store.Invalid("prune limit")
		}
		at := int64(now)
		// Receipts: release each session's receipt count and the global one.
		rows, err := t.mutRows(`DELETE FROM inbox_receipts WHERE (session_id, event_id) IN (
			SELECT session_id, event_id FROM inbox_receipts WHERE expires_at <= ? ORDER BY expires_at LIMIT ?)
			RETURNING session_id`, at, limit)
		if err != nil {
			return err
		}
		perSession := map[string]int64{}
		var receipts int64
		for rows.Next() {
			var sid []byte
			if err := rows.Scan(&sid); err != nil {
				rows.Close()
				return err
			}
			perSession[string(sid)]++
			receipts++
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if receipts > 0 {
			if err := t.releaseReceipts(perSession); err != nil {
				return err
			}
			if err := t.capAdd(famInboxReceipts, -receipts, 0); err != nil {
				return err
			}
			n += int(receipts)
		}
		del := func(q string) (int64, error) {
			if n >= limit {
				return 0, nil
			}
			res, err := t.exec(q, at, limit-n)
			if err != nil {
				return 0, err
			}
			k, err := affected(res)
			n += int(k)
			return k, err
		}
		if _, err := del(`DELETE FROM work WHERE (kind, work_id) IN (
			SELECT kind, work_id FROM work WHERE state = 3 AND completed_at + retain_for <= ?
			ORDER BY completed_at + retain_for LIMIT ?)`); err != nil {
			return err
		}
		if _, err := del(`DELETE FROM write_outcomes WHERE (room_id, op_id) IN (
			SELECT room_id, op_id FROM write_outcomes WHERE expires_at <= ? ORDER BY expires_at LIMIT ?)`); err != nil {
			return err
		}
		proofs, err := del(`DELETE FROM used_proofs WHERE identity IN (
			SELECT identity FROM used_proofs WHERE expires_at <= ? ORDER BY expires_at LIMIT ?)`)
		if err != nil {
			return err
		}
		if err := t.capAdd(famProofs, -proofs, 0); err != nil {
			return err
		}
		if n < limit {
			// Pages first (they hang off the lease), then the same leases:
			// both statements pick the earliest expired leases, and a lease
			// created meanwhile is not expired, so they agree.
			if _, err := t.exec(`DELETE FROM snapshot_pages WHERE token IN (
				SELECT token FROM snapshot_leases WHERE expiry <= ? ORDER BY expiry, token LIMIT ?)`, at, limit-n); err != nil {
				return err
			}
			if _, err := del(`DELETE FROM snapshot_leases WHERE token IN (
				SELECT token FROM snapshot_leases WHERE expiry <= ? ORDER BY expiry, token LIMIT ?)`); err != nil {
				return err
			}
		}
		return nil
	})
	return n, err
}

// releaseReceipts subtracts pruned receipts from their sessions' ledger rows
// in bounded multi-row statements, in session order (the order
// AcceptInboxBatch locks ledger rows in).
func (t *tx) releaseReceipts(perSession map[string]int64) error {
	sids := make([]string, 0, len(perSession))
	for sid := range perSession {
		sids = append(sids, sid)
	}
	slices.Sort(sids)
	for start := 0; start < len(sids); start += chunk {
		part := sids[start:min(start+chunk, len(sids))]
		var b strings.Builder
		args := make([]any, 0, 3*len(part))
		b.WriteString(`UPDATE inbox_ledger SET receipts = receipts - CASE session_id`)
		for _, sid := range part {
			b.WriteString(` WHEN ` + t.d.typed("bytea") + ` THEN ` + t.d.typed("bigint"))
			args = append(args, []byte(sid), perSession[sid])
		}
		b.WriteString(` ELSE 0 END WHERE session_id IN `)
		b.WriteString(t.d.inList(len(part), "bytea"))
		for _, sid := range part {
			args = append(args, []byte(sid))
		}
		if _, err := t.exec(b.String(), args...); err != nil {
			return err
		}
	}
	return nil
}

func (t *tx) NextExpiry() (store.UnixMillis, bool, error) {
	var at store.UnixMillis
	var ok bool
	err := t.read(func() error {
		var v *int64
		if err := t.row(`SELECT MIN(at) FROM (
			SELECT MIN(expires_at) AS at FROM inbox_receipts
			UNION ALL SELECT MIN(completed_at + retain_for) FROM work WHERE state = 3
			UNION ALL SELECT MIN(expires_at) FROM write_outcomes
			UNION ALL SELECT MIN(expires_at) FROM used_proofs
			UNION ALL SELECT MIN(expiry) FROM snapshot_leases) x`).Scan(&v); err != nil {
			return err
		}
		if v != nil {
			at, ok = store.UnixMillis(*v), true
		}
		return nil
	})
	return at, ok, err
}
