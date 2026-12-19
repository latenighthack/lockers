package sqlstore

import (
	"bytes"
	"errors"

	"github.com/latenighthack/lockers/go/internal/store"
)

// ---------- sessions ----------

func (t *tx) GetSession(id store.SessionID) (*store.Session, error) {
	var out *store.Session
	err := t.read(func() error {
		var s store.Session
		found, err := scanErr(t.row(`SELECT session_id, next_key_material, authorized_key FROM sessions WHERE session_id = ?`, nn(id)).
			Scan(&s.ID, &s.NextKeyMaterial, &s.AuthorizedPublicKey))
		if found {
			out = &s
		}
		return err
	})
	return out, err
}

func (t *tx) IsRevoked(id store.SessionID) (bool, error) {
	var found bool
	err := t.read(func() error {
		var one int
		var err error
		found, err = scanErr(t.row(`SELECT 1 FROM revoked_sessions WHERE session_id = ?`, nn(id)).Scan(&one))
		return err
	})
	return found, err
}

func (t *tx) RevokedKey(id store.SessionID) ([]byte, error) {
	var key []byte
	err := t.read(func() error {
		_, err := scanErr(t.row(`SELECT verification_key FROM revoked_sessions WHERE session_id = ?`, nn(id)).Scan(&key))
		key = nilIfEmpty(key)
		return err
	})
	return key, err
}

// sessionLive checks that id is a live session. lock is a row-lock suffix:
// FOR SHARE keeps a concurrent DestroySession out until commit (PG).
func (t *tx) sessionLive(id store.SessionID, lock string) error {
	var one int
	found, err := scanErr(t.row(`SELECT 1 FROM sessions WHERE session_id = ?`+lock, nn(id)).Scan(&one))
	if err != nil || found {
		return err
	}
	found, err = scanErr(t.row(`SELECT 1 FROM revoked_sessions WHERE session_id = ?`, nn(id)).Scan(&one))
	if err != nil {
		return err
	}
	if found {
		return store.ErrRevoked
	}
	return store.ErrUnknownSession
}

// AdmitSession locks the exact "sessions" counter row: admissions and
// destroys are serialized, which keeps live and reserved caps exact.
func (t *tx) AdmitSession(s store.Session) (store.Admission, error) {
	var out store.Admission
	err := t.write(func() error {
		if !store.ValidID(s.ID) {
			return store.Invalid("session id")
		}
		live, err := t.lockCounter(famSessions)
		if err != nil {
			return err
		}
		var one int
		found, err := scanErr(t.row(`SELECT 1 FROM revoked_sessions WHERE session_id = ?
			UNION ALL SELECT 1 FROM sessions WHERE session_id = ?`, []byte(s.ID), []byte(s.ID)).Scan(&one))
		if err != nil {
			return err
		}
		if found {
			out = store.AdmissionExists
			return nil
		}
		revoked, err := t.counter(famRevoked)
		if err != nil {
			return err
		}
		switch {
		case live+revoked >= t.limits().MaxReservedSessionIDs:
			out = store.AdmissionNamespaceExhausted
			return nil
		case live >= t.limits().MaxSessions:
			out = store.AdmissionExhausted
			return nil
		}
		if _, err := t.exec(`INSERT INTO sessions (session_id, next_key_material, authorized_key) VALUES (?, ?, ?)`,
			[]byte(s.ID), nn(s.NextKeyMaterial), nn(s.AuthorizedPublicKey)); err != nil {
			return err
		}
		if _, err := t.exec(`INSERT INTO inbox_ledger (session_id, events, bytes, receipts) VALUES (?, 0, 0, 0)
			ON CONFLICT (session_id) DO NOTHING`, []byte(s.ID)); err != nil {
			return err
		}
		if err := t.addCounter(famSessions, 1); err != nil {
			return err
		}
		out = store.AdmissionCreated
		return nil
	})
	return out, err
}

// RotateSession is a single compare-and-set UPDATE.
func (t *tx) RotateSession(expected, next store.Session) (bool, error) {
	var ok bool
	err := t.write(func() error {
		if !store.ValidID(expected.ID) || !bytes.Equal(expected.ID, next.ID) {
			return store.Invalid("rotate identity")
		}
		res, err := t.exec(`UPDATE sessions SET next_key_material = ?, authorized_key = ?
			WHERE session_id = ? AND next_key_material = ? AND authorized_key = ?`,
			nn(next.NextKeyMaterial), nn(next.AuthorizedPublicKey), []byte(expected.ID), nn(expected.NextKeyMaterial), nn(expected.AuthorizedPublicKey))
		if err != nil {
			return err
		}
		n, err := affected(res)
		ok = n == 1
		return err
	})
	return ok, err
}

func (t *tx) DestroySession(id store.SessionID, now store.UnixMillis) error {
	return t.write(func() error {
		if !store.ValidID(id) {
			return store.Invalid("session id")
		}
		sid := []byte(id)
		if _, err := t.lockCounter(famSessions); err != nil {
			return err
		}
		var key, prior []byte
		live, err := scanErr(t.row(`SELECT authorized_key FROM sessions WHERE session_id = ?`+t.d.forUpdate(), sid).Scan(&key))
		if err != nil {
			return err
		}
		wasRevoked, err := scanErr(t.row(`SELECT verification_key FROM revoked_sessions WHERE session_id = ?`, sid).Scan(&prior))
		if err != nil {
			return err
		}
		if !live || len(key) == 0 {
			key = prior
		}
		if _, err := t.exec(`INSERT INTO revoked_sessions (session_id, verification_key) VALUES (?, ?)
			ON CONFLICT (session_id) DO UPDATE SET verification_key = excluded.verification_key`, sid, nn(key)); err != nil {
			return err
		}
		if !wasRevoked {
			if err := t.addCounter(famRevoked, 1); err != nil {
				return err
			}
		}
		if live {
			if _, err := t.exec(`DELETE FROM sessions WHERE session_id = ?`, sid); err != nil {
				return err
			}
			if err := t.addCounter(famSessions, -1); err != nil {
				return err
			}
		}
		del := func(q, family string) error {
			res, err := t.exec(q, sid)
			if err != nil {
				return err
			}
			n, err := affected(res)
			if err != nil || family == "" {
				return err
			}
			return t.capAdd(family, -n, 0)
		}
		if err := del(`DELETE FROM subscriptions WHERE session_id = ?`, famSubs); err != nil {
			return err
		}
		if err := del(`DELETE FROM subscription_intents WHERE session_id = ?`, famIntents); err != nil {
			return err
		}
		if err := del(`DELETE FROM room_members WHERE session_id = ?`, ""); err != nil {
			return err
		}
		var events, size int64
		if err := t.row(`SELECT COUNT(*), COALESCE(SUM(bytes), 0) FROM inbox WHERE session_id = ?`, sid).Scan(&events, &size); err != nil {
			return err
		}
		if events > 0 {
			if err := del(`DELETE FROM inbox WHERE session_id = ?`, ""); err != nil {
				return err
			}
			if err := t.capAdd(famInboxEvents, -events, 0); err != nil {
				return err
			}
			if err := t.capAdd(famInboxBytes, -size, 0); err != nil {
				return err
			}
		}
		for _, q := range []string{
			`DELETE FROM inbox_ledger WHERE session_id = ?`,
			`DELETE FROM push_registrations WHERE session_id = ?`,
			`DELETE FROM push_credentials WHERE session_id = ?`,
			`DELETE FROM snapshot_pages WHERE token IN (SELECT token FROM snapshot_leases WHERE session_id = ?)`,
			`DELETE FROM snapshot_leases WHERE session_id = ?`,
			`DELETE FROM session_gateways WHERE session_id = ?`,
		} {
			if err := del(q, ""); err != nil {
				return err
			}
		}
		return t.deleteSessionWork(sid)
	})
}

// ConsumeProof records a proof identity. The upsert only replaces an expired
// row, so two concurrent consumers of one identity cannot both succeed.
func (t *tx) ConsumeProof(p store.ProofUse, now store.UnixMillis) error {
	return t.write(func() error {
		if len(p.Identity) != store.DigestBytes || !store.ValidID(p.Session) {
			return store.Invalid("proof identity")
		}
		var exp int64
		exists, err := scanErr(t.row(`SELECT expires_at FROM used_proofs WHERE identity = ?`, []byte(p.Identity)).Scan(&exp))
		if err != nil {
			return err
		}
		if exists && store.UnixMillis(exp) > now {
			return store.ErrProofReplayed
		}
		var owned int64
		if err := t.row(`SELECT COUNT(*) FROM used_proofs WHERE session_id = ? AND expires_at > ?`, []byte(p.Session), int64(now)).Scan(&owned); err != nil {
			return err
		}
		if owned >= t.limits().MaxProofsPerSession {
			return store.Quota("proofs per session")
		}
		if !exists {
			if err := t.capAdd(famProofs, 1, t.limits().MaxProofs); err != nil {
				if !errors.Is(err, store.ErrQuota) {
					return err
				}
				// The global count includes expired rows the retention
				// drainer has not pruned yet. Prune a bounded page of them
				// here, then re-check, so expired proofs never refuse
				// admission.
				if n, perr := t.pruneExpiredProofs(now, proofPrunePage); perr != nil || n == 0 {
					if perr != nil {
						return perr
					}
					return err
				}
				if err := t.capAdd(famProofs, 1, t.limits().MaxProofs); err != nil {
					return err
				}
			}
		}
		res, err := t.exec(`INSERT INTO used_proofs (identity, session_id, expires_at) VALUES (?, ?, ?)
			ON CONFLICT (identity) DO UPDATE SET session_id = excluded.session_id, expires_at = excluded.expires_at
			WHERE used_proofs.expires_at <= ?`, []byte(p.Identity), []byte(p.Session), int64(p.ExpiresAt), int64(now))
		if err != nil {
			return err
		}
		if n, err := affected(res); err != nil || n == 0 {
			if err != nil {
				return err
			}
			return store.ErrProofReplayed
		}
		t.expiring(p.ExpiresAt)
		return nil
	})
}

// proofPrunePage bounds the lazy prune inside proof admission.
const proofPrunePage = 64

// pruneExpiredProofs deletes up to limit expired proofs and releases their
// global capacity. It runs inside the caller's write op.
func (t *tx) pruneExpiredProofs(now store.UnixMillis, limit int) (int64, error) {
	res, err := t.exec(`DELETE FROM used_proofs WHERE identity IN (
		SELECT identity FROM used_proofs WHERE expires_at <= ? ORDER BY expires_at LIMIT ?)`, int64(now), limit)
	if err != nil {
		return 0, err
	}
	n, err := affected(res)
	if err != nil || n == 0 {
		return 0, err
	}
	return n, t.capAdd(famProofs, -n, 0)
}
