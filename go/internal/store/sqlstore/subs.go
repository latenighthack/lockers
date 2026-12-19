package sqlstore

import (
	"database/sql"

	"github.com/latenighthack/lockers/go/internal/store"
)

// ApplyIntent locks the session row FOR UPDATE (per-session intent and
// subscription quotas; a concurrent DestroySession waits) and, to subscribe,
// the room row (per-room quota and a since_seq consistent with commits).
func (t *tx) ApplyIntent(in store.SubscriptionIntent, now store.UnixMillis) (store.IntentResult, error) {
	var res store.IntentResult
	err := t.write(func() error {
		if !store.ValidID(in.Session) || !store.ValidID(in.Room) {
			return store.Invalid("intent identity")
		}
		if in.Revision < 0 {
			return store.Invalid("negative intent revision")
		}
		if err := t.sessionLive(in.Session, t.d.forUpdate()); err != nil {
			return err
		}
		sid, rid := []byte(in.Session), []byte(in.Room)
		var floor int64
		var subscribed bool
		has, err := scanErr(t.row(`SELECT revision, subscribed FROM subscription_intents WHERE session_id = ? AND room_id = ?`, sid, rid).
			Scan(&floor, &subscribed))
		if err != nil {
			return err
		}
		if in.Revision < floor {
			res = store.IntentResult{Revision: floor, Stale: true}
			return nil
		}
		if in.Revision > 0 && in.Revision == floor && subscribed != in.Subscribed {
			return store.ErrIdentityReuse
		}
		lim := t.limits()
		if in.Revision > floor {
			if !has {
				var owned int64
				if err := t.row(`SELECT COUNT(*) FROM subscription_intents WHERE session_id = ?`, sid).Scan(&owned); err != nil {
					return err
				}
				if owned >= lim.MaxIntentsPerSession {
					return store.Quota("subscription intents")
				}
				if err := t.capAdd(famIntents, 1, lim.MaxIntents); err != nil {
					return err
				}
			}
			if _, err := t.exec(`INSERT INTO subscription_intents (session_id, room_id, revision, subscribed) VALUES (?, ?, ?, ?)
				ON CONFLICT (session_id, room_id) DO UPDATE SET revision = excluded.revision, subscribed = excluded.subscribed`,
				sid, rid, in.Revision, in.Subscribed); err != nil {
				return err
			}
		}
		if in.Subscribed {
			rr, err := t.lockRoom(in.Room)
			if err != nil {
				return err
			}
			if err := t.authorizeWith(store.Actor{Session: in.Session}, in.Room, rr.enforce); err != nil {
				return err
			}
			var one int
			active, err := scanErr(t.row(`SELECT 1 FROM subscriptions WHERE session_id = ? AND room_id = ?`, sid, rid).Scan(&one))
			if err != nil {
				return err
			}
			if !active {
				var perRoom, perSession int64
				if err := t.row(`SELECT COUNT(*) FROM subscriptions WHERE room_id = ?`, rid).Scan(&perRoom); err != nil {
					return err
				}
				if err := t.row(`SELECT COUNT(*) FROM subscriptions WHERE session_id = ?`, sid).Scan(&perSession); err != nil {
					return err
				}
				if perSession >= lim.MaxSubscriptionsPerSess || perRoom >= lim.MaxSubscriptionsPerRoom {
					return store.Quota("subscriptions")
				}
				if err := t.capAdd(famSubs, 1, lim.MaxSubscriptions); err != nil {
					return err
				}
				if _, err := t.exec(`INSERT INTO subscriptions (session_id, room_id, since_seq) VALUES (?, ?, ?)`, sid, rid, int64(rr.seq)); err != nil {
					return err
				}
			}
			verified, keyspace := ownerColumns(in.Owner)
			if _, err := t.exec(`UPDATE subscriptions SET owner_verified = ?, owner_keyspace = ? WHERE session_id = ? AND room_id = ?`,
				verified, keyspace, sid, rid); err != nil {
				return err
			}
		} else {
			res, err := t.exec(`DELETE FROM subscriptions WHERE session_id = ? AND room_id = ?`, sid, rid)
			if err != nil {
				return err
			}
			n, err := affected(res)
			if err != nil {
				return err
			}
			if err := t.capAdd(famSubs, -n, 0); err != nil {
				return err
			}
		}
		res = store.IntentResult{Revision: in.Revision}
		return nil
	})
	return res, err
}

func (t *tx) ObserveIntent(session store.SessionID, room store.RoomID, revision int64) (store.IntentResult, error) {
	var res store.IntentResult
	err := t.read(func() error {
		if revision < 0 || !store.ValidID(session) || !store.ValidID(room) {
			return store.Invalid("observe intent")
		}
		var floor int64
		var subscribed bool
		if _, err := scanErr(t.row(`SELECT revision, subscribed FROM subscription_intents WHERE session_id = ? AND room_id = ?`,
			[]byte(session), []byte(room)).Scan(&floor, &subscribed)); err != nil {
			return err
		}
		var one int
		active, err := scanErr(t.row(`SELECT 1 FROM subscriptions WHERE session_id = ? AND room_id = ?`, []byte(session), []byte(room)).Scan(&one))
		if err != nil {
			return err
		}
		if revision != floor || (revision > 0 && (!subscribed || !active)) {
			res = store.IntentResult{Revision: floor, Stale: true}
			return nil
		}
		res = store.IntentResult{Revision: floor}
		return nil
	})
	return res, err
}

// ownerColumns maps an owner verification to (owner_verified, owner_keyspace).
func ownerColumns(o store.OwnerVerification) (bool, any) {
	if !o.Verified || o.WholeRoom {
		return o.Verified, nil
	}
	return true, o.Keyspace
}

func (t *tx) subsWhere(col string, id []byte, limit int64, what string) ([]store.Subscription, error) {
	var out []store.Subscription
	err := t.read(func() error {
		rows, err := t.query(`SELECT session_id, room_id, since_seq, owner_verified, owner_keyspace FROM subscriptions WHERE `+col+` = ? ORDER BY room_id, session_id LIMIT ?`, nn(id), limit+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		out = []store.Subscription{}
		for rows.Next() {
			var s store.Subscription
			var ks sql.NullInt64
			if err := rows.Scan(&s.Session, &s.Room, &s.Since, &s.Owner.Verified, &ks); err != nil {
				return err
			}
			if s.Owner.Verified {
				s.Owner.WholeRoom, s.Owner.Keyspace = !ks.Valid, ks.Int64
			}
			out = append(out, s)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if int64(len(out)) > limit {
			out = nil
			return store.Quota(what)
		}
		return nil
	})
	return out, err
}

func (t *tx) ListSubscribers(room store.RoomID) ([]store.Subscription, error) {
	return t.subsWhere("room_id", room, t.limits().MaxSubscriptionsPerRoom, "historical room subscription set")
}

func (t *tx) ListSubscriptions(session store.SessionID) ([]store.Subscription, error) {
	return t.subsWhere("session_id", session, t.limits().MaxSubscriptionsPerSess, "historical session subscription set")
}

// ---------- membership ----------

func (t *tx) SetRoomPolicy(room store.RoomID, p store.RoomPolicy) error {
	return t.write(func() error {
		if !store.ValidID(room) {
			return store.Invalid("room id")
		}
		if _, err := t.lockRoom(room); err != nil {
			return err
		}
		_, err := t.exec(`UPDATE rooms SET enforce_membership = ? WHERE room_id = ?`, p.EnforceMembership, []byte(room))
		return err
	})
}

func (t *tx) AddMember(room store.RoomID, session store.SessionID) error {
	return t.write(func() error {
		if !store.ValidID(room) || !store.ValidID(session) {
			return store.Invalid("member identity")
		}
		// A live session's row is share-locked so DestroySession (which
		// deletes memberships) waits for this commit.
		if err := t.sessionLive(session, t.d.forShare()); err == store.ErrRevoked {
			return err
		} else if err != nil && err != store.ErrUnknownSession {
			return err
		}
		_, err := t.exec(`INSERT INTO room_members (room_id, session_id) VALUES (?, ?) ON CONFLICT (room_id, session_id) DO NOTHING`,
			[]byte(room), []byte(session))
		return err
	})
}

func (t *tx) RemoveMember(room store.RoomID, session store.SessionID) error {
	return t.write(func() error {
		if !store.ValidID(room) || !store.ValidID(session) {
			return store.Invalid("member identity")
		}
		rid, sid := []byte(room), []byte(session)
		if _, err := t.lockRoom(room); err != nil {
			return err
		}
		if _, err := t.exec(`DELETE FROM room_members WHERE room_id = ? AND session_id = ?`, rid, sid); err != nil {
			return err
		}
		res, err := t.exec(`DELETE FROM subscriptions WHERE session_id = ? AND room_id = ?`, sid, rid)
		if err != nil {
			return err
		}
		n, err := affected(res)
		if err != nil {
			return err
		}
		if err := t.capAdd(famSubs, -n, 0); err != nil {
			return err
		}
		_, err = t.purgeInbox(sid, `room_id = ?`, rid)
		return err
	})
}

func (t *tx) IsMember(room store.RoomID, session store.SessionID) (bool, error) {
	var ok bool
	err := t.read(func() error {
		var err error
		ok, err = t.isMember(room, session)
		return err
	})
	return ok, err
}
