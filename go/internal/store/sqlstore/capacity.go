package sqlstore

import "github.com/latenighthack/lockers/go/internal/store"

// Global capacity counters live in capacity(family, stripe, value).
//
// Hot families (lockers, locks, work, inbox, subscriptions, intents, proofs,
// partitions) are striped: a transaction adds its delta to one random stripe
// row and checks the sum of all stripes. On SQLite there is one stripe and
// one writer, so the check is exact. On PostgreSQL concurrent transactions
// update different stripes without waiting for each other; the cap may then
// be overshot by at most the deltas of concurrently committing transactions.
// These caps are safety valves (default 1M rows), so that slack is accepted
// in exchange for not serializing every room commit on one counter row.
//
// Session admission (sessions + revoked) is exact everywhere: it locks the
// unstriped "sessions" row, see AdmitSession.
const (
	famLockers       = "lockers"
	famLocks         = "locks"
	famWork          = "work"
	famInboxEvents   = "inbox_events"
	famInboxBytes    = "inbox_bytes"
	famInboxReceipts = "inbox_receipts"
	famSubs          = "subscriptions"
	famIntents       = "intents"
	famProofs        = "proofs"
	famPartitions    = "partitions"
	famSessions      = "sessions"
	famRevoked       = "revoked"
	famSnapshots     = "snapshots" // mutex row only
	famWorkOrd       = "work_ord"  // SQLite enqueue order counter
)

// capAdd adds delta to a striped family; a positive delta must keep the
// family total within limit.
func (t *tx) capAdd(family string, delta, limit int64) error {
	if delta == 0 {
		return nil
	}
	if delta > 0 {
		var cur int64
		if err := t.row(`SELECT COALESCE(SUM(value), 0) FROM capacity WHERE family = ?`, family).Scan(&cur); err != nil {
			return err
		}
		if cur+delta > limit {
			return store.Quota(family)
		}
	}
	_, err := t.exec(`INSERT INTO capacity (family, stripe, value) VALUES (?, ?, ?)
		ON CONFLICT (family, stripe) DO UPDATE SET value = capacity.value + excluded.value`, family, t.stripe, delta)
	return err
}

// capDelta is one family's change for capAddMany.
type capDelta struct {
	family string
	delta  int64
	limit  int64
}

// capAddMany is capAdd for several families in two statements: one read of
// the families' totals (only those growing) and one multi-row upsert of this
// transaction's stripes. Families are written in the order given.
func (t *tx) capAddMany(ds ...capDelta) error {
	var grow []any
	var live []capDelta
	for _, d := range ds {
		if d.delta == 0 {
			continue
		}
		live = append(live, d)
		if d.delta > 0 {
			grow = append(grow, d.family)
		}
	}
	switch len(live) {
	case 0:
		return nil
	case 1:
		return t.capAdd(live[0].family, live[0].delta, live[0].limit)
	}
	if len(grow) > 0 {
		rows, err := t.query(`SELECT family, COALESCE(SUM(value), 0) FROM capacity WHERE family IN `+t.d.inList(len(grow), "text")+
			` GROUP BY family`, grow...)
		if err != nil {
			return err
		}
		cur := map[string]int64{}
		for rows.Next() {
			var f string
			var v int64
			if err := rows.Scan(&f, &v); err != nil {
				rows.Close()
				return err
			}
			cur[f] = v
		}
		if err := rows.Close(); err != nil {
			return err
		}
		for _, d := range live {
			if d.delta > 0 && cur[d.family]+d.delta > d.limit {
				return store.Quota(d.family)
			}
		}
	}
	args := make([]any, 0, 3*len(live))
	for _, d := range live {
		args = append(args, d.family, t.stripe, d.delta)
	}
	_, err := t.exec(`INSERT INTO capacity (family, stripe, value) VALUES `+placeholders(len(live), 3)+`
		ON CONFLICT (family, stripe) DO UPDATE SET value = capacity.value + excluded.value`, args...)
	return err
}

// lockCounter locks (creating if needed) the unstriped row of family and
// returns its value. It is the mutex for exact counters.
func (t *tx) lockCounter(family string) (int64, error) {
	r, err := t.mutRow(`INSERT INTO capacity (family, stripe, value) VALUES (?, 0, 0)
		ON CONFLICT (family, stripe) DO UPDATE SET value = capacity.value RETURNING value`, family)
	if err != nil {
		return 0, err
	}
	var v int64
	err = r.Scan(&v)
	return v, err
}

// counter reads the unstriped row of family (0 when absent).
func (t *tx) counter(family string) (int64, error) {
	var v int64
	_, err := scanErr(t.row(`SELECT value FROM capacity WHERE family = ? AND stripe = 0`, family).Scan(&v))
	return v, err
}

// addCounter adds delta to the unstriped row of family (exact counters,
// caller holds the family's lock).
func (t *tx) addCounter(family string, delta int64) error {
	if delta == 0 {
		return nil
	}
	_, err := t.exec(`INSERT INTO capacity (family, stripe, value) VALUES (?, 0, ?)
		ON CONFLICT (family, stripe) DO UPDATE SET value = capacity.value + excluded.value`, family, delta)
	return err
}
