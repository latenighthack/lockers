package sqlstore

import (
	"github.com/latenighthack/lockers/go/internal/store"
)

var (
	_ store.WorkCounter   = (*tx)(nil)
	_ store.SessionLister = (*tx)(nil)
)

// CountWork implements store.WorkCounter with one indexed COUNT.
func (t *tx) CountWork(q store.WorkCountQuery) (int64, error) {
	var n int64
	err := t.read(func() error {
		if q.Kind == "" {
			return store.Invalid("work count kind")
		}
		states := q.States
		if len(states) == 0 {
			states = []store.WorkState{store.WorkPending, store.WorkLeased}
		}
		sql := `SELECT COUNT(*) FROM work WHERE kind = ? AND state IN ` + t.d.inList(len(states), "bigint")
		args := []any{q.Kind}
		for _, s := range states {
			args = append(args, int64(s))
		}
		if q.Partition != "" {
			sql += ` AND part = ?`
			args = append(args, q.Partition)
		}
		if q.PartitionPrefix != "" {
			// Range on the prefix: [p, p+0xFF...) compares bytewise in both
			// dialects only for the C collation, so match with substr instead.
			sql += ` AND substr(part, 1, ?) = ?`
			args = append(args, int64(len(q.PartitionPrefix)), q.PartitionPrefix)
		}
		if len(q.Session) > 0 {
			sql += ` AND session_id = ? AND length(session_id) > 0`
			args = append(args, []byte(q.Session))
		}
		return t.row(sql, args...).Scan(&n)
	})
	return n, err
}

// ListSessions implements store.SessionLister.
func (t *tx) ListSessions(after store.SessionID, limit int) ([]store.SessionID, error) {
	var out []store.SessionID
	err := t.read(func() error {
		if limit < 1 || limit > store.MaxBatchItems {
			return store.Invalid("session page size")
		}
		q := `SELECT session_id FROM sessions`
		var args []any
		if after != nil {
			q += ` WHERE session_id > ?`
			args = append(args, []byte(after))
		}
		rows, err := t.query(q+` ORDER BY session_id LIMIT ?`, append(args, limit)...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id []byte
			if err := rows.Scan(&id); err != nil {
				return err
			}
			out = append(out, id)
		}
		return rows.Err()
	})
	return out, err
}
