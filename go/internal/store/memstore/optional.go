package memstore

import (
	"bytes"
	"slices"
	"strings"

	"github.com/latenighthack/lockers/go/internal/store"
)

var (
	_ store.WorkCounter   = (*tx)(nil)
	_ store.SessionLister = (*tx)(nil)
)

// CountWork implements store.WorkCounter.
func (t *tx) CountWork(q store.WorkCountQuery) (int64, error) {
	if err := t.read(); err != nil {
		return 0, err
	}
	if q.Kind == "" {
		return 0, store.Invalid("work count kind")
	}
	states := q.States
	if len(states) == 0 {
		states = []store.WorkState{store.WorkPending, store.WorkLeased}
	}
	var n int64
	for _, w := range t.st.work {
		if w.Kind != q.Kind || !slices.Contains(states, w.State) {
			continue
		}
		if q.Partition != "" && w.Partition != q.Partition {
			continue
		}
		if q.PartitionPrefix != "" && !strings.HasPrefix(w.Partition, q.PartitionPrefix) {
			continue
		}
		if len(q.Session) > 0 && !bytes.Equal(w.Session, q.Session) {
			continue
		}
		n++
	}
	return n, nil
}

// ListSessions implements store.SessionLister.
func (t *tx) ListSessions(after store.SessionID, limit int) ([]store.SessionID, error) {
	if err := t.read(); err != nil {
		return nil, err
	}
	if limit < 1 || limit > store.MaxBatchItems {
		return nil, store.Invalid("session page size")
	}
	var ids []store.SessionID
	for _, s := range t.st.sessions {
		if after == nil || bytes.Compare(s.ID, after) > 0 {
			ids = append(ids, cp(s.ID))
		}
	}
	slices.SortFunc(ids, func(a, b store.SessionID) int { return bytes.Compare(a, b) })
	if len(ids) > limit {
		ids = ids[:limit]
	}
	return ids, nil
}
