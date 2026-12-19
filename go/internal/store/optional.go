package store

// Optional capabilities. A ReadTx may also implement these; callers
// type-assert and treat absence as "unsupported". They exist so that
// administration and quota paths can count and page without loading whole
// tables. SQL adapters implement each as a single indexed query.

// WorkCountQuery selects work rows to count. Zero-valued fields match
// everything; Kind is required.
type WorkCountQuery struct {
	Kind      string
	Partition string
	// PartitionPrefix, when set, matches partitions with this prefix.
	PartitionPrefix string
	Session         SessionID
	// States restricts the count; empty counts pending and leased rows (the
	// undelivered queue). Include WorkParked to count dead letters.
	States []WorkState
}

// WorkCounter counts work rows (push queue depth, dead letters, per-session
// pending caps).
type WorkCounter interface {
	CountWork(q WorkCountQuery) (int64, error)
}

// SessionLister pages the live session identities in id order after an
// exclusive cursor (nil = start). limit is 1..1024. A short page ends the scan.
type SessionLister interface {
	ListSessions(after SessionID, limit int) ([]SessionID, error)
}
