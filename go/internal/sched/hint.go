package sched

import (
	"crypto/sha256"
	"encoding/hex"
)

// Hint is the opaque wake payload for partition: 16 hex chars of
// SHA-256(partition). Postgres writers send it with pg_notify inside the
// enqueuing transaction; listeners pass it to Worker.WakeHint. It reveals no
// room or session identifier, fits any NOTIFY payload, and a collision only
// causes a harmless extra drain of another owned partition.
func Hint(partition string) string {
	s := sha256.Sum256([]byte(partition))
	return hex.EncodeToString(s[:8])
}

// WakeSink is the surface a wake transport (the Postgres Listener) drives.
// *Worker implements it.
//
//   - Ready (first LISTEN committed, and every reconnect after
//     re-LISTEN) → RecoverAll.
//   - Each notification → WakeHint(payload).
//   - Overflow / dropped notifications / unknown gap → RecoverAll.
//
// Transport liveness (keepalives, reconnect backoff) and ownership renewals
// must never call into the sink except through these events.
type WakeSink interface {
	WakeHint(hint string)
	RecoverAll()
}

var _ WakeSink = (*Worker)(nil)
