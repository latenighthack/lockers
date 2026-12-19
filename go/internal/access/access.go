// Package access holds the owner-only read policy shared by the room,
// delivery and session layers (see docs/go/OWNER-ONLY.md).
package access

import (
	"math"

	"github.com/latenighthack/lockers/go/internal/signing"
)

// Policy reports whether keyspace of room is owner-only. It must be a pure,
// cheap function of the identifiers. A nil Policy makes everything open.
type Policy func(room []byte, keyspace int32) bool

// Enabled reports whether any owner-only policy is configured.
func (p Policy) Enabled() bool { return p != nil }

// OwnerOnly evaluates the policy for a stored keyspace value. Keyspaces
// outside the int32 range and the reserved whole-room sentinel
// (signing.OwnerReadWholeRoom) are never owner-only.
func (p Policy) OwnerOnly(room []byte, keyspace int64) bool {
	if p == nil || keyspace < math.MinInt32 || keyspace > math.MaxInt32 || int32(keyspace) == signing.OwnerReadWholeRoom {
		return false
	}
	return p(room, int32(keyspace))
}

// Any combines policies: a keyspace is owner-only when any of them says so.
func Any(ps ...Policy) Policy {
	var out []Policy
	for _, p := range ps {
		if p != nil {
			out = append(out, p)
		}
	}
	switch len(out) {
	case 0:
		return nil
	case 1:
		return out[0]
	}
	return func(room []byte, keyspace int32) bool {
		for _, p := range out {
			if p(room, keyspace) {
				return true
			}
		}
		return false
	}
}
