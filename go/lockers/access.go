package lockers

import "github.com/latenighthack/lockers/go/internal/access"

// Access is the read access level of a keyspace (owner-only access policy,
// docs/go/OWNER-ONLY.md). Enforcement is Go-only.
type Access int

const (
	// AccessOpen keeps the Kotlin-compatible behaviour: anyone may read.
	AccessOpen Access = iota
	// AccessOwnerOnly restricts reads, snapshots and live delivery of the
	// keyspace to sessions proving they hold its effective lock key with an
	// OwnerAttestation.
	AccessOwnerOnly
)

// AccessPolicyProvider is an optional Extension interface, detected by type
// assertion at Register. AccessPolicy must be a pure, cheap function of the
// identifiers; it runs on every read and delivery. Policies of all
// extensions and Config.AccessPolicy combine: owner-only wins.
//
// The keyspace is the int32 value of common.v1.LockerKeyspace. Keyspaces
// outside the int32 range, and math.MinInt32 (the whole-room sentinel of
// the attestation preimage), are always open.
type AccessPolicyProvider interface {
	AccessPolicy(room []byte, keyspace int32) Access
}

func (h *Host) accessPolicy() access.Policy {
	var ps []access.Policy
	adapt := func(f func([]byte, int32) Access) access.Policy {
		return func(room []byte, keyspace int32) bool { return f(room, keyspace) == AccessOwnerOnly }
	}
	if h.cfg.AccessPolicy != nil {
		ps = append(ps, adapt(h.cfg.AccessPolicy))
	}
	for _, ext := range h.exts {
		if p, ok := ext.(AccessPolicyProvider); ok {
			ps = append(ps, adapt(p.AccessPolicy))
		}
	}
	return access.Any(ps...)
}
