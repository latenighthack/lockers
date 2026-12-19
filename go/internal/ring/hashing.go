package ring

// FNV-1a 64-bit + a SplitMix64 finalizer. Deterministic and dependency-free: identical output on
// every node and in every language port, which is what makes routing decisions agree cluster-wide.

const (
	fnvOffsetBasis uint64 = 0xCBF29CE484222325
	fnvPrime       uint64 = 0x100000001B3
)

// HashFunc hashes bytes to a signed 64-bit value. Ring order uses the SIGNED value (as Kotlin
// Long); partitioning uses the unsigned value.
type HashFunc func([]byte) int64

// FNV1a64 is the default HashFunc: FNV-1a 64 followed by Mix64.
func FNV1a64(b []byte) int64 {
	h := fnvOffsetBasis
	for _, c := range b {
		h ^= uint64(c)
		h *= fnvPrime
	}
	return Mix64(int64(h))
}

// Mix64 is the SplitMix64 finalizer: a bijective, strong-avalanche mix.
func Mix64(value int64) int64 {
	z := uint64(value)
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	return int64(z ^ (z >> 31))
}

// KeyspaceTag is the big-endian 8-byte encoding of a keyspace, folded into hashes so equal keys in
// different keyspaces land on independent shards.
func KeyspaceTag(ks Keyspace) []byte {
	v := uint64(ks)
	return []byte{byte(v >> 56), byte(v >> 48), byte(v >> 40), byte(v >> 32), byte(v >> 24), byte(v >> 16), byte(v >> 8), byte(v)}
}

// intBytes is the big-endian 4-byte encoding of an int32, used for ring-point derivation.
func intBytes(v int32) []byte {
	u := uint32(v)
	return []byte{byte(u >> 24), byte(u >> 16), byte(u >> 8), byte(u)}
}

func concat(parts ...[]byte) []byte {
	n := 0
	for _, p := range parts {
		n += len(p)
	}
	out := make([]byte, 0, n)
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}
