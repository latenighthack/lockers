package ring

import (
	"fmt"
	"maps"
	"strconv"
	"strings"
)

// ShardCounts holds per-keyspace shard counts with a global default. Immutable and validated.
// Unlisted keyspaces use the default.
type ShardCounts struct {
	def int
	per map[Keyspace]int
}

// NewShardCounts validates and copies its inputs.
func NewShardCounts(def int, perKeyspace map[Keyspace]int) (ShardCounts, error) {
	if def <= 0 {
		return ShardCounts{}, fmt.Errorf("default shard count must be positive: %d", def)
	}
	for ks, n := range perKeyspace {
		if n <= 0 {
			return ShardCounts{}, fmt.Errorf("shard count for keyspace %d must be positive: %d", ks, n)
		}
	}
	return ShardCounts{def: def, per: maps.Clone(perKeyspace)}, nil
}

// MustShardCounts is NewShardCounts that panics on invalid input.
func MustShardCounts(def int, perKeyspace map[Keyspace]int) ShardCounts {
	c, err := NewShardCounts(def, perKeyspace)
	if err != nil {
		panic(err)
	}
	return c
}

func (c ShardCounts) Default() int { return c.def }

// PerKeyspace returns a copy of the override map.
func (c ShardCounts) PerKeyspace() map[Keyspace]int { return maps.Clone(c.per) }

func (c ShardCounts) ForKeyspace(ks Keyspace) int {
	if n, ok := c.per[ks]; ok {
		return n
	}
	return c.def
}

func (c ShardCounts) Equal(o ShardCounts) bool { return c.def == o.def && maps.Equal(c.per, o.per) }

func (c ShardCounts) String() string {
	return fmt.Sprintf("ShardCounts(default=%d, perKeyspace=%v)", c.def, c.per)
}

// ParseShardCounts parses a spec like "1=512,30=128" (keyspace=count, comma-separated) over a global
// default. Blank yields no overrides. Malformed input is an error so the server fails fast at
// startup rather than silently mis-sharding. A repeated keyspace keeps its last value.
func ParseShardCounts(def int, spec string) (ShardCounts, error) {
	if strings.TrimSpace(spec) == "" {
		return NewShardCounts(def, nil)
	}
	per := map[Keyspace]int{}
	for _, entry := range strings.Split(spec, ",") {
		if strings.TrimSpace(entry) == "" {
			continue
		}
		parts := strings.Split(entry, "=")
		if len(parts) != 2 {
			return ShardCounts{}, fmt.Errorf("malformed keyspace shard-count entry: '%s' (expected keyspace=count)", entry)
		}
		ks, err := strconv.ParseInt(strings.TrimSpace(parts[0]), 10, 64)
		if err != nil {
			return ShardCounts{}, fmt.Errorf("invalid keyspace in '%s'", entry)
		}
		n, err := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 32)
		if err != nil {
			return ShardCounts{}, fmt.Errorf("invalid count in '%s'", entry)
		}
		per[Keyspace(ks)] = int(n)
	}
	return NewShardCounts(def, per)
}
