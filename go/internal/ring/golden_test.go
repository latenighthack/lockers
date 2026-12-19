package ring

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"strconv"
	"testing"
)

// goldenPath is the Kotlin-generated reference (sharding-core RingGoldenTest). It is the single
// source of truth; never edit it by hand and never regenerate it from Go.
const goldenPath = "../../../sharding-core/src/test/resources/golden/ring-v1.json"

type mapSpec struct {
	Epoch             int64          `json:"epoch"`
	Nodes             []string       `json:"nodes"`
	Vnodes            int            `json:"vnodes"`
	DefaultShards     int            `json:"defaultShards"`
	PerKeyspaceShards map[string]int `json:"perKeyspaceShards"`
}

type golden struct {
	Version int `json:"version"`
	Hash    []struct {
		InputHex string `json:"inputHex"`
		FNV      string `json:"fnv1a64"`
	} `json:"hash"`
	Mix []struct {
		In  string `json:"in"`
		Out string `json:"out"`
	} `json:"mix64"`
	Tags []struct {
		Keyspace int64  `json:"keyspace"`
		TagHex   string `json:"tagHex"`
	} `json:"tags"`
	ShardCountParse []struct {
		Default     int            `json:"default"`
		Spec        string         `json:"spec"`
		OK          bool           `json:"ok"`
		PerKeyspace map[string]int `json:"perKeyspace"`
	} `json:"shardCountParse"`
	Assignments []struct {
		Name      string   `json:"name"`
		Nodes     []string `json:"nodes"`
		Vnodes    int      `json:"vnodes"`
		Shards    int      `json:"shards"`
		Keyspaces []struct {
			Keyspace int64 `json:"keyspace"`
			Owners   []int `json:"owners"`
		} `json:"keyspaces"`
	} `json:"assignments"`
	Keys    []string `json:"keys"`
	Routing []struct {
		Name      string  `json:"name"`
		Map       mapSpec `json:"map"`
		Keyspaces []struct {
			Keyspace   int64 `json:"keyspace"`
			ShardCount int   `json:"shardCount"`
			Shards     []int `json:"shards"`
			Owners     []int `json:"owners"`
		} `json:"keyspaces"`
	} `json:"routing"`
	Movements []struct {
		Name      string  `json:"name"`
		From      mapSpec `json:"from"`
		To        mapSpec `json:"to"`
		Keyspaces []struct {
			Keyspace    int64 `json:"keyspace"`
			MovedShards []int `json:"movedShards"`
			MovedKeys   []int `json:"movedKeys"`
		} `json:"keyspaces"`
	} `json:"movements"`
}

func loadGolden(t *testing.T) *golden {
	t.Helper()
	raw, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	var g golden
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatalf("parse golden: %v", err)
	}
	if g.Version != 1 {
		t.Fatalf("golden version %d, want 1", g.Version)
	}
	return &g
}

func nodeIDs(names []string) []NodeID {
	out := make([]NodeID, len(names))
	for i, n := range names {
		out[i] = NodeID(n)
	}
	return out
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func mustI64(t *testing.T, s string) int64 {
	t.Helper()
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func (s mapSpec) build(t *testing.T) *ShardMap {
	t.Helper()
	per := map[Keyspace]int{}
	for k, v := range s.PerKeyspaceShards {
		per[Keyspace(mustI64(t, k))] = v
	}
	counts, err := NewShardCounts(s.DefaultShards, per)
	if err != nil {
		t.Fatal(err)
	}
	a, err := NewRingAssignment(nodeIDs(s.Nodes), s.Vnodes)
	if err != nil {
		t.Fatal(err)
	}
	return NewShardMap(Epoch(s.Epoch), counts, a, nil)
}

func indexOf(nodes []string, n NodeID) int {
	for i, x := range nodes {
		if NodeID(x) == n {
			return i
		}
	}
	return -1
}

func TestGoldenHashing(t *testing.T) {
	g := loadGolden(t)
	for _, h := range g.Hash {
		if got, want := FNV1a64(mustHex(t, h.InputHex)), mustI64(t, h.FNV); got != want {
			t.Errorf("fnv1a64(%s) = %d, want %d", h.InputHex, got, want)
		}
	}
	for _, m := range g.Mix {
		if got, want := Mix64(mustI64(t, m.In)), mustI64(t, m.Out); got != want {
			t.Errorf("mix64(%s) = %d, want %d", m.In, got, want)
		}
	}
	for _, tag := range g.Tags {
		if got := hex.EncodeToString(KeyspaceTag(Keyspace(tag.Keyspace))); got != tag.TagHex {
			t.Errorf("tag(%d) = %s, want %s", tag.Keyspace, got, tag.TagHex)
		}
	}
}

func TestGoldenShardCountParse(t *testing.T) {
	for _, c := range loadGolden(t).ShardCountParse {
		got, err := ParseShardCounts(c.Default, c.Spec)
		if (err == nil) != c.OK {
			t.Errorf("parse(%q): err=%v, want ok=%v", c.Spec, err, c.OK)
			continue
		}
		if !c.OK {
			continue
		}
		want := map[Keyspace]int{}
		for k, v := range c.PerKeyspace {
			want[Keyspace(mustI64(t, k))] = v
		}
		w, _ := NewShardCounts(c.Default, want)
		if !got.Equal(w) {
			t.Errorf("parse(%q) = %v, want %v", c.Spec, got, w)
		}
	}
}

func TestGoldenAssignments(t *testing.T) {
	for _, c := range loadGolden(t).Assignments {
		t.Run(c.Name, func(t *testing.T) {
			r, err := NewRingAssignment(nodeIDs(c.Nodes), c.Vnodes)
			if err != nil {
				t.Fatal(err)
			}
			for _, ks := range c.Keyspaces {
				if len(ks.Owners) != c.Shards {
					t.Fatalf("golden malformed: %d owners", len(ks.Owners))
				}
				for s, want := range ks.Owners {
					if got := indexOf(c.Nodes, r.Owner(Keyspace(ks.Keyspace), ShardID(s))); got != want {
						t.Fatalf("keyspace %d shard %d: owner idx %d, want %d", ks.Keyspace, s, got, want)
					}
				}
			}
		})
	}
}

func TestGoldenRouting(t *testing.T) {
	g := loadGolden(t)
	keys := make([][]byte, len(g.Keys))
	for i, k := range g.Keys {
		keys[i] = mustHex(t, k)
	}
	for _, c := range g.Routing {
		t.Run(c.Name, func(t *testing.T) {
			m := c.Map.build(t)
			for _, ks := range c.Keyspaces {
				k := Keyspace(ks.Keyspace)
				if got := m.Counts().ForKeyspace(k); got != ks.ShardCount {
					t.Fatalf("keyspace %d shard count %d, want %d", ks.Keyspace, got, ks.ShardCount)
				}
				for i, key := range keys {
					if got := int(m.Shard(k, key)); got != ks.Shards[i] {
						t.Fatalf("keyspace %d key %d: shard %d, want %d", ks.Keyspace, i, got, ks.Shards[i])
					}
					if got := indexOf(c.Map.Nodes, m.Owner(k, key)); got != ks.Owners[i] {
						t.Fatalf("keyspace %d key %d: owner idx %d, want %d", ks.Keyspace, i, got, ks.Owners[i])
					}
				}
			}
		})
	}
}

func TestGoldenMovements(t *testing.T) {
	g := loadGolden(t)
	keys := make([][]byte, len(g.Keys))
	for i, k := range g.Keys {
		keys[i] = mustHex(t, k)
	}
	for _, c := range g.Movements {
		t.Run(c.Name, func(t *testing.T) {
			from, to := c.From.build(t), c.To.build(t)
			if to.Epoch().Compare(from.Epoch()) <= 0 {
				t.Fatalf("golden epochs not increasing: %v -> %v", from.Epoch(), to.Epoch())
			}
			for _, ks := range c.Keyspaces {
				k := Keyspace(ks.Keyspace)
				var shards []int
				for _, s := range to.MovedShards(from, k) {
					shards = append(shards, int(s))
				}
				if !equalInts(shards, ks.MovedShards) {
					t.Errorf("keyspace %d movedShards = %v, want %v", ks.Keyspace, shards, ks.MovedShards)
				}
				var movedKeys []int
				for i, key := range keys {
					if from.Owner(k, key) != to.Owner(k, key) {
						movedKeys = append(movedKeys, i)
					}
				}
				if !equalInts(movedKeys, ks.MovedKeys) {
					t.Errorf("keyspace %d movedKeys = %v, want %v", ks.Keyspace, movedKeys, ks.MovedKeys)
				}
			}
		})
	}
}

func equalInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
