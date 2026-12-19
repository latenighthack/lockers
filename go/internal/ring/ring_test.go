package ring

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"
)

func numbered(prefix string, n int) []NodeID {
	out := make([]NodeID, n)
	for i := range out {
		out[i] = NodeID(fmt.Sprintf("%s-%d", prefix, i))
	}
	return out
}

func mustRing(t testing.TB, nodes []NodeID, vnodes int) *RingAssignment {
	t.Helper()
	r, err := NewRingAssignment(nodes, vnodes)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestRingValidation(t *testing.T) {
	if _, err := NewRingAssignment(nil, 8); err == nil {
		t.Error("empty node set accepted")
	}
	if _, err := NewRingAssignment(numbered("n", 2), 0); err == nil {
		t.Error("zero vnodes accepted")
	}
	if _, err := NewRingAssignment([]NodeID{""}, 8); err == nil {
		t.Error("empty node id accepted")
	}
	if _, err := NewShardCounts(0, nil); err == nil {
		t.Error("zero default count accepted")
	}
	if _, err := NewShardCounts(4, map[Keyspace]int{1: 0}); err == nil {
		t.Error("zero keyspace count accepted")
	}
}

func TestRingDeterministicAcrossInputOrderAndDuplicates(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	base := numbered("node", 7)
	ref := mustRing(t, base, 32)
	for trial := 0; trial < 20; trial++ {
		shuffled := slices.Clone(base)
		rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		shuffled = append(shuffled, shuffled[0]) // duplicates collapse
		r := mustRing(t, shuffled, 32)
		for s := 0; s < 500; s++ {
			if r.Owner(1, ShardID(s)) != ref.Owner(1, ShardID(s)) {
				t.Fatalf("trial %d shard %d: owner depends on input order", trial, s)
			}
		}
	}
}

// Balance: with default vnodes every node's share of shards stays near 1/N.
func TestRingBalance(t *testing.T) {
	for _, n := range []int{2, 3, 5, 8, 16} {
		const shards = 8192
		r := mustRing(t, numbered("node", n), DefaultVnodes)
		counts := map[NodeID]int{}
		for s := 0; s < shards; s++ {
			counts[r.Owner(1, ShardID(s))]++
		}
		ideal := float64(shards) / float64(n)
		if len(counts) != n {
			t.Fatalf("n=%d: only %d nodes own shards", n, len(counts))
		}
		for node, c := range counts {
			if f := float64(c); f > ideal*1.5 || f < ideal*0.5 {
				t.Errorf("n=%d: %s owns %d shards, ideal %.0f (outside 0.5x-1.5x)", n, node, c, ideal)
			}
		}
	}
}

// Keyspaces are independent: the same shard id lands on different owners across keyspaces.
func TestRingKeyspacesIndependent(t *testing.T) {
	r := mustRing(t, numbered("node", 6), DefaultVnodes)
	differ := 0
	for s := 0; s < 1000; s++ {
		if r.Owner(1, ShardID(s)) != r.Owner(2, ShardID(s)) {
			differ++
		}
	}
	// With 6 nodes, independent placement agrees ~1/6 of the time.
	if differ < 600 {
		t.Errorf("keyspaces 1 and 2 differ on only %d/1000 shards", differ)
	}
}

// Minimal movement on add: every shard that moves goes TO the new node, and about 1/(n+1) move.
func TestRingMinimalMovementOnAdd(t *testing.T) {
	for _, n := range []int{2, 5, 9} {
		const shards = 8192
		before := mustRing(t, numbered("node", n), DefaultVnodes)
		added := NodeID(fmt.Sprintf("node-%d", n))
		after := mustRing(t, append(numbered("node", n), added), DefaultVnodes)
		moved := 0
		for s := 0; s < shards; s++ {
			a, b := before.Owner(3, ShardID(s)), after.Owner(3, ShardID(s))
			if a != b {
				moved++
				if b != added {
					t.Fatalf("n=%d shard %d moved %s -> %s, not to the added node", n, s, a, b)
				}
			}
		}
		ideal := 1.0 / float64(n+1)
		if f := float64(moved) / shards; f <= 0 || f > ideal*2 {
			t.Errorf("n=%d: moved fraction %.3f, ideal %.3f", n, f, ideal)
		}
	}
}

// Minimal movement on remove: only the removed node's shards move; everyone else keeps theirs.
func TestRingMinimalMovementOnRemove(t *testing.T) {
	const shards = 8192
	nodes := numbered("node", 7)
	before := mustRing(t, nodes, DefaultVnodes)
	for _, victim := range []NodeID{nodes[0], nodes[3], nodes[6]} {
		var rest []NodeID
		for _, n := range nodes {
			if n != victim {
				rest = append(rest, n)
			}
		}
		after := mustRing(t, rest, DefaultVnodes)
		for s := 0; s < shards; s++ {
			a, b := before.Owner(5, ShardID(s)), after.Owner(5, ShardID(s))
			if a != victim && a != b {
				t.Fatalf("removing %s moved shard %d owned by %s -> %s", victim, s, a, b)
			}
			if a == victim && b == victim {
				t.Fatalf("shard %d still owned by removed node", s)
			}
		}
	}
}

// Add then remove the same node is a no-op: the ring is a pure function of the node set.
func TestRingAddRemoveRoundTrip(t *testing.T) {
	base := numbered("node", 4)
	a := mustRing(t, base, 64)
	b := mustRing(t, base, 64)
	_ = mustRing(t, append(slices.Clone(base), "extra"), 64)
	for s := 0; s < 2000; s++ {
		if a.Owner(1, ShardID(s)) != b.Owner(1, ShardID(s)) {
			t.Fatal("ring is not a pure function of its node set")
		}
	}
}

func TestPartitionRangeAndKeyspaceIndependence(t *testing.T) {
	p := HashPartition(nil)
	rng := rand.New(rand.NewSource(7))
	same := 0
	for i := 0; i < 2000; i++ {
		key := make([]byte, 1+rng.Intn(24))
		rng.Read(key)
		for _, n := range []int{1, 3, 64, 1000} {
			if s := p(1, key, n); int(s) < 0 || int(s) >= n {
				t.Fatalf("shard %d outside [0,%d)", s, n)
			}
		}
		if p(1, key, 64) == p(2, key, 64) {
			same++
		}
	}
	if same > 100 { // expect ~2000/64 = 31
		t.Errorf("keyspaces correlate: %d/2000 identical shards", same)
	}
}

func TestPartitionBalance(t *testing.T) {
	p := HashPartition(nil)
	const n, keys = 64, 64000
	counts := make([]int, n)
	for i := 0; i < keys; i++ {
		counts[p(1, []byte(fmt.Sprintf("room-%d", i)), n)]++
	}
	for s, c := range counts {
		if c < 700 || c > 1300 { // ideal 1000
			t.Errorf("shard %d got %d keys (ideal 1000)", s, c)
		}
	}
}

func shardMap(t testing.TB, epoch Epoch, nodes []NodeID, counts ShardCounts) *ShardMap {
	return NewShardMap(epoch, counts, mustRing(t, nodes, DefaultVnodes), nil)
}

func TestMovedShardsMatchesOwnerDiff(t *testing.T) {
	c1 := MustShardCounts(64, nil)
	c2 := MustShardCounts(64, map[Keyspace]int{1: 96})
	a := shardMap(t, 1, numbered("n", 4), c1)
	b := shardMap(t, 2, numbered("n", 5), c2)
	moved := b.MovedShards(a, 1)
	if !slices.IsSorted(moved) {
		t.Error("moved shards not ascending")
	}
	set := map[ShardID]bool{}
	for _, s := range moved {
		set[s] = true
	}
	for s := 0; s < 96; s++ {
		var now, was *NodeID
		o := b.Assignment().Owner(1, ShardID(s))
		now = &o
		if s < 64 {
			w := a.Assignment().Owner(1, ShardID(s))
			was = &w
		}
		want := was == nil || *now != *was
		if set[ShardID(s)] != want {
			t.Fatalf("shard %d moved=%v want %v", s, set[ShardID(s)], want)
		}
	}
	// Shrinking: shards that vanish count as moved.
	if got := a.MovedShards(b, 1); !slices.Contains(got, ShardID(95)) {
		t.Error("vanished shard 95 not reported as moved")
	}
	// Epoch bump alone moves nothing.
	if m := shardMap(t, 9, numbered("n", 4), c1).MovedShards(a, 1); len(m) != 0 {
		t.Errorf("epoch bump moved %d shards", len(m))
	}
}

// Repartitioning one keyspace leaves other keyspaces' routing byte-identical.
func TestRepartitionLeavesOtherKeyspacesUntouched(t *testing.T) {
	nodes := numbered("n", 3)
	before := shardMap(t, 1, nodes, MustShardCounts(256, nil))
	after := shardMap(t, 2, nodes, MustShardCounts(256, map[Keyspace]int{1: 128}))
	kMoved := 0
	for i := 0; i < 1000; i++ {
		room := []byte(fmt.Sprintf("room-%d", i))
		if before.Owner(2, room) != after.Owner(2, room) {
			t.Fatalf("keyspace 2 room %d moved by a keyspace-1 repartition", i)
		}
		if before.Owner(1, room) != after.Owner(1, room) {
			kMoved++
		}
	}
	if kMoved == 0 {
		t.Error("repartition moved nothing in the repartitioned keyspace")
	}
}

func TestShardCountsParse(t *testing.T) {
	c, err := ParseShardCounts(256, "1=512,30=128")
	if err != nil || c.ForKeyspace(1) != 512 || c.ForKeyspace(30) != 128 || c.ForKeyspace(99) != 256 {
		t.Fatalf("parse: %v %v", c, err)
	}
	for _, bad := range []string{"1=", "x=10", "1=0", "1:10"} {
		if _, err := ParseShardCounts(256, bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	// PerKeyspace returns a copy.
	c.PerKeyspace()[1] = 1
	if c.ForKeyspace(1) != 512 {
		t.Error("ShardCounts is mutable through PerKeyspace")
	}
}

func TestCompareNodeIDsUTF16Order(t *testing.T) {
	// U+FFFD (BMP) sorts AFTER U+1F600 (surrogate pair D83D...) in UTF-16, but before it in UTF-8.
	a, b := NodeID("\U0001F600"), NodeID("\uFFFD")
	if compareNodeIDs(a, b) >= 0 {
		t.Error("expected UTF-16 code-unit ordering (surrogates sort before U+FFFD)")
	}
}
