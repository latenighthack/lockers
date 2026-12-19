package ring

import (
	"errors"
	"fmt"
	"slices"
	"unicode/utf16"
)

// DefaultVnodes is the default number of virtual nodes per node.
const DefaultVnodes = 128

// Assignment is level 2 of the sharding map: it places a ShardID onto a NodeID. Given a fixed node
// set the mapping is deterministic across nodes, so every node agrees on the owner.
type Assignment interface {
	Nodes() []NodeID // sorted, de-duplicated
	Owner(ks Keyspace, shard ShardID) NodeID
}

// RingAssignment is a consistent-hash ring with virtual nodes. Adding or removing a node reassigns
// only the shards in the arcs adjacent to that node's vnodes. Ties break on NodeID (compared as
// UTF-16 code units, like Kotlin String) so the ring order is identical on every node regardless of
// input order. It is immutable and safe for concurrent use.
type RingAssignment struct {
	nodes      []NodeID
	vnodes     int
	hash       HashFunc
	ringHashes []int64
	ringNodes  []NodeID
}

// RingOption customises NewRingAssignment.
type RingOption func(*RingAssignment)

// WithHash overrides the hash function (tests only; all nodes in a cluster must agree).
func WithHash(h HashFunc) RingOption { return func(r *RingAssignment) { r.hash = h } }

// NewRingAssignment builds a ring over nodes (duplicates are collapsed). vnodes <= 0 is an error;
// pass DefaultVnodes for the default.
func NewRingAssignment(nodes []NodeID, vnodes int, opts ...RingOption) (*RingAssignment, error) {
	set := slices.Clone(nodes)
	slices.SortFunc(set, compareNodeIDs)
	set = slices.Compact(set)
	if len(set) == 0 {
		return nil, errors.New("assignment requires at least one node")
	}
	for _, n := range set {
		if err := n.Validate(); err != nil {
			return nil, err
		}
	}
	if vnodes <= 0 {
		return nil, fmt.Errorf("vnodesPerNode must be positive: %d", vnodes)
	}
	r := &RingAssignment{nodes: set, vnodes: vnodes, hash: FNV1a64}
	for _, o := range opts {
		o(r)
	}

	type point struct {
		h int64
		n NodeID
	}
	points := make([]point, 0, len(set)*vnodes)
	for _, n := range set {
		for v := 0; v < vnodes; v++ {
			points = append(points, point{r.vnodeHash(n, v), n})
		}
	}
	slices.SortStableFunc(points, func(a, b point) int {
		if a.h != b.h { // signed comparison, as Kotlin Long
			if a.h < b.h {
				return -1
			}
			return 1
		}
		return compareNodeIDs(a.n, b.n)
	})
	r.ringHashes = make([]int64, len(points))
	r.ringNodes = make([]NodeID, len(points))
	for i, p := range points {
		r.ringHashes[i], r.ringNodes[i] = p.h, p.n
	}
	return r, nil
}

// Nodes returns the sorted, de-duplicated node set.
func (r *RingAssignment) Nodes() []NodeID { return slices.Clone(r.nodes) }

// Vnodes returns the virtual-node count per node.
func (r *RingAssignment) Vnodes() int { return r.vnodes }

// Owner returns the node owning (ks, shard): the first ring point clockwise of
// hash(keyspaceTag ++ shard(4B BE)).
func (r *RingAssignment) Owner(ks Keyspace, shard ShardID) NodeID {
	point := r.hash(concat(KeyspaceTag(ks), intBytes(int32(shard))))
	return r.ringNodes[r.clockwiseIndex(point)]
}

func (r *RingAssignment) vnodeHash(n NodeID, vnode int) int64 {
	return r.hash(concat([]byte(n), []byte{'#'}, intBytes(int32(vnode))))
}

// clockwiseIndex is the index of the first ring point with hash >= point, wrapping to 0.
func (r *RingAssignment) clockwiseIndex(point int64) int {
	lo, hi := 0, len(r.ringHashes)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if r.ringHashes[mid] < point {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == len(r.ringHashes) {
		return 0
	}
	return lo
}

// compareNodeIDs orders by UTF-16 code units, matching Kotlin's String.compareTo.
func compareNodeIDs(a, b NodeID) int {
	if a == b {
		return 0
	}
	ua, ub := utf16.Encode([]rune(string(a))), utf16.Encode([]rune(string(b)))
	return slices.Compare(ua, ub)
}
