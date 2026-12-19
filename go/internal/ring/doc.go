// Package ring is the Go port of the Kotlin sharding-core module (package
// com.latenighthack.lockers.sharding): a two-level ring.
//
// Level 1 (partitioning) maps (keyspace, key) to a shard in [0, shardCount) using only
// configuration. Level 2 (assignment) places a shard on a node with a consistent-hash ring with
// virtual nodes. A ShardMap bundles both at an Epoch. The room ring and the session/gateway ring
// are independent ShardMaps (own node set, epoch and shard counts); ShardRouter holds one of each.
//
// Everything that feeds a hash is bit-identical to the Kotlin reference: FNV-1a 64 finalized with
// SplitMix64, keyspace as 8 big-endian bytes, shard and vnode indexes as 4 big-endian bytes, vnode
// points as utf8(node) ++ '#' ++ vnode. The shared golden vectors live in
// sharding-core/src/test/resources/golden/ring-v1.json and are asserted by golden_test.go.
package ring
