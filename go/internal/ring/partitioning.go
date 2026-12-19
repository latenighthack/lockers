package ring

// PartitionFunc is level 1 of the sharding map: a deterministic, config-only assignment of a
// partition key to a shard in [0, shardCount). It takes no membership input, so the same
// (keyspace, key, shardCount) yields the same ShardID on every node and every run.
type PartitionFunc func(ks Keyspace, key []byte, shardCount int) ShardID

// HashPartition returns the default PartitionFunc: it hashes keyspaceTag ++ key and takes an
// unsigned modulo. A nil hash means FNV1a64. The returned func panics if shardCount <= 0 (a
// programming error; ShardCounts never yields one).
func HashPartition(hash HashFunc) PartitionFunc {
	if hash == nil {
		hash = FNV1a64
	}
	return func(ks Keyspace, key []byte, shardCount int) ShardID {
		if shardCount <= 0 {
			panic("shardCount must be positive")
		}
		h := uint64(hash(concat(KeyspaceTag(ks), key)))
		return ShardID(h % uint64(shardCount))
	}
}
