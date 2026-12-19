package ring

// ShardMap is a complete, immutable routing snapshot of ONE ring at one Epoch: per-keyspace shard
// counts (level 1) plus the shard->node assignment (level 2). Snapshots are compared by epoch;
// every routing decision and peer RPC carries the epoch it was computed under.
//
// The room axis and the session/gateway axis are each their own ShardMap (own node set, epoch and
// shard counts), so they scale independently - see ShardRouter. The room ring routes by a room's
// LockerKeyspace; the session ring routes every session under SessionKeyspace.
type ShardMap struct {
	epoch      Epoch
	counts     ShardCounts
	assignment Assignment
	partition  PartitionFunc
}

// NewShardMap builds a ShardMap. A nil partition means HashPartition(nil).
func NewShardMap(epoch Epoch, counts ShardCounts, assignment Assignment, partition PartitionFunc) *ShardMap {
	if partition == nil {
		partition = HashPartition(nil)
	}
	return &ShardMap{epoch: epoch, counts: counts, assignment: assignment, partition: partition}
}

func (m *ShardMap) Epoch() Epoch           { return m.epoch }
func (m *ShardMap) Counts() ShardCounts    { return m.counts }
func (m *ShardMap) Assignment() Assignment { return m.assignment }
func (m *ShardMap) Nodes() []NodeID        { return m.assignment.Nodes() }

// Shard is the level-1 partition of key within ks.
func (m *ShardMap) Shard(ks Keyspace, key []byte) ShardID {
	return m.partition(ks, key, m.counts.ForKeyspace(ks))
}

// Owner is the node owning key within ks (level 1 then level 2).
func (m *ShardMap) Owner(ks Keyspace, key []byte) NodeID {
	return m.assignment.Owner(ks, m.Shard(ks, key))
}

// MovedShards returns, within a single keyspace and in ascending order, the shards whose owning
// node differs from prev. It covers both a pure reassignment (same counts, node set changed) and a
// repartition (counts changed): a shard that exists on only one side counts as moved.
func (m *ShardMap) MovedShards(prev *ShardMap, ks Keyspace) []ShardID {
	now := m.counts.ForKeyspace(ks)
	was := prev.counts.ForKeyspace(ks)
	var moved []ShardID
	for s := 0; s < max(now, was); s++ {
		shard := ShardID(s)
		var nowOwner, wasOwner *NodeID
		if s < now {
			o := m.assignment.Owner(ks, shard)
			nowOwner = &o
		}
		if s < was {
			o := prev.assignment.Owner(ks, shard)
			wasOwner = &o
		}
		if (nowOwner == nil) != (wasOwner == nil) || (nowOwner != nil && *nowOwner != *wasOwner) {
			moved = append(moved, shard)
		}
	}
	return moved
}
