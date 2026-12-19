package ring

import "context"

// Pluggable seams the deployment blueprints implement. The ring depends only on these interfaces,
// never on a concrete transport or coordination technology.

// Membership says who is in the cluster, who this node is, and streams changes to the node set.
type Membership interface {
	Self() NodeID
	Current() []NodeID
	// Changes emits the current node set immediately, then each change. The channel is closed when
	// ctx is done. Slow readers see the latest value (intermediate values may be dropped).
	Changes(ctx context.Context) <-chan []NodeID
}

// ShardMapSource is the source of truth for the ShardMap. Each Watch emission carries a higher
// epoch; the current map is emitted first.
type ShardMapSource interface {
	Current(ctx context.Context) (*ShardMap, error)
	Watch(ctx context.Context) <-chan *ShardMap
}

// OwnershipCoordinator is fencing: it grants at most one live ShardLease per (keyspace, shard)
// cluster-wide. Acquire at a higher Epoch preempts a lower-epoch holder, enabling a fenced handoff.
// A nil lease with a nil error means the lease is held elsewhere at >= epoch.
type OwnershipCoordinator interface {
	Acquire(ctx context.Context, ks Keyspace, shard ShardID, epoch Epoch) (ShardLease, error)
}

// ShardLease is a held ownership lease. Check IsValid before authoritative writes.
type ShardLease interface {
	Keyspace() Keyspace
	Shard() ShardID
	Epoch() Epoch
	// FencingToken increases monotonically; the store rejects writes bearing a lower token.
	FencingToken() int64
	// FencingKey is the durable fence-row identity, distinct from the advancing token; ok is false
	// when the coordinator has none.
	FencingKey() (key int64, ok bool)
	// IsValid is false once the lease is revoked (preempted by a higher epoch) or released.
	IsValid() bool
	Release(ctx context.Context) error
}

// PeerLocator resolves a logical NodeID to a callable PeerAddress, keeping the ring transport-free.
// A nil address means unknown.
type PeerLocator interface {
	AddressOf(ctx context.Context, node NodeID) (*PeerAddress, error)
}

// PeerLocatorFunc adapts a function to PeerLocator.
type PeerLocatorFunc func(ctx context.Context, node NodeID) (*PeerAddress, error)

func (f PeerLocatorFunc) AddressOf(ctx context.Context, n NodeID) (*PeerAddress, error) {
	return f(ctx, n)
}
