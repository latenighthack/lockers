package ring

import "fmt"

// ShardID is a shard index within a keyspace's partition space, in [0, shardCount).
type ShardID int32

// Keyspace mirrors the protobuf LockerKeyspace.value.
type Keyspace int64

// SessionKeyspace is the reserved keyspace used to route the session axis (by sessionId).
const SessionKeyspace Keyspace = -1

// NodeID is a stable, logical cluster node identity. It is NOT a network address (see PeerAddress).
type NodeID string

// Validate reports whether the id is usable on a ring (non-empty).
func (n NodeID) Validate() error {
	if n == "" {
		return fmt.Errorf("nodeId must be non-empty")
	}
	return nil
}

// Epoch is a monotonically increasing version stamp on a ShardMap.
type Epoch int64

// Compare returns -1, 0 or 1.
func (e Epoch) Compare(o Epoch) int {
	switch {
	case e < o:
		return -1
	case e > o:
		return 1
	}
	return 0
}

func (e Epoch) String() string { return fmt.Sprintf("epoch=%d", int64(e)) }

// PeerAddress is a network address a peer node is reachable at for east-west RPC.
type PeerAddress struct {
	Host string
	Port int
}

// HostPort returns the "host:port" form used in redirects and topology.
func (a PeerAddress) HostPort() string { return fmt.Sprintf("%s:%d", a.Host, a.Port) }
