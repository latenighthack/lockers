package ring

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// ClusterTopology is the parsed, validated static cluster roster (the VM/bare-metal blueprint's
// view of "who is in the cluster"): a fixed node list from LOCKERS_PEERS, this node's id
// (LOCKERS_NODE_ID) and its peer-reachable address (LOCKERS_ADVERTISE_ADDR). Scaling is a redeploy.
type ClusterTopology struct {
	self      NodeID
	addresses map[NodeID]PeerAddress
}

// NewClusterTopology requires self to appear in addresses.
func NewClusterTopology(self NodeID, addresses map[NodeID]PeerAddress) (*ClusterTopology, error) {
	if _, ok := addresses[self]; !ok {
		return nil, fmt.Errorf("LOCKERS_NODE_ID '%s' is not present in the peer set %v; every node (including self) must appear in LOCKERS_PEERS", self, nodeKeys(addresses))
	}
	return &ClusterTopology{self: self, addresses: maps.Clone(addresses)}, nil
}

func nodeKeys(m map[NodeID]PeerAddress) []NodeID {
	return normalize(slices.Collect(maps.Keys(m)))
}

func (t *ClusterTopology) Self() NodeID    { return t.self }
func (t *ClusterTopology) Nodes() []NodeID { return nodeKeys(t.addresses) }
func (t *ClusterTopology) AddressOf(n NodeID) (PeerAddress, bool) {
	a, ok := t.addresses[n]
	return a, ok
}

// ParseClusterTopology builds the roster from the three env values. peers is a comma-separated list
// of "node=host:port" (explicit logical id) or bare "host:port" (the host doubles as the node id).
// It returns (nil, nil) when peers is blank (sharding not configured: stay a monolith) and an error
// on malformed input so a misconfigured cluster fails fast at boot.
func ParseClusterTopology(peers, nodeID, advertise string) (*ClusterTopology, error) {
	if strings.TrimSpace(peers) == "" {
		return nil, nil
	}
	addresses := map[NodeID]PeerAddress{}
	for _, raw := range strings.Split(peers, ",") {
		entry := strings.TrimSpace(raw)
		if entry == "" {
			continue
		}
		id, addr, err := parsePeerEntry(entry)
		if err != nil {
			return nil, err
		}
		if _, dup := addresses[id]; dup {
			return nil, fmt.Errorf("duplicate node id '%s' in LOCKERS_PEERS", id)
		}
		addresses[id] = addr
	}
	if len(addresses) == 0 {
		return nil, fmt.Errorf("LOCKERS_PEERS parsed to an empty node set: '%s'", peers)
	}
	selfStr := strings.TrimSpace(nodeID)
	if selfStr == "" {
		return nil, fmt.Errorf("LOCKERS_NODE_ID must be set when LOCKERS_PEERS is set (self identity on the ring)")
	}
	self := NodeID(selfStr)
	if adv := strings.TrimSpace(advertise); adv != "" {
		a, err := parsePeerAddress(adv, "LOCKERS_ADVERTISE_ADDR")
		if err != nil {
			return nil, err
		}
		if existing, ok := addresses[self]; ok && existing != a {
			return nil, fmt.Errorf("LOCKERS_ADVERTISE_ADDR '%s' disagrees with self's LOCKERS_PEERS entry '%s'", adv, existing.HostPort())
		}
		addresses[self] = a
	}
	return NewClusterTopology(self, addresses)
}

func parsePeerEntry(entry string) (NodeID, PeerAddress, error) {
	if eq := strings.IndexByte(entry, '='); eq >= 0 {
		id := strings.TrimSpace(entry[:eq])
		if id == "" {
			return "", PeerAddress{}, fmt.Errorf("empty node id in peer entry '%s'", entry)
		}
		a, err := parsePeerAddress(strings.TrimSpace(entry[eq+1:]), entry)
		return NodeID(id), a, err
	}
	a, err := parsePeerAddress(entry, entry)
	return NodeID(a.Host), a, err
}

func parsePeerAddress(value, context string) (PeerAddress, error) {
	colon := strings.LastIndexByte(value, ':')
	if colon <= 0 || colon >= len(value)-1 {
		return PeerAddress{}, fmt.Errorf("malformed address '%s' in '%s' (expected host:port)", value, context)
	}
	port, err := strconv.ParseInt(value[colon+1:], 10, 32)
	if err != nil {
		return PeerAddress{}, fmt.Errorf("invalid port in '%s' (in '%s')", value, context)
	}
	if port < 1 || port > 65535 {
		return PeerAddress{}, fmt.Errorf("port out of range in '%s' (in '%s')", value, context)
	}
	return PeerAddress{Host: value[:colon], Port: int(port)}, nil
}

// StaticMembership is a Membership over a ClusterTopology: the roster is fixed for the process
// lifetime, so Changes emits that one set and then stays open until ctx is done.
type StaticMembership struct{ t *ClusterTopology }

func NewStaticMembership(t *ClusterTopology) *StaticMembership { return &StaticMembership{t: t} }

func (m *StaticMembership) Self() NodeID      { return m.t.self }
func (m *StaticMembership) Current() []NodeID { return m.t.Nodes() }
func (m *StaticMembership) Changes(ctx context.Context) <-chan []NodeID {
	ch := make(chan []NodeID, 1)
	ch <- m.t.Nodes()
	go func() { <-ctx.Done(); close(ch) }()
	return ch
}

// TopologyLocator is a PeerLocator over a ClusterTopology.
type TopologyLocator struct{ t *ClusterTopology }

func NewTopologyLocator(t *ClusterTopology) *TopologyLocator { return &TopologyLocator{t: t} }

func (l *TopologyLocator) AddressOf(_ context.Context, n NodeID) (*PeerAddress, error) {
	if a, ok := l.t.AddressOf(n); ok {
		return &a, nil
	}
	return nil, nil
}
