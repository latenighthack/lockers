package ring

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
)

// nodeSet is an immutable sorted node list used as StateCell content.
type nodeSet []NodeID

func normalize(nodes []NodeID) nodeSet {
	s := slices.Clone(nodes)
	slices.SortFunc(s, compareNodeIDs)
	return nodeSet(slices.Compact(s))
}

func (a nodeSet) equal(b nodeSet) bool { return slices.Equal(a, b) }

// InMemoryMembership is a Membership backed by a shared StateCell of the node set (the whole
// "control plane" of a simulated cluster).
type InMemoryMembership struct {
	self     NodeID
	registry *StateCell[nodeSet]
}

func (m *InMemoryMembership) Self() NodeID      { return m.self }
func (m *InMemoryMembership) Current() []NodeID { return slices.Clone(m.registry.Value()) }

func (m *InMemoryMembership) Changes(ctx context.Context) <-chan []NodeID {
	in := m.registry.Watch(ctx)
	out := make(chan []NodeID, 1)
	go func() {
		defer close(out)
		for s := range in {
			push(out, []NodeID(slices.Clone(s)))
		}
	}()
	return out
}

// StaticPeerLocator is a PeerLocator over a fixed node->address table.
type StaticPeerLocator struct{ addresses map[NodeID]PeerAddress }

func NewStaticPeerLocator(addresses map[NodeID]PeerAddress) *StaticPeerLocator {
	cp := make(map[NodeID]PeerAddress, len(addresses))
	for k, v := range addresses {
		cp[k] = v
	}
	return &StaticPeerLocator{addresses: cp}
}

func (l *StaticPeerLocator) AddressOf(_ context.Context, node NodeID) (*PeerAddress, error) {
	if a, ok := l.addresses[node]; ok {
		return &a, nil
	}
	return nil, nil
}

// InMemoryShardMapSource derives a ShardMap from the current Membership and ShardCounts. A change
// to either the node set or the shard counts produces a new ShardMap under a strictly increasing
// epoch (the first map is epoch 0). Bind must be called to start reacting to changes; UpdateCounts
// drives an online count change. Both axes share the one epoch sequence.
type InMemoryShardMapSource struct {
	membership Membership
	vnodes     int
	partition  PartitionFunc
	// countsChanges, when non-nil, is tracked by Bind so every node's source repartitions in
	// lock-step off one authority.
	countsChanges func(context.Context) <-chan ShardCounts

	mu       sync.Mutex // serialises membership-watch vs UpdateCounts
	epochSeq atomic.Int64
	lastNode nodeSet
	counts   ShardCounts
	state    *StateCell[*ShardMap]
}

// NewInMemoryShardMapSource builds a source over membership. vnodes <= 0 means DefaultVnodes; a nil
// partition means the default hash partition; countsChanges may be nil.
func NewInMemoryShardMapSource(
	membership Membership, initialCounts ShardCounts, vnodes int,
	partition PartitionFunc, countsChanges func(context.Context) <-chan ShardCounts,
) (*InMemoryShardMapSource, error) {
	if vnodes <= 0 {
		vnodes = DefaultVnodes
	}
	s := &InMemoryShardMapSource{
		membership: membership, vnodes: vnodes, partition: partition, countsChanges: countsChanges,
		lastNode: normalize(membership.Current()), counts: initialCounts,
	}
	m, err := s.build(s.lastNode, s.counts)
	if err != nil {
		return nil, err
	}
	s.state = NewStateCell(m)
	return s, nil
}

func (s *InMemoryShardMapSource) build(nodes nodeSet, counts ShardCounts) (*ShardMap, error) {
	a, err := NewRingAssignment(nodes, s.vnodes)
	if err != nil {
		return nil, err
	}
	return NewShardMap(Epoch(s.epochSeq.Add(1)-1), counts, a, s.partition), nil
}

// Bind starts reacting to membership (and counts) changes until ctx is done. The node set is
// guarded (not "drop the first emission") so the initial set never double-bumps the epoch.
func (s *InMemoryShardMapSource) Bind(ctx context.Context) {
	changes := s.membership.Changes(ctx)
	go func() {
		for raw := range changes {
			nodes := normalize(raw)
			s.mu.Lock()
			if len(nodes) > 0 && !nodes.equal(s.lastNode) {
				if m, err := s.build(nodes, s.counts); err == nil {
					s.lastNode = nodes
					s.state.Set(m)
				}
			}
			s.mu.Unlock()
		}
	}()
	if s.countsChanges != nil {
		cc := s.countsChanges(ctx)
		go func() {
			for c := range cc {
				_ = s.UpdateCounts(c)
			}
		}()
	}
}

// UpdateCounts is an online shard-count change: swap in newCounts and emit a ShardMap at a higher
// epoch over the unchanged node set. It is a no-op (no epoch bump) when the counts are unchanged.
func (s *InMemoryShardMapSource) UpdateCounts(newCounts ShardCounts) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if newCounts.Equal(s.counts) {
		return nil
	}
	m, err := s.build(s.lastNode, newCounts)
	if err != nil {
		return err
	}
	s.counts = newCounts
	s.state.Set(m)
	return nil
}

func (s *InMemoryShardMapSource) Current(context.Context) (*ShardMap, error) {
	return s.state.Value(), nil
}

func (s *InMemoryShardMapSource) Watch(ctx context.Context) <-chan *ShardMap {
	return s.state.Watch(ctx)
}

// InMemoryOwnershipCoordinator is a single shared coordinator for a simulated cluster: at most one
// live holder per (keyspace, shard). Acquire at a strictly higher epoch preempts a lower-epoch
// holder (invalidating its lease), modelling a fenced handoff with a monotonic fencing token.
type InMemoryOwnershipCoordinator struct {
	mu      sync.Mutex
	holders map[leaseKey]*holder
	tokens  int64
}

type leaseKey struct {
	ks    Keyspace
	shard ShardID
}

type holder struct {
	node  NodeID
	epoch Epoch
	lease *inMemoryLease
}

func NewInMemoryOwnershipCoordinator() *InMemoryOwnershipCoordinator {
	return &InMemoryOwnershipCoordinator{holders: map[leaseKey]*holder{}}
}

// CoordinatorFor returns a view scoped to one node; hand each simulated node its own.
func (c *InMemoryOwnershipCoordinator) CoordinatorFor(node NodeID) OwnershipCoordinator {
	return &nodeCoordinator{c: c, node: node}
}

type nodeCoordinator struct {
	c    *InMemoryOwnershipCoordinator
	node NodeID
}

func (n *nodeCoordinator) Acquire(_ context.Context, ks Keyspace, shard ShardID, epoch Epoch) (ShardLease, error) {
	c := n.c
	c.mu.Lock()
	defer c.mu.Unlock()
	key := leaseKey{ks, shard}
	existing := c.holders[key]
	if existing != nil && existing.epoch >= epoch {
		if existing.node == n.node {
			return existing.lease, nil // re-entrant: already ours at >= epoch
		}
		return nil, nil // held by someone else at >= epoch
	}
	c.tokens++
	lease := &inMemoryLease{c: c, ks: ks, shard: shard, epoch: epoch, token: c.tokens, key: key}
	lease.valid.Store(true)
	c.holders[key] = &holder{node: n.node, epoch: epoch, lease: lease}
	if existing != nil {
		existing.lease.valid.Store(false) // preempt the older-epoch holder
	}
	return lease, nil
}

type inMemoryLease struct {
	c     *InMemoryOwnershipCoordinator
	ks    Keyspace
	shard ShardID
	epoch Epoch
	token int64
	key   leaseKey
	valid atomic.Bool
}

func (l *inMemoryLease) Keyspace() Keyspace        { return l.ks }
func (l *inMemoryLease) Shard() ShardID            { return l.shard }
func (l *inMemoryLease) Epoch() Epoch              { return l.epoch }
func (l *inMemoryLease) FencingToken() int64       { return l.token }
func (l *inMemoryLease) FencingKey() (int64, bool) { return 0, false }
func (l *inMemoryLease) IsValid() bool             { return l.valid.Load() }

func (l *inMemoryLease) Release(context.Context) error {
	l.valid.Store(false)
	l.c.mu.Lock()
	defer l.c.mu.Unlock()
	if cur := l.c.holders[l.key]; cur != nil && cur.lease.token == l.token {
		delete(l.c.holders, l.key)
	}
	return nil
}

// SimCluster is an in-process control plane simulating a cluster with two independent rings (room
// and session/gateway) plus one ownership coordinator, for tests with zero infrastructure. By
// default the session ring spans the same nodes as the room ring.
type SimCluster struct {
	vnodes        int
	roomRegistry  *StateCell[nodeSet]
	sessionReg    *StateCell[nodeSet]
	roomCounts    *StateCell[ShardCounts]
	sessionCounts *StateCell[ShardCounts]
	ownership     *InMemoryOwnershipCoordinator
}

// NewSimCluster creates a cluster. sessionNodes nil means "same as roomNodes"; a zero
// sessionCounts means "same as roomCounts"; vnodes <= 0 means DefaultVnodes.
func NewSimCluster(roomNodes []NodeID, roomCounts ShardCounts, sessionNodes []NodeID, sessionCounts *ShardCounts, vnodes int) *SimCluster {
	if sessionNodes == nil {
		sessionNodes = roomNodes
	}
	sc := roomCounts
	if sessionCounts != nil {
		sc = *sessionCounts
	}
	if vnodes <= 0 {
		vnodes = DefaultVnodes
	}
	return &SimCluster{
		vnodes:       vnodes,
		roomRegistry: NewStateCell(normalize(roomNodes)), sessionReg: NewStateCell(normalize(sessionNodes)),
		roomCounts: NewStateCell(roomCounts), sessionCounts: NewStateCell(sc),
		ownership: NewInMemoryOwnershipCoordinator(),
	}
}

func add(n NodeID) func(nodeSet) nodeSet {
	return func(s nodeSet) nodeSet { return normalize(append(slices.Clone(s), n)) }
}

func remove(n NodeID) func(nodeSet) nodeSet {
	return func(s nodeSet) nodeSet {
		return slices.DeleteFunc(slices.Clone(s), func(x NodeID) bool { return x == n })
	}
}

func (c *SimCluster) AddRoomNode(n NodeID)       { c.roomRegistry.Update(add(n)) }
func (c *SimCluster) RemoveRoomNode(n NodeID)    { c.roomRegistry.Update(remove(n)) }
func (c *SimCluster) RoomNodes() []NodeID        { return slices.Clone(c.roomRegistry.Value()) }
func (c *SimCluster) AddSessionNode(n NodeID)    { c.sessionReg.Update(add(n)) }
func (c *SimCluster) RemoveSessionNode(n NodeID) { c.sessionReg.Update(remove(n)) }
func (c *SimCluster) SessionNodes() []NodeID     { return slices.Clone(c.sessionReg.Value()) }

// SetRoomCounts / SetSessionCounts repartition a ring across all nodes at a new epoch.
func (c *SimCluster) SetRoomCounts(sc ShardCounts)    { c.roomCounts.Set(sc) }
func (c *SimCluster) SetSessionCounts(sc ShardCounts) { c.sessionCounts.Set(sc) }
func (c *SimCluster) RoomCounts() ShardCounts         { return c.roomCounts.Value() }
func (c *SimCluster) SessionCounts() ShardCounts      { return c.sessionCounts.Value() }

func (c *SimCluster) CoordinatorFor(n NodeID) OwnershipCoordinator {
	return c.ownership.CoordinatorFor(n)
}

// PeerLocator derives a stable fake address (node id, port 0) for in-process routing.
func (c *SimCluster) PeerLocator() PeerLocator {
	return PeerLocatorFunc(func(_ context.Context, n NodeID) (*PeerAddress, error) {
		return &PeerAddress{Host: string(n), Port: 0}, nil
	})
}

func (c *SimCluster) RoomMembershipFor(self NodeID) Membership {
	return &InMemoryMembership{self: self, registry: c.roomRegistry}
}

func (c *SimCluster) SessionMembershipFor(self NodeID) Membership {
	return &InMemoryMembership{self: self, registry: c.sessionReg}
}

func (c *SimCluster) RoomSourceFor(ctx context.Context, self NodeID) (*InMemoryShardMapSource, error) {
	s, err := NewInMemoryShardMapSource(c.RoomMembershipFor(self), c.roomCounts.Value(), c.vnodes, nil, c.roomCounts.Watch)
	if err == nil {
		s.Bind(ctx)
	}
	return s, err
}

func (c *SimCluster) SessionSourceFor(ctx context.Context, self NodeID) (*InMemoryShardMapSource, error) {
	s, err := NewInMemoryShardMapSource(c.SessionMembershipFor(self), c.sessionCounts.Value(), c.vnodes, nil, c.sessionCounts.Watch)
	if err == nil {
		s.Bind(ctx)
	}
	return s, err
}

// RouterFor is a fully wired ShardRouter for self tracking both of this cluster's rings.
func (c *SimCluster) RouterFor(ctx context.Context, self NodeID) (*ShardRouter, error) {
	rs, err := c.RoomSourceFor(ctx, self)
	if err != nil {
		return nil, err
	}
	ss, err := c.SessionSourceFor(ctx, self)
	if err != nil {
		return nil, err
	}
	return NewShardRouter(ctx, c.RoomMembershipFor(self), rs, c.SessionMembershipFor(self), ss, c.PeerLocator())
}
