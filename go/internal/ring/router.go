package ring

import (
	"context"
	"sync/atomic"
)

// Route is the resolved owner of a partition key, on a specific ring, at that ring's epoch.
type Route struct {
	IsLocal bool
	Node    NodeID
	Address *PeerAddress // nil when local or unknown
	Epoch   Epoch
}

// NodeAddress is a ring member and the address peers/clients reach it at (nil when unknown).
type NodeAddress struct {
	Node    NodeID
	Address *PeerAddress
}

// RingTopology is a read-only summary of ONE ring at its current epoch.
type RingTopology struct {
	Epoch  Epoch
	Counts ShardCounts
	Nodes  []NodeAddress
}

// Topology holds both independent rings' topologies at their respective epochs.
type Topology struct {
	Room    RingTopology
	Session RingTopology
}

// ringView is one ring's live view: its Membership plus the latest ShardMap tracked from its source.
type ringView struct {
	membership Membership
	source     ShardMapSource
	m          atomic.Pointer[ShardMap]
}

func (v *ringView) self() NodeID        { return v.membership.Self() }
func (v *ringView) shardMap() *ShardMap { return v.m.Load() }

func (v *ringView) start(ctx context.Context) {
	ch := v.source.Watch(ctx)
	go func() {
		for sm := range ch {
			v.m.Store(sm)
		}
	}()
}

// ShardRouter is the facade the server calls to resolve ownership. It holds TWO independent rings:
// the room ring (write coordination, keyed by (LockerKeyspace, roomId)) and the session/gateway
// ring (live WebSocket + inbox delivery, keyed by sessionId under SessionKeyspace). Each has its
// own Membership, ShardMapSource, epoch and shard counts. Safe for concurrent use.
type ShardRouter struct {
	room, session *ringView
	locator       PeerLocator
}

// NewShardRouter wires the room and session rings from independent sources and starts tracking
// their ShardMap streams until ctx is done.
func NewShardRouter(
	ctx context.Context,
	roomMembership Membership, roomSource ShardMapSource,
	sessionMembership Membership, sessionSource ShardMapSource,
	locator PeerLocator,
) (*ShardRouter, error) {
	room, err := newRingView(ctx, roomMembership, roomSource)
	if err != nil {
		return nil, err
	}
	session, err := newRingView(ctx, sessionMembership, sessionSource)
	if err != nil {
		return nil, err
	}
	r := &ShardRouter{room: room, session: session, locator: locator}
	room.start(ctx)
	session.start(ctx)
	return r, nil
}

// NewCoLocatedShardRouter puts both axes on one ring/membership/source (single-fleet deployment).
// Rooms and sessions still route independently via their distinct keyspaces but share a node set
// and epoch.
func NewCoLocatedShardRouter(ctx context.Context, m Membership, source ShardMapSource, locator PeerLocator) (*ShardRouter, error) {
	return NewShardRouter(ctx, m, source, m, source, locator)
}

func newRingView(ctx context.Context, m Membership, s ShardMapSource) (*ringView, error) {
	initial, err := s.Current(ctx)
	if err != nil {
		return nil, err
	}
	v := &ringView{membership: m, source: s}
	v.m.Store(initial)
	return v, nil
}

func (r *ShardRouter) RoomSelf() NodeID      { return r.room.self() }
func (r *ShardRouter) SessionSelf() NodeID   { return r.session.self() }
func (r *ShardRouter) RoomEpoch() Epoch      { return r.room.shardMap().Epoch() }
func (r *ShardRouter) SessionEpoch() Epoch   { return r.session.shardMap().Epoch() }
func (r *ShardRouter) RoomMap() *ShardMap    { return r.room.shardMap() }
func (r *ShardRouter) SessionMap() *ShardMap { return r.session.shardMap() }

// RoomMapWatch is the room ring's ShardMap stream (each emission at a higher epoch).
func (r *ShardRouter) RoomMapWatch(ctx context.Context) <-chan *ShardMap {
	return r.room.source.Watch(ctx)
}

// SessionMapWatch is the session ring's ShardMap stream.
func (r *ShardRouter) SessionMapWatch(ctx context.Context) <-chan *ShardMap {
	return r.session.source.Watch(ctx)
}

// RouteRoom resolves the room ring: who coordinates writes/fan-out for (ks, roomID).
func (r *ShardRouter) RouteRoom(ctx context.Context, ks Keyspace, roomID []byte) (Route, error) {
	m := r.room.shardMap()
	return r.resolve(ctx, r.room, m, m.Owner(ks, roomID))
}

// RouteSession resolves the session ring: which gateway server hosts this session.
func (r *ShardRouter) RouteSession(ctx context.Context, sessionID []byte) (Route, error) {
	m := r.session.shardMap()
	return r.resolve(ctx, r.session, m, m.Owner(SessionKeyspace, sessionID))
}

// resolve uses the single snapshot m for both owner and epoch so they are always consistent.
func (r *ShardRouter) resolve(ctx context.Context, ring *ringView, m *ShardMap, owner NodeID) (Route, error) {
	local := owner == ring.self()
	var addr *PeerAddress
	if !local {
		var err error
		if addr, err = r.locator.AddressOf(ctx, owner); err != nil {
			return Route{}, err
		}
	}
	return Route{IsLocal: local, Node: owner, Address: addr, Epoch: m.Epoch()}, nil
}

// Topology snapshots both rings' epochs, shard counts and member addresses (for GetTopology).
func (r *ShardRouter) Topology(ctx context.Context) (Topology, error) {
	room, err := r.ringTopology(ctx, r.room)
	if err != nil {
		return Topology{}, err
	}
	session, err := r.ringTopology(ctx, r.session)
	if err != nil {
		return Topology{}, err
	}
	return Topology{Room: room, Session: session}, nil
}

func (r *ShardRouter) ringTopology(ctx context.Context, v *ringView) (RingTopology, error) {
	m := v.shardMap()
	out := RingTopology{Epoch: m.Epoch(), Counts: m.Counts()}
	for _, n := range m.Nodes() {
		a, err := r.locator.AddressOf(ctx, n)
		if err != nil {
			return RingTopology{}, err
		}
		out.Nodes = append(out.Nodes, NodeAddress{Node: n, Address: a})
	}
	return out, nil
}
