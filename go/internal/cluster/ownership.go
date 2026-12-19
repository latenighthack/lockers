package cluster

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/latenighthack/lockers/go/internal/ring"
	"github.com/latenighthack/lockers/go/internal/room"
	"github.com/latenighthack/lockers/go/internal/session"
	"github.com/latenighthack/lockers/go/internal/store"
)

// RoomOwnership is the cluster room.Ownership: one fenced authority
// partition per room (keyspace 0 shard), as Kotlin's RingRoomOwnership.
type RoomOwnership struct{ n *Node }

// RoomOwnership returns the node's room ownership.
func (n *Node) RoomOwnership() RoomOwnership { return RoomOwnership{n} }

var _ room.Ownership = RoomOwnership{}

// Resolve returns Local with the partition's fence when this node holds the
// claim. A non-owner returns the claimant's roster peer address (never
// empty); while the control view is uncertain it returns UNAVAILABLE instead
// of a route it cannot vouch for. Keyspace is ignored: room, keyspace and
// locker authority and agent effects share one coordinator.
func (o RoomOwnership) Resolve(ctx context.Context, _ int64, roomID []byte) (room.Placement, error) {
	n := o.n
	n.mu.RLock()
	m := n.roomMap
	if m == nil {
		n.mu.RUnlock()
		return room.Placement{}, errUnavailable
	}
	shard := int(m.Shard(0, roomID))
	p := RoomPartition(0, shard)
	if e, ok := n.held[p]; ok && !n.draining[p] && n.authorityLocked(n.now()) {
		n.mu.RUnlock()
		return local(p, n.owner, e), nil
	}
	desired := string(m.Assignment().Owner(0, ring.ShardID(shard)))
	certain := n.certain
	version := n.roomSpec.Version
	cached, hasRoute := n.routes[p]
	draining := n.draining[p]
	n.mu.RUnlock()
	if !certain {
		return room.Placement{}, errUnavailable
	}
	now := millis(n.now())
	if desired == n.cfg.NodeID && !draining && !hasRoute {
		// First contact: claim inline rather than wait for the reconcile.
		n.recMu.Lock()
		ok := n.Owns(p) || n.canAcquire() && n.acquireLocked(ctx, p)
		n.recMu.Unlock()
		if ok {
			n.mu.RLock()
			e, held := n.held[p]
			n.mu.RUnlock()
			if held {
				return local(p, n.owner, e), nil
			}
		}
		n.mu.RLock()
		cached, hasRoute = n.routes[p]
		n.mu.RUnlock()
	}
	if hasRoute && cached.ExpiresAt > now && cached.Node != n.owner {
		if addr, ok := n.cfg.Peers[NodeOf(cached.Node)]; ok {
			return room.Placement{Addr: addr, Epoch: int64(cached.Epoch)}, nil
		}
	}
	var row *store.Owner
	if err := n.st.View(ctx, func(tx store.ReadTx) error {
		var err error
		row, err = tx.LookupPartition(p)
		return err
	}); err != nil {
		return room.Placement{}, errUnavailable
	}
	if row != nil && row.ExpiresAt > now && row.Node != n.owner {
		if addr, ok := n.cfg.Peers[NodeOf(row.Node)]; ok {
			n.mu.Lock()
			n.routes[p] = *row
			n.mu.Unlock()
			return room.Placement{Addr: addr, Epoch: int64(row.Epoch)}, nil
		}
	}
	if desired != n.cfg.NodeID {
		if addr, ok := n.cfg.Peers[desired]; ok {
			return room.Placement{Addr: addr, Epoch: version}, nil
		}
	}
	return room.Placement{}, errUnavailable
}

func (n *Node) canAcquire() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.certain && n.authorityLocked(n.now())
}

func local(p, owner string, e store.Epoch) room.Placement {
	return room.Placement{Local: true, Partition: p, Fence: store.Fence{Partition: p, Node: owner, Epoch: e}}
}

// Invalidate drops the cached route of room's partition and, if this node
// believed it held it, re-verifies the claim (a refused commit means the
// fence moved).
func (o RoomOwnership) Invalidate(roomID []byte) {
	n := o.n
	n.mu.Lock()
	if n.roomMap != nil {
		p := RoomPartition(0, int(n.roomMap.Shard(0, roomID)))
		delete(n.routes, p)
		if _, ok := n.held[p]; ok {
			n.verify[p] = true
		}
	}
	n.mu.Unlock()
	n.signal()
}

// SessionOwnership is the cluster session.Ownership over the session ring.
// It is resolved before the session's sequence key rotates; a non-owner
// answers EPOCH_STALE with the owner's validated public address only.
type SessionOwnership struct{ n *Node }

// SessionOwnership returns the node's session ownership.
func (n *Node) SessionOwnership() SessionOwnership { return SessionOwnership{n} }

var _ session.Ownership = SessionOwnership{}

func (o SessionOwnership) Resolve(_ context.Context, sid store.SessionID) (session.Owner, error) {
	n := o.n
	n.mu.RLock()
	defer n.mu.RUnlock()
	if !n.certain || n.sessMap == nil || !n.authorityLocked(n.now()) {
		return session.Owner{}, status.Error(codes.Unavailable, "Session owner temporarily unavailable")
	}
	owner := string(n.sessMap.Owner(ring.SessionKeyspace, sid))
	if owner == n.cfg.NodeID {
		return session.Owner{Local: true}, nil
	}
	m, ok := n.live[owner]
	if !ok || m.public == "" {
		return session.Owner{}, status.Error(codes.Unavailable, "Public session endpoint unavailable")
	}
	return session.Owner{Address: m.public, Epoch: n.sessSpec.Version}, nil
}
