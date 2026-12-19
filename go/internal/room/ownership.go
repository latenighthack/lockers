package room

import (
	"context"
	"errors"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	"github.com/latenighthack/lockers/go/internal/store"
)

// LocalPartition is the single partition a single-node host indexes room work
// under (delivery and agent work). Delivery workers claim it.
const LocalPartition = "standalone" // = delivery.StandalonePartition

// Placement is where writes to a (keyspace, room) shard are coordinated.
type Placement struct {
	// Local: this node owns the shard. Partition and Fence bind the commit.
	Local     bool
	Partition string
	Fence     store.Fence
	// Remote owner (Local == false). Addr is a schemeless host:port, possibly
	// empty when the owner is unknown.
	Addr  string
	Epoch int64
}

// Ownership decides whether this node coordinates writes for a room shard. It
// ports RoomOwnership; the cluster layer replaces LocalOwnership.
type Ownership interface {
	// Resolve returns the shard placement. ErrClaimCapacity maps to
	// FAILED_PRECONDITION. Stale epochs surface at commit time as
	// store.ErrEpochStale / store.ErrNotOwner and are answered as NOT_OWNER.
	Resolve(ctx context.Context, keyspace int64, room []byte) (Placement, error)
	// Invalidate drops cached routing for room after a lost or refused commit.
	Invalidate(room []byte)
}

// ErrClaimCapacity mirrors RoomClaimCapacityExceeded.
var ErrClaimCapacity = errors.New("room: permanent room claim namespace exhausted")

// LocalOwnership owns every room (single node, unfenced).
type LocalOwnership struct{}

func (LocalOwnership) Resolve(context.Context, int64, []byte) (Placement, error) {
	return Placement{Local: true, Partition: LocalPartition, Fence: store.Fence{Partition: LocalPartition}}, nil
}
func (LocalOwnership) Invalidate([]byte) {}

// Forwarder forwards a write to the owning node over the peer surface (Kotlin
// forwardToOwnerOrNull). method is the Room RPC name. A nil Forwarder means no
// forwarding: the caller receives NOT_OWNER with the redirect.
type Forwarder interface {
	Forward(ctx context.Context, addr, method string, req, resp proto.Message) error
}

func redirectOf(p Placement) *commonv1.ShardRedirect {
	return &commonv1.ShardRedirect{OwnerAddress: p.Addr, Epoch: p.Epoch}
}
