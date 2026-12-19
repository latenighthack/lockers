package lockers

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	broadcastv1 "github.com/latenighthack/lockers/go/gen/broadcast/v1"
	clusterv1 "github.com/latenighthack/lockers/go/gen/cluster/v1"
	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
)

type (
	sessionService struct {
		sessionv1.UnimplementedSessionServer
	}
	gatewayService struct {
		sessionv1.UnimplementedSessionGatewayServer
	}
	pushService      struct{ pushv1.UnimplementedPushServer }
	pushAdminService struct {
		pushv1.UnimplementedPushAdminServer
	}
	pushGwService struct {
		pushv1.UnimplementedPushGatewayServer
	}
	clusterService struct {
		clusterv1.UnimplementedClusterServer
	}
	broadcastService struct {
		broadcastv1.UnimplementedBroadcastAdminServer
	}
)

// roomService implements Room.Capabilities; everything else is unimplemented.
type roomService struct {
	roomv1.UnimplementedRoomServer
	caps *roomv1.CapabilitiesResponse
}

func newRoomService(cfg Config) *roomService {
	maxBytes := int32(8 * 1024 * 1024)
	if l := int32(cfg.Limits.MaxLockerPayloadBytes); l < maxBytes {
		maxBytes = l
	}
	outbox := !cfg.DisableDeliveryOutbox
	// Ported from RoomServiceImpl.capabilities. The Kotlin store-derived flags
	// (subscriptionRevisions, snapshotPaging) are true for the default production
	// store, which is the contract the Go stores must honour.
	return &roomService{caps: &roomv1.CapabilitiesResponse{
		SubscriptionRevisions: true,
		AuthorityV2:           true,
		DeleteReceipts:        true,
		SnapshotPaging:        true,
		WriteOutcomes:         true,
		SubscribeAndSnapshot:  outbox,
		GetLockers:            true,
		PostLockerChanges:     outbox,
		WriteReceipts:         outbox,
		MaxBatchItems:         64,
		MaxBatchBytes:         maxBytes,
	}}
}

func (r *roomService) Capabilities(context.Context, *roomv1.CapabilitiesRequest) (*roomv1.CapabilitiesResponse, error) {
	return proto.Clone(r.caps).(*roomv1.CapabilitiesResponse), nil
}

// registerPublic mounts Kotlin's clientServices: Session, Room, Push.
func registerPublic(s grpc.ServiceRegistrar, room *roomService) {
	sessionv1.RegisterSessionServer(s, sessionService{})
	roomv1.RegisterRoomServer(s, room)
	pushv1.RegisterPushServer(s, pushService{})
}

// registerPrivileged mounts Kotlin's adminServices and peerServices.
func registerPrivileged(s grpc.ServiceRegistrar, room *roomService) {
	pushv1.RegisterPushAdminServer(s, pushAdminService{})
	broadcastv1.RegisterBroadcastAdminServer(s, broadcastService{})
	clusterv1.RegisterClusterServer(s, clusterService{})
	sessionv1.RegisterSessionGatewayServer(s, gatewayService{})
	pushv1.RegisterPushGatewayServer(s, pushGwService{})
	roomv1.RegisterRoomServer(s, room)
}

var (
	adminServices = map[string]bool{
		pushv1.PushAdmin_ServiceDesc.ServiceName:           true,
		broadcastv1.BroadcastAdmin_ServiceDesc.ServiceName: true,
		clusterv1.Cluster_ServiceDesc.ServiceName:          true,
	}
	peerServices = map[string]bool{
		sessionv1.SessionGateway_ServiceDesc.ServiceName: true,
		pushv1.PushGateway_ServiceDesc.ServiceName:       true,
		roomv1.Room_ServiceDesc.ServiceName:              true,
	}
)

type domainStub struct{}

func (domainStub) CommitBatch(context.Context, Tx, CommitBatchRequest) (CommitBatchResult, error) {
	return CommitBatchResult{}, status.Error(codes.Unimplemented, "lockers domain CommitBatch is not implemented")
}
