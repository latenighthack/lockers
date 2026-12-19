package lockers

import (
	"google.golang.org/grpc"

	broadcastv1 "github.com/latenighthack/lockers/go/gen/broadcast/v1"
	clusterv1 "github.com/latenighthack/lockers/go/gen/cluster/v1"
	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
	"github.com/latenighthack/lockers/go/internal/room"
	"github.com/latenighthack/lockers/go/internal/telemetry"
)

type clusterService struct {
	clusterv1.UnimplementedClusterServer
	l *clusterLayer
}

// newRoomService builds the Room service from the host configuration. It
// serves Capabilities at once and every other RPC once Open binds the store.
func newRoomService(cfg Config, cl *clusterLayer, tracing *telemetry.Tracing) *room.Service {
	clock := cfg.Clock
	rc := room.Config{
		MaxLockerPayloadBytes: cfg.Limits.MaxLockerPayloadBytes,
		DisableDeliveryOutbox: cfg.DisableDeliveryOutbox,
		PeerToken:             cfg.PeerToken,
		Agents:                cfg.Agents,
		Now:                   clock.Now,
		Ownership:             roomOwnership(cl),
		Forwarder:             roomForwarder(cl),
		Metrics:               cfg.Metrics,
		RoomWritesPerSecond:   int(cfg.Limits.RoomWritesPerSecond),
		RoomWriteBurst:        int(cfg.Limits.RoomWriteBurst),
		Limits:                cfg.Limits.roomLimits(),
	}
	if tracing != nil {
		rc.Span = tracing.Span
	}
	if cl != nil {
		rc.AgentWorkLease = cl.agentLease
		rc.PartitionFence, rc.OnOwnerLost = cl.fence, cl.verify
	}
	return room.New(rc)
}

// registerPublic mounts Kotlin's clientServices: Session, Room, Push.
func registerPublic(s grpc.ServiceRegistrar, room *room.Service, sessions *sessionLayer, pb *pushBridge) {
	sessionv1.RegisterSessionServer(s, sessions.session)
	roomv1.RegisterRoomServer(s, room)
	pushv1.RegisterPushServer(s, pb)
}

// registerPrivileged mounts Kotlin's adminServices and peerServices.
func registerPrivileged(s grpc.ServiceRegistrar, room *room.Service, sessions *sessionLayer, pb *pushBridge, cl *clusterLayer) {
	pushv1.RegisterPushAdminServer(s, pb)
	broadcastv1.RegisterBroadcastAdminServer(s, pb)
	clusterv1.RegisterClusterServer(s, clusterService{l: cl})
	sessionv1.RegisterSessionGatewayServer(s, sessions.gateway)
	pushv1.RegisterPushGatewayServer(s, pb)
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

func roomOwnership(cl *clusterLayer) room.Ownership {
	if cl == nil {
		return nil
	}
	return lazyRoomOwnership{cl}
}

func roomForwarder(cl *clusterLayer) room.Forwarder {
	if cl == nil {
		return nil
	}
	return lazyForwarder{cl}
}
