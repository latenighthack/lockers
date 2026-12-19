package cluster

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"time"

	"google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
	"github.com/latenighthack/lockers/go/internal/gateway"
	"github.com/latenighthack/lockers/go/internal/room"
)

// PeerTokenHeader authenticates peer RPC.
const PeerTokenHeader = "x-lockers-peer-token"

// ForwardedParam marks a one-hop forwarded Room call (Kotlin "fwd").
const ForwardedParam = "fwd"

const maxPeerMessage = 8 << 20

// PeerPool is the authenticated east-west transport: ktbuf unary calls over
// pooled HTTP/1.1 keep-alive connections to roster peers only. Delivery's
// per-destination semaphores and call timeouts (internal/delivery) bound the
// load it carries; the pool bounds connections per peer.
type PeerPool struct {
	token   string
	roster  map[string]string // node -> addr
	allowed map[string]bool   // addr -> roster member
	client  *http.Client
}

// NewPeerPool builds the pool for the node's roster.
func (n *Node) NewPeerPool() *PeerPool {
	allowed := map[string]bool{}
	for _, a := range n.cfg.Peers {
		allowed[a] = true
	}
	tr := &http.Transport{
		DialContext:         (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 15 * time.Second}).DialContext,
		MaxIdleConns:        256,
		MaxIdleConnsPerHost: 16,
		MaxConnsPerHost:     64,
		IdleConnTimeout:     90 * time.Second,
		ForceAttemptHTTP2:   false,
	}
	return &PeerPool{token: n.cfg.PeerToken, roster: n.cfg.Peers, allowed: allowed, client: &http.Client{Transport: tr}}
}

// Close drops idle pooled connections.
func (p *PeerPool) Close() { p.client.CloseIdleConnections() }

var errNotPeer = grpcstatus.Error(codes.Unavailable, "peer is not in the cluster roster")

// Call performs one authenticated ktbuf unary call to addr (a roster
// address).
func (p *PeerPool) Call(ctx context.Context, addr, service, method string, req, resp proto.Message, forwarded bool) error {
	if !p.allowed[addr] {
		return errNotPeer
	}
	body, err := proto.Marshal(req)
	if err != nil {
		return grpcstatus.Error(codes.Internal, "cannot encode peer request")
	}
	url := "http://" + addr + "/api/" + service + "/" + method
	if forwarded {
		url += "?" + ForwardedParam + "=1"
	}
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return grpcstatus.Error(codes.Internal, "invalid peer request")
	}
	hreq.Header.Set("Content-Type", "application/proto")
	hreq.Header.Set(PeerTokenHeader, p.token)
	hres, err := p.client.Do(hreq)
	if err != nil {
		if ctx.Err() != nil {
			return grpcstatus.FromContextError(ctx.Err()).Err()
		}
		return grpcstatus.Error(codes.Unavailable, "peer unreachable")
	}
	defer hres.Body.Close()
	data, err := io.ReadAll(io.LimitReader(hres.Body, maxPeerMessage+1))
	if err != nil || len(data) > maxPeerMessage {
		return grpcstatus.Error(codes.Unavailable, "peer response unreadable")
	}
	code, err := strconv.Atoi(hres.Header.Get("grpc-status"))
	if err != nil {
		return grpcstatus.Error(codes.Unavailable, "peer response without status")
	}
	if code != 0 {
		if raw := hres.Header.Get("grpc-status-details-bin"); raw != "" {
			if b, err := base64.RawStdEncoding.DecodeString(raw); err == nil {
				var st status.Status
				if proto.Unmarshal(b, &st) == nil && st.Code == int32(code) {
					return grpcstatus.FromProto(&st).Err()
				}
			}
		}
		return grpcstatus.Error(codes.Code(code), string(data))
	}
	if err := proto.Unmarshal(data, resp); err != nil {
		return grpcstatus.Error(codes.Unavailable, "peer response undecodable")
	}
	return nil
}

// Connect implements gateway.RemoteGateway. The node of the directory row
// selects the roster address; the row's own address is used only if it
// agrees, so a row can never steer delivery outside the roster.
func (p *PeerPool) Connect(_ context.Context, owner, addr string) (gateway.Client, error) {
	a, ok := p.roster[NodeOf(owner)]
	if !ok || (addr != "" && addr != a) {
		return nil, errors.New("cluster: gateway owner is not a roster peer")
	}
	return peerGateway{p: p, addr: a}, nil
}

var _ gateway.RemoteGateway = (*PeerPool)(nil)

type peerGateway struct {
	p    *PeerPool
	addr string
}

var gatewayService = sessionv1.SessionGateway_ServiceDesc.ServiceName

func (g peerGateway) PostEvents(ctx context.Context, req *sessionv1.PostEventsRequest) (*sessionv1.PostEventsResponse, error) {
	out := &sessionv1.PostEventsResponse{}
	return out, g.p.Call(ctx, g.addr, gatewayService, "PostEvents", req, out, false)
}

func (g peerGateway) PostEvent(ctx context.Context, req *sessionv1.PostEventRequest) (*sessionv1.PostEventResponse, error) {
	out := &sessionv1.PostEventResponse{}
	return out, g.p.Call(ctx, g.addr, gatewayService, "PostEvent", req, out, false)
}

// Forwarder implements room.Forwarder: one-hop forwarding of a write to the
// owner's privileged listener, marked forwarded so the owner never forwards
// again.
func (p *PeerPool) Forwarder() room.Forwarder { return forwarder{p} }

type forwarder struct{ p *PeerPool }

func (f forwarder) Forward(ctx context.Context, addr, method string, req, resp proto.Message) error {
	return f.p.Call(ctx, addr, roomv1.Room_ServiceDesc.ServiceName, method, req, resp, true)
}
