package gateway

import (
	"context"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
	"github.com/latenighthack/lockers/go/internal/session"
	"github.com/latenighthack/lockers/go/internal/store"
)

// Service implements sessionv1.SessionGatewayServer: the peer-only RPC that
// accepts already-routed events into this node's session inboxes. It is
// mounted only on the privileged handler (x-lockers-peer-token).
type Service struct {
	sessionv1.UnimplementedSessionGatewayServer
	Store    store.Store
	Acceptor *Acceptor
	Registry session.Registry // nil = NoopRegistry
	Clock    session.Clock    // nil = system clock
	Logger   *slog.Logger
}

var (
	_ sessionv1.SessionGatewayServer = (*Service)(nil)
	_ Client                         = (*Service)(nil)
)

var (
	errBatchBounds     = status.Error(codes.OutOfRange, "Gateway batch exceeds configured bounds")
	errBatchExpansion  = status.Error(codes.OutOfRange, "Inbox batch expansion exceeds 64MiB")
	errGatewayStorage  = status.Error(codes.Unavailable, "Gateway inbox storage unavailable")
	recipientsPerBatch = int64(MaxRecipients)
)

// PostEvents accepts ordered groups; each OK result means that group's inbox
// rows are durable. The whole batch's recipient expansion is admitted before
// any group persists.
func (s *Service) PostEvents(ctx context.Context, req *sessionv1.PostEventsRequest) (*sessionv1.PostEventsResponse, error) {
	var recipients int64
	for _, g := range req.GetGroups() {
		recipients += int64(len(g.GetSessionIds()))
	}
	if len(req.GetGroups()) > MaxGroupsPerBatch || recipients > recipientsPerBatch || proto.Size(req) > MaxEnvelopeBytes {
		return nil, errBatchBounds
	}
	var expansion int64
	for _, g := range req.GetGroups() {
		eventBytes := proto.Size(g.GetEvent())
		seen := map[string]bool{}
		for _, sid := range g.GetSessionIds() {
			if seen[string(sid.GetRawValue())] {
				continue
			}
			seen[string(sid.GetRawValue())] = true
			expansion += store.RecipientExpansionBytes(eventBytes, proto.Size(sid))
			if expansion > MaxBatchExpansionBytes {
				return nil, errBatchExpansion
			}
		}
	}
	out := &sessionv1.PostEventsResponse{Results: make([]*sessionv1.PostEventResponse, 0, len(req.GetGroups()))}
	for _, g := range req.GetGroups() {
		r, err := s.PostEvent(ctx, g)
		if err != nil {
			return nil, err
		}
		out.Results = append(out.Results, r)
	}
	return out, nil
}

// PostEvent accepts one group (Kotlin SessionServiceImpl.postEvent).
func (s *Service) PostEvent(ctx context.Context, req *sessionv1.PostEventRequest) (*sessionv1.PostEventResponse, error) {
	if !ValidRecipients(req.GetSessionIds()) || proto.Size(req) > MaxEnvelopeBytes || !ValidEvent(req.GetEvent()) {
		return &sessionv1.PostEventResponse{Result: ResultInvalid}, nil
	}
	ev := req.GetEvent()
	encoded, err := Encode(ev)
	if err != nil {
		return &sessionv1.PostEventResponse{Result: ResultInvalid}, nil
	}
	sessions := Distinct(req.GetSessionIds())
	clock := s.Clock
	if clock == nil {
		clock = session.SystemClock
	}
	now := session.NowMillis(clock)
	var out *Outcome
	err = s.Store.InTx(ctx, func(tx store.Tx) error {
		var err error
		out, err = s.Acceptor.AcceptTx(ctx, tx, now, sessions, ev, encoded)
		return err
	})
	if err != nil {
		s.logger().Warn("gateway inbox acceptance failed", "error", err)
		return nil, errGatewayStorage
	}
	if out.Result != ResultOK {
		return &sessionv1.PostEventResponse{Result: out.Result}, nil
	}
	out.AfterCommit()
	if s.Registry != nil && len(out.Accepted) > 0 {
		moved, err := s.Registry.RemoteSessions(ctx, out.Accepted)
		if err != nil {
			return nil, errGatewayStorage
		}
		if len(moved) > 0 {
			return &sessionv1.PostEventResponse{Result: ResultRetryRouting}, nil
		}
	}
	return &sessionv1.PostEventResponse{Result: ResultOK}, nil
}

func (s *Service) logger() *slog.Logger {
	if s.Logger == nil {
		return slog.Default()
	}
	return s.Logger
}
