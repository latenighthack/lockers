package push

import (
	"context"
	"crypto/rand"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	broadcastv1 "github.com/latenighthack/lockers/go/gen/broadcast/v1"
	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	"github.com/latenighthack/lockers/go/internal/store"
)

const (
	broadcastEventIDBytes = 16
	maxRecipients         = 1024
	maxNotificationBytes  = 64 * 1024
	maxEnvelopeBytes      = 8 * 1024 * 1024
)

// Broadcast returns BroadcastAdmin. A broadcast is an Event with an empty room id
// and a fresh event id, written into each target session's inbox with the
// ordinary AcceptInboxBatch (dedup, quotas and ledgers apply). When the
// notification carries a push, the same transaction enqueues one durable push per
// registered backend of every newly accepted session (stable identity: the event
// id), so a replay of the inbox write enqueues no second push. notify, if
// non-nil, is called after commit so live streams can pick up the new rows.
//
// Register it on the privileged surface only; the host authenticates the admin
// token there. "All sessions" pages through live sessions (1024 per transaction)
// instead of Kotlin's unbounded getAllSessions.
func (s *Service) Broadcast(notify InboxNotifier) broadcastv1.BroadcastAdminServer {
	return broadcaster{s: s, notify: notify}
}

type broadcaster struct {
	broadcastv1.UnimplementedBroadcastAdminServer
	s      *Service
	notify InboxNotifier
}

func (b broadcaster) Broadcast(ctx context.Context, req *broadcastv1.BroadcastRequest) (*broadcastv1.BroadcastResponse, error) {
	if n := req.GetNotification(); n != nil && proto.Size(n) > maxNotificationBytes {
		return nil, status.Error(codes.InvalidArgument, "notification too large")
	}
	eventID := make([]byte, broadcastEventIDBytes)
	_, _ = rand.Read(eventID)
	event := &commonv1.Event{RoomId: &commonv1.RoomId{}, EventId: &commonv1.EventId{RawValue: eventID},
		Notification: req.GetNotification()}
	payload, err := proto.Marshal(event)
	if err != nil || len(payload) > maxEnvelopeBytes-16*1024 {
		return nil, status.Error(codes.InvalidArgument, "event too large")
	}

	var delivered int64
	deliver := func(sessions []store.SessionID) error {
		n, err := b.deliverPage(ctx, sessions, eventID, payload, req.GetNotification().GetPush())
		delivered += n
		return err
	}
	switch kind := req.GetTarget().GetKind().(type) {
	case *commonv1.BroadcastTarget_All:
		var after store.SessionID
		for {
			var page []store.SessionID
			err := b.s.st.View(ctx, func(tx store.ReadTx) error {
				l, ok := tx.(store.SessionLister)
				if !ok {
					return status.Error(codes.Unimplemented, "store cannot list sessions")
				}
				var err error
				page, err = l.ListSessions(after, maxRecipients)
				return err
			})
			if err != nil {
				return nil, broadcastErr(err)
			}
			if err := deliver(page); err != nil {
				return nil, broadcastErr(err)
			}
			if len(page) < maxRecipients {
				break
			}
			after = page[len(page)-1]
		}
	case *commonv1.BroadcastTarget_Sessions:
		ids := kind.Sessions.GetSessionIds()
		if len(ids) > maxRecipients {
			return nil, status.Error(codes.InvalidArgument, "too many recipients")
		}
		seen := map[string]bool{}
		var sessions []store.SessionID
		for _, id := range ids {
			raw := id.GetRawValue()
			if !store.ValidID(raw) {
				return nil, status.Error(codes.InvalidArgument, "invalid session id")
			}
			if !seen[string(raw)] {
				seen[string(raw)] = true
				sessions = append(sessions, raw)
			}
		}
		if err := deliver(sessions); err != nil {
			return nil, broadcastErr(err)
		}
	}
	return &broadcastv1.BroadcastResponse{Result: broadcastv1.BroadcastResponse_OK, Delivered: delivered}, nil
}

func (b broadcaster) deliverPage(ctx context.Context, sessions []store.SessionID, eventID, payload []byte, push *commonv1.Push) (int64, error) {
	if len(sessions) == 0 {
		return 0, nil
	}
	var accepted []store.SessionID
	var touched Touched
	err := b.s.st.InTx(ctx, func(tx store.Tx) error {
		accepted, touched = nil, Touched{}
		now := b.s.nowMs()
		items := make([]store.InboxItem, len(sessions))
		for i, sid := range sessions {
			items[i] = store.InboxItem{Session: sid, Event: eventID, Payload: payload}
		}
		res, err := tx.AcceptInboxBatch(items, now)
		if err != nil {
			return err
		}
		for _, i := range res.Accepted {
			accepted = append(accepted, sessions[i])
		}
		if push == nil {
			return nil
		}
		for _, sid := range accepted {
			t, err := b.s.EnqueueTx(tx, now, []store.SessionID{sid}, push, eventID, "broadcast")
			if errors.Is(err, store.ErrQuota) {
				continue // that session's push queue is full; its inbox row is still delivered
			}
			if err != nil {
				return err
			}
			for p, e := range t {
				x := touched[p]
				x.b, x.n = e.b, x.n+e.n
				touched[p] = x
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	if wake := b.s.wakeFn(touched); wake != nil {
		wake()
	}
	if b.notify != nil && len(accepted) > 0 {
		b.notify.NotifyInbox(accepted)
	}
	return int64(len(accepted)), nil
}

func broadcastErr(err error) error {
	if _, ok := status.FromError(err); ok {
		return err
	}
	switch {
	case errors.Is(err, store.ErrUnknownSession):
		return status.Error(codes.NotFound, "unknown session")
	case errors.Is(err, store.ErrQuota):
		return status.Error(codes.ResourceExhausted, "inbox capacity exhausted")
	case errors.Is(err, store.ErrInvalid), errors.Is(err, store.ErrIdentityReuse):
		return status.Error(codes.InvalidArgument, "invalid broadcast")
	}
	return status.Error(codes.Internal, "broadcast: storage failure")
}
