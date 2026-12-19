package push

import (
	"context"
	"sync"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	broadcastv1 "github.com/latenighthack/lockers/go/gen/broadcast/v1"
	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	"github.com/latenighthack/lockers/go/internal/store"
)

type recNotifier struct {
	mu  sync.Mutex
	ids [][]byte
}

func (r *recNotifier) NotifyInbox(s []store.SessionID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, id := range s {
		r.ids = append(r.ids, id)
	}
}

func (e *env) inbox(id store.SessionID) []store.InboxEntry {
	var page store.InboxPage
	_ = e.st.View(context.Background(), func(tx store.ReadTx) (err error) {
		page, err = tx.ReplayInbox(id, nil, nil, 64, 1<<20)
		return
	})
	return page.Entries
}

func notification(withPush bool) *commonv1.Notification {
	n := &commonv1.Notification{Payload: &commonv1.Payload{RawValue: []byte{9, 8, 7}}}
	if withPush {
		n.Push = &commonv1.Push{Title: "Update available", Body: "A new version is ready"}
	}
	return n
}

func TestBroadcastAllFansIntoInboxAndPush(t *testing.T) {
	e := newEnv(t, envOpt{})
	e.session(sid(1), nil, apnsReg("aa"))
	e.session(sid(2), nil, fcmReg("bb"))
	e.session(sid(3), nil) // no push registration: inbox only
	rec := &recNotifier{}
	resp, err := e.svc.Broadcast(rec).Broadcast(context.Background(), &broadcastv1.BroadcastRequest{
		Notification: notification(true), Target: &commonv1.BroadcastTarget{Kind: &commonv1.BroadcastTarget_All{All: &commonv1.BroadcastTarget_AllSessions{}}}})
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, "delivered", resp.Delivered, int64(3))
	e.idle()
	for _, s := range []byte{1, 2, 3} {
		in := e.inbox(sid(s))
		mustEqual(t, "inbox rows", len(in), 1)
		var ev commonv1.Event
		if err := proto.Unmarshal(in[0].Payload, &ev); err != nil {
			t.Fatal(err)
		}
		mustEqual(t, "room empty", len(ev.RoomId.GetRawValue()), 0)
		mustEqual(t, "payload", string(ev.Notification.Payload.RawValue), string([]byte{9, 8, 7}))
		mustEqual(t, "room empty (inbox)", len(in[0].Room), 0)
	}
	mustEqual(t, "apns pushes", len(e.sinks[BackendAPNS].Attempts()), 1)
	mustEqual(t, "fcm pushes", len(e.sinks[BackendFCM].Attempts()), 1)
	if got := e.sinks[BackendAPNS].Attempts()[0].Push; got.Title != "Update available" {
		t.Fatalf("push %v", got)
	}
	mustEqual(t, "live notifications", len(rec.ids), 3)
}

func TestBroadcastListTargetsOnlyListedAndNoPushWithoutNotificationPush(t *testing.T) {
	e := newEnv(t, envOpt{})
	e.session(sid(1), nil, apnsReg("aa"))
	e.session(sid(2), nil, apnsReg("bb"))
	resp, err := e.svc.Broadcast(nil).Broadcast(context.Background(), &broadcastv1.BroadcastRequest{
		Notification: notification(false), Target: &commonv1.BroadcastTarget{Kind: &commonv1.BroadcastTarget_Sessions{
			Sessions: &commonv1.BroadcastTarget_SessionList{SessionIds: []*commonv1.SessionId{{RawValue: sid(1)}, {RawValue: sid(1)}}}}}})
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, "delivered (deduped)", resp.Delivered, int64(1))
	e.idle()
	mustEqual(t, "inbox 1", len(e.inbox(sid(1))), 1)
	mustEqual(t, "inbox 2", len(e.inbox(sid(2))), 0)
	mustEqual(t, "pushes", len(e.sinks[BackendAPNS].Attempts()), 0)
}

func TestBroadcastRejectsUnknownSessionAndOversizeTargets(t *testing.T) {
	e := newEnv(t, envOpt{})
	e.session(sid(1), nil)
	b := e.svc.Broadcast(nil)
	ctx := context.Background()
	_, err := b.Broadcast(ctx, &broadcastv1.BroadcastRequest{Notification: notification(false), Target: &commonv1.BroadcastTarget{
		Kind: &commonv1.BroadcastTarget_Sessions{Sessions: &commonv1.BroadcastTarget_SessionList{
			SessionIds: []*commonv1.SessionId{{RawValue: sid(1)}, {RawValue: sid(99)}}}}}})
	mustEqual(t, "unknown session", status.Code(err), codes.NotFound)
	mustEqual(t, "atomic: nothing delivered", len(e.inbox(sid(1))), 0)
	many := make([]*commonv1.SessionId, 1025)
	for i := range many {
		many[i] = &commonv1.SessionId{RawValue: []byte{byte(i), byte(i >> 8), 1}}
	}
	_, err = b.Broadcast(ctx, &broadcastv1.BroadcastRequest{Notification: notification(false), Target: &commonv1.BroadcastTarget{
		Kind: &commonv1.BroadcastTarget_Sessions{Sessions: &commonv1.BroadcastTarget_SessionList{SessionIds: many}}}})
	mustEqual(t, "too many", status.Code(err), codes.InvalidArgument)
	resp, err := b.Broadcast(ctx, &broadcastv1.BroadcastRequest{Notification: notification(false)})
	if err != nil || resp.Delivered != 0 {
		t.Fatalf("empty target: %v %v", resp, err)
	}
}

func TestBroadcastAllPagesPastOnePage(t *testing.T) {
	e := newEnv(t, envOpt{noWrk: true})
	_ = e.st.InTx(context.Background(), func(tx store.Tx) error {
		for i := 0; i < 1500; i++ {
			if _, err := tx.AdmitSession(store.Session{ID: []byte{byte(i >> 8), byte(i), 5}, NextKeyMaterial: make([]byte, 32)}); err != nil {
				return err
			}
		}
		return nil
	})
	resp, err := e.svc.Broadcast(nil).Broadcast(context.Background(), &broadcastv1.BroadcastRequest{Notification: notification(false),
		Target: &commonv1.BroadcastTarget{Kind: &commonv1.BroadcastTarget_All{All: &commonv1.BroadcastTarget_AllSessions{}}}})
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, "delivered", resp.Delivered, int64(1500))
}

func TestOfflineDeliveryPolicyEnqueuesAndReturnsWake(t *testing.T) {
	e := newEnv(t, envOpt{})
	e.session(sid(1), nil, apnsReg("aa"))
	var wake func()
	id := make([]byte, 16)
	err := e.st.InTx(context.Background(), func(tx store.Tx) (err error) {
		wake, err = e.svc.OnOfflineDelivery(context.Background(), tx, OfflineDelivery{Sessions: []store.SessionID{sid(1)},
			DeliveryID: id, Push: &commonv1.Push{Title: "generic"}, Cause: "room"})
		return
	})
	if err != nil || wake == nil {
		t.Fatalf("wake nil=%v err=%v", wake == nil, err)
	}
	e.idle()
	mustEqual(t, "no send before commit wake", len(e.sinks[BackendAPNS].Attempts()), 0)
	wake()
	e.idle()
	mustEqual(t, "sent after wake", len(e.sinks[BackendAPNS].Attempts()), 1)
	// Replaying the same delivery in a fresh tx enqueues nothing new.
	_ = e.st.InTx(context.Background(), func(tx store.Tx) (err error) {
		wake, err = e.svc.OnOfflineDelivery(context.Background(), tx, OfflineDelivery{Sessions: []store.SessionID{sid(1)},
			DeliveryID: id, Push: &commonv1.Push{Title: "generic"}})
		return
	})
	if wake != nil {
		wake()
	}
	e.idle()
	mustEqual(t, "no resend", len(e.sinks[BackendAPNS].Attempts()), 1)
}
