package gateway_test

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
	"github.com/latenighthack/lockers/go/internal/gateway"
	"github.com/latenighthack/lockers/go/internal/push"
	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/session"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/memstore"
)

type recordingPush struct {
	mu    sync.Mutex
	got   []push.OfflineDelivery
	err   error
	woken int
}

func (p *recordingPush) OnOfflineDelivery(_ context.Context, _ store.Tx, d push.OfflineDelivery) (func(), error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.got = append(p.got, d)
	if p.err != nil {
		return nil, p.err
	}
	return func() { p.mu.Lock(); p.woken++; p.mu.Unlock() }, nil
}

type env struct {
	st   *memstore.Store
	svc  *gateway.Service
	push *recordingPush
}

func newEnv(t *testing.T, mutate ...func(*store.Config)) *env {
	t.Helper()
	cfg := store.DefaultConfig()
	for _, m := range mutate {
		m(&cfg)
	}
	e := &env{st: memstore.New(cfg), push: &recordingPush{}}
	hub := session.NewHub()
	acc := &gateway.Acceptor{Hub: hub}
	acc.SetPush(e.push)
	e.svc = &gateway.Service{Store: e.st, Acceptor: acc, Clock: sched.NewFakeClock(time.Unix(1_800_000_000, 0))}
	return e
}

func (e *env) admit(t *testing.T, ids ...[]byte) {
	t.Helper()
	if err := e.st.InTx(context.Background(), func(tx store.Tx) error {
		for _, id := range ids {
			if _, err := tx.AdmitSession(store.Session{ID: id, NextKeyMaterial: make([]byte, 32), AuthorizedPublicKey: []byte{2}}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func (e *env) inbox(t *testing.T, id []byte) int {
	t.Helper()
	var page store.InboxPage
	if err := e.st.View(context.Background(), func(tx store.ReadTx) error {
		var err error
		page, err = tx.ReplayInbox(id, nil, nil, 64, 0)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return len(page.Entries)
}

func sids(ids ...[]byte) []*commonv1.SessionId {
	out := make([]*commonv1.SessionId, len(ids))
	for i, id := range ids {
		out[i] = &commonv1.SessionId{RawValue: id}
	}
	return out
}

func event(id byte, payload []byte, push bool) *commonv1.Event {
	ev := &commonv1.Event{EventId: &commonv1.EventId{RawValue: []byte{id}}, RoomId: &commonv1.RoomId{RawValue: []byte{9}}, RoomSequence: int64(id)}
	ev.Notification = &commonv1.Notification{Payload: &commonv1.Payload{RawValue: payload}}
	if push {
		ev.Notification.Push = &commonv1.Push{Title: "t", Body: "b"}
	}
	return ev
}

func (e *env) post(t *testing.T, ev *commonv1.Event, ids ...[]byte) gateway.Result {
	t.Helper()
	r, err := e.svc.PostEvent(context.Background(), &sessionv1.PostEventRequest{SessionIds: sids(ids...), Event: ev})
	if err != nil {
		t.Fatal(err)
	}
	return r.Result
}

// GatewayAdmissionTest: an unknown recipient rejects the whole group before
// any row persists.
func TestUnknownRecipientRejectsGroup(t *testing.T) {
	e := newEnv(t)
	e.admit(t, []byte{1})
	if r := e.post(t, event(1, nil, false), []byte{1}, []byte{2}); r != gateway.ResultUnknownSession {
		t.Fatalf("got %v", r)
	}
	if e.inbox(t, []byte{1}) != 0 {
		t.Fatal("partial group persisted")
	}
}

// GatewayBoundaryTest: malformed groups are INVALID.
func TestMalformedGroupsInvalid(t *testing.T) {
	e := newEnv(t)
	e.admit(t, []byte{1})
	for name, ev := range map[string]*commonv1.Event{
		"nil event":    nil,
		"no event id":  {RoomId: &commonv1.RoomId{RawValue: []byte{9}}},
		"no room":      {EventId: &commonv1.EventId{RawValue: []byte{1}}},
		"negative seq": {EventId: &commonv1.EventId{RawValue: []byte{1}}, RoomId: &commonv1.RoomId{RawValue: []byte{9}}, RoomSequence: -1},
		"huge payload": event(1, make([]byte, 65*1024), false),
		"huge push body": {EventId: &commonv1.EventId{RawValue: []byte{1}}, RoomId: &commonv1.RoomId{RawValue: []byte{9}},
			Notification: &commonv1.Notification{Push: &commonv1.Push{Body: string(make([]byte, 64*1024))}}},
	} {
		if r := e.post(t, ev, []byte{1}); r != gateway.ResultInvalid {
			t.Fatalf("%s: %v", name, r)
		}
	}
	if r := e.post(t, event(1, nil, false), make([]byte, 0)); r != gateway.ResultInvalid {
		t.Fatalf("empty session id: %v", r)
	}
	ids := make([][]byte, gateway.MaxRecipients+1)
	for i := range ids {
		ids[i] = []byte{byte(i >> 8), byte(i)}
	}
	if r := e.post(t, event(1, nil, false), ids...); r != gateway.ResultInvalid {
		t.Fatalf("too many recipients: %v", r)
	}
}

// Identity reuse with different bytes is INVALID; with the same bytes it is
// an idempotent OK that never repeats the push.
func TestIdentityReuse(t *testing.T) {
	e := newEnv(t)
	e.admit(t, []byte{1})
	if r := e.post(t, event(1, []byte("a"), true), []byte{1}); r != gateway.ResultOK {
		t.Fatal(r)
	}
	if r := e.post(t, event(1, []byte("a"), true), []byte{1}); r != gateway.ResultOK {
		t.Fatalf("retry: %v", r)
	}
	if r := e.post(t, event(1, []byte("b"), true), []byte{1}); r != gateway.ResultInvalid {
		t.Fatalf("reuse: %v", r)
	}
	if e.inbox(t, []byte{1}) != 1 || len(e.push.got) != 1 {
		t.Fatalf("inbox %d pushes %d", e.inbox(t, []byte{1}), len(e.push.got))
	}
}

// InboxDeliveryReceiptTest: the push policy sees newly accepted recipients
// with their offline state; push failure never fails durable acceptance;
// events without a push notification never reach the policy.
func TestPushPolicyIndependentOfWrite(t *testing.T) {
	e := newEnv(t)
	e.admit(t, []byte{1}, []byte{2})
	e.push.err = errors.New("push backend down")
	if r := e.post(t, event(1, nil, true), []byte{1}, []byte{2}); r != gateway.ResultOK {
		t.Fatalf("got %v", r)
	}
	if len(e.push.got) != 1 {
		t.Fatalf("pushes %d", len(e.push.got))
	}
	d := e.push.got[0]
	if len(d.Sessions) != 2 || d.Push.GetTitle() != "t" || d.Cause != "room" ||
		!bytes.Equal(d.DeliveryID, gateway.DeliveryID([]byte{9}, []byte{1})) {
		t.Fatalf("delivery %+v", d)
	}
	if e.inbox(t, []byte{1}) != 1 || e.inbox(t, []byte{2}) != 1 {
		t.Fatal("push failure lost the inbox write")
	}
	if r := e.post(t, event(2, nil, false), []byte{1}); r != gateway.ResultOK || len(e.push.got) != 1 {
		t.Fatalf("silent event pushed: %v %d", r, len(e.push.got))
	}
	// A working policy's wake runs after commit.
	e.push.err = nil
	if r := e.post(t, event(3, nil, true), []byte{1}); r != gateway.ResultOK || e.push.woken != 1 {
		t.Fatalf("wake after commit: %v %d", r, e.push.woken)
	}
}

// InboxByteAdmissionTest: the per-session byte quota is RESOURCE_EXHAUSTED and
// atomic for the group.
func TestInboxByteQuota(t *testing.T) {
	e := newEnv(t, func(c *store.Config) { c.Limits.MaxInboxBytesPerSess = 40_000 })
	e.admit(t, []byte{1}, []byte{2})
	if r := e.post(t, event(1, make([]byte, 30_000), false), []byte{1}); r != gateway.ResultOK {
		t.Fatal(r)
	}
	if r := e.post(t, event(2, make([]byte, 30_000), false), []byte{2}, []byte{1}); r != gateway.ResultResourceExhausted {
		t.Fatalf("got %v", r)
	}
	if e.inbox(t, []byte{2}) != 0 {
		t.Fatal("group not atomic")
	}
}

// GatewayAdmissionTest: PostEvents bounds are checked before any group persists.
func TestPostEventsBounds(t *testing.T) {
	e := newEnv(t)
	e.admit(t, []byte{1})
	ctx := context.Background()
	group := func(id byte, payload int) *sessionv1.PostEventRequest {
		return &sessionv1.PostEventRequest{SessionIds: sids([]byte{1}), Event: event(id, make([]byte, payload), false)}
	}
	var groups []*sessionv1.PostEventRequest
	for i := 0; i <= gateway.MaxGroupsPerBatch; i++ {
		groups = append(groups, group(byte(i+1), 0))
	}
	if _, err := e.svc.PostEvents(ctx, &sessionv1.PostEventsRequest{Groups: groups}); status.Code(err) != codes.OutOfRange {
		t.Fatalf("groups: %v", err)
	}
	// Expansion: 64 groups × ~2×60KiB + 1024 ... stays under; build one that
	// exceeds via many recipients of a large event.
	var ids [][]byte
	for i := 0; i < 600; i++ {
		ids = append(ids, []byte{byte(i >> 8), byte(i), 7})
	}
	big := &sessionv1.PostEventRequest{SessionIds: sids(ids...), Event: event(100, make([]byte, 60*1024), false)}
	if _, err := e.svc.PostEvents(ctx, &sessionv1.PostEventsRequest{Groups: []*sessionv1.PostEventRequest{group(101, 0), big}}); status.Code(err) != codes.OutOfRange {
		t.Fatalf("expansion: %v", err)
	}
	if e.inbox(t, []byte{1}) != 0 {
		t.Fatal("a group persisted before the batch was admitted")
	}
	r, err := e.svc.PostEvents(ctx, &sessionv1.PostEventsRequest{Groups: groups[:3]})
	if err != nil || len(r.Results) != 3 || e.inbox(t, []byte{1}) != 3 {
		t.Fatalf("ok batch: %v %v", r, err)
	}
}

type movedRegistry struct{ session.NoopRegistry }

func (movedRegistry) RemoteSessions(_ context.Context, s []store.SessionID) ([]store.SessionID, error) {
	return s, nil
}

// A gateway that accepted durably but no longer hosts the stream answers
// RETRY_ROUTING so the sender re-resolves; the retry is deduplicated.
func TestRetryRoutingAfterMove(t *testing.T) {
	e := newEnv(t)
	e.admit(t, []byte{1})
	e.svc.Registry = movedRegistry{}
	if r := e.post(t, event(1, nil, false), []byte{1}); r != gateway.ResultRetryRouting {
		t.Fatalf("got %v", r)
	}
	if e.inbox(t, []byte{1}) != 1 {
		t.Fatal("not durable")
	}
}
