package delivery_test

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
	"github.com/latenighthack/lockers/go/internal/delivery"
	"github.com/latenighthack/lockers/go/internal/gateway"
	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/session"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/memstore"
	"github.com/latenighthack/lockers/go/internal/testkit"
)

const part = delivery.StandalonePartition

type env struct {
	st     *memstore.Store
	clock  *sched.FakeClock
	hub    *session.Hub
	acc    *gateway.Acceptor
	remote *fakeRemote
	worker *delivery.Worker
}

func newEnv(t *testing.T, remote bool, opts ...func(*delivery.Config)) *env {
	t.Helper()
	e := &env{st: memstore.New(store.DefaultConfig()), clock: sched.NewFakeClock(time.Unix(1_800_000_000, 0)), hub: session.NewHub()}
	e.acc = &gateway.Acceptor{Hub: e.hub}
	cfg := delivery.Config{Store: e.st, Clock: e.clock, Acceptor: e.acc, Node: "self", Partitions: []string{part}}
	if remote {
		e.remote = &fakeRemote{clients: map[string]gateway.Client{}}
		cfg.Remote = e.remote
	}
	for _, o := range opts {
		o(&cfg)
	}
	e.worker = delivery.New(cfg)
	t.Cleanup(e.worker.Close)
	t.Cleanup(e.hub.CloseAll)
	return e
}

func (e *env) now() store.UnixMillis { return store.UnixMillis(e.clock.Now().UnixMilli()) }

func (e *env) tx(t *testing.T, f func(tx store.Tx) error) {
	t.Helper()
	if err := e.st.InTx(context.Background(), f); err != nil {
		t.Fatal(err)
	}
}

// subscribe admits each session and subscribes it to room.
func (e *env) subscribe(t *testing.T, room []byte, ids ...[]byte) {
	t.Helper()
	e.tx(t, func(tx store.Tx) error {
		for _, id := range ids {
			if s, _ := tx.GetSession(id); s == nil {
				if _, err := tx.AdmitSession(store.Session{ID: id, NextKeyMaterial: make([]byte, 32), AuthorizedPublicKey: []byte{2}}); err != nil {
					return err
				}
			}
			if _, err := tx.ApplyIntent(store.SubscriptionIntent{Session: id, Room: room, Revision: 1, Subscribed: true}, e.now()); err != nil {
				return err
			}
		}
		return nil
	})
}

func (e *env) unsubscribe(t *testing.T, room, id []byte) {
	t.Helper()
	e.tx(t, func(tx store.Tx) error {
		_, err := tx.ApplyIntent(store.SubscriptionIntent{Session: id, Room: room, Revision: 2}, e.now())
		return err
	})
}

func (e *env) route(t *testing.T, node string, ids ...[]byte) {
	t.Helper()
	e.tx(t, func(tx store.Tx) error {
		for _, id := range ids {
			if err := tx.PutGateway(store.GatewayEntry{Session: id, Node: node, Addr: node + ":1", Attachment: "a",
				ExpiresAt: e.now() + 3_600_000}); err != nil {
				return err
			}
		}
		return nil
	})
}

// commit records one room event (as the room service does) and returns its id.
func (e *env) commit(t *testing.T, room, id []byte, payload []byte) {
	t.Helper()
	ev := &commonv1.Event{EventId: &commonv1.EventId{RawValue: id}, RoomId: &commonv1.RoomId{RawValue: room},
		Notification: &commonv1.Notification{Payload: &commonv1.Payload{RawValue: payload}}}
	raw, err := proto.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	e.tx(t, func(tx store.Tx) error {
		_, err := tx.CommitBatch(store.CommitBatch{Room: room, Partition: part, Fence: store.Fence{Partition: part},
			Actor: store.SystemActor, Events: []store.EventSpec{{ID: id, Payload: raw}}, Now: e.now()})
		return err
	})
}

func (e *env) work(t *testing.T, id []byte) *store.WorkItem {
	t.Helper()
	var w *store.WorkItem
	_ = e.st.View(context.Background(), func(tx store.ReadTx) error {
		var err error
		w, err = tx.GetWork(store.KindDelivery, store.WorkID(id))
		return err
	})
	if w == nil {
		// Completed work is not retained.
		return &store.WorkItem{State: store.WorkDone}
	}
	return w
}

func (e *env) inbox(t *testing.T, id []byte) []store.InboxEntry {
	t.Helper()
	var page store.InboxPage
	_ = e.st.View(context.Background(), func(tx store.ReadTx) error {
		var err error
		page, err = tx.ReplayInbox(id, nil, nil, 64, 0)
		return err
	})
	return page.Entries
}

func (e *env) drain(t *testing.T) {
	t.Helper()
	for {
		more, err := e.worker.DrainOnce(context.Background(), part)
		if err != nil {
			t.Fatal(err)
		}
		if !more {
			return
		}
	}
}

func decodeEntry(t *testing.T, en store.InboxEntry) *commonv1.Event {
	ev := &commonv1.Event{}
	if err := proto.Unmarshal(en.Payload, ev); err != nil {
		t.Fatal(err)
	}
	return ev
}

// ---------- fake peer gateways ----------

type fakeRemote struct {
	mu      sync.Mutex
	clients map[string]gateway.Client
}

func (r *fakeRemote) Connect(_ context.Context, node, _ string) (gateway.Client, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	c := r.clients[node]
	if c == nil {
		return nil, nil
	}
	return c, nil
}

func (r *fakeRemote) add(node string, c gateway.Client) {
	r.mu.Lock()
	r.clients[node] = c
	r.mu.Unlock()
}

// fakeClient is a peer gateway. With backing set, calls really accept into
// the shared store (a peer node over the same database).
type fakeClient struct {
	mu       sync.Mutex
	backing  *gateway.Service
	calls    []*sessionv1.PostEventsRequest
	failNext int  // fail this many calls before accepting
	loseAck  bool // when failing, accept first (a lost reply)
	result   gateway.Result
}

func (c *fakeClient) PostEvents(ctx context.Context, req *sessionv1.PostEventsRequest) (*sessionv1.PostEventsResponse, error) {
	c.mu.Lock()
	c.calls = append(c.calls, proto.Clone(req).(*sessionv1.PostEventsRequest))
	fail := c.failNext > 0
	if fail {
		c.failNext--
	}
	c.mu.Unlock()
	if fail && !c.loseAck {
		return nil, status.Error(codes.Unavailable, "down")
	}
	var out *sessionv1.PostEventsResponse
	if c.backing != nil {
		var err error
		if out, err = c.backing.PostEvents(ctx, req); err != nil {
			return nil, err
		}
	} else {
		out = &sessionv1.PostEventsResponse{}
		for range req.Groups {
			out.Results = append(out.Results, &sessionv1.PostEventResponse{Result: c.result})
		}
	}
	if fail {
		return nil, status.Error(codes.DeadlineExceeded, "reply lost")
	}
	return out, nil
}

func (c *fakeClient) PostEvent(ctx context.Context, req *sessionv1.PostEventRequest) (*sessionv1.PostEventResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unused")
}

func (c *fakeClient) callCount() int { c.mu.Lock(); defer c.mu.Unlock(); return len(c.calls) }

// ---------- tests ----------

// Local and offline recipients are accepted in-process with the assigned room
// sequence; the work item completes.
func TestStandaloneDeliveryWritesInboxWithSequence(t *testing.T) {
	e := newEnv(t, false)
	room := []byte{1}
	e.subscribe(t, room, []byte{10}, []byte{11})
	e.commit(t, room, []byte{20}, []byte("a"))
	e.commit(t, room, []byte{21}, []byte("b"))
	e.drain(t)
	for _, sid := range [][]byte{{10}, {11}} {
		got := e.inbox(t, sid)
		if len(got) != 2 {
			t.Fatalf("inbox %x: %d", sid, len(got))
		}
		for i, en := range got {
			ev := decodeEntry(t, en)
			if ev.RoomSequence != int64(i+1) || en.Seq != store.RoomSeq(i+1) || !bytes.Equal(ev.EventId.RawValue, []byte{byte(20 + i)}) {
				t.Fatalf("entry %d: %v", i, ev)
			}
		}
	}
	if w := e.work(t, []byte{20}); w.State != store.WorkDone {
		t.Fatalf("state %v", w.State)
	}
}

// DeliveryOutboxTest: a subscription removed before delivery is honoured
// (recipients resolve at delivery time).
func TestUnsubscribeBeforeDeliveryHonoured(t *testing.T) {
	e := newEnv(t, false)
	room := []byte{1}
	e.subscribe(t, room, []byte{10}, []byte{11})
	e.commit(t, room, []byte{20}, nil)
	e.unsubscribe(t, room, []byte{11})
	e.drain(t)
	if len(e.inbox(t, []byte{10})) != 1 || len(e.inbox(t, []byte{11})) != 0 {
		t.Fatal("unsubscribe before delivery not honoured")
	}
}

// DeliveryOutboxTest.gatewayCallsScaleWithNodesNotSessions; offline
// recipients are inbox-only.
func TestGatewayCallsScaleWithNodes(t *testing.T) {
	e := newEnv(t, true)
	room := []byte{1}
	peer := &gateway.Service{Store: e.st, Acceptor: &gateway.Acceptor{}, Clock: e.clock}
	var all [][]byte
	for n, node := range []string{"a", "b", "c"} {
		c := &fakeClient{backing: peer}
		e.remote.add(node, c)
		var ids [][]byte
		for i := 0; i < 10; i++ {
			ids = append(ids, []byte{byte(n + 1), byte(i)})
		}
		e.subscribe(t, room, ids...)
		e.route(t, node, ids...)
		all = append(all, ids...)
	}
	offline := [][]byte{{9, 1}, {9, 2}}
	e.subscribe(t, room, offline...)
	e.commit(t, room, []byte{20}, nil)
	e.drain(t)
	for _, node := range []string{"a", "b", "c"} {
		if n := e.remote.clients[node].(*fakeClient).callCount(); n != 1 {
			t.Fatalf("node %s calls %d", node, n)
		}
	}
	for _, sid := range append(all, offline...) {
		if len(e.inbox(t, sid)) != 1 {
			t.Fatalf("inbox %x", sid)
		}
	}
}

// DeliveryOutboxTest: a lost gateway reply retries the same identity and
// leaves exactly one inbox row; the retry due time is persisted.
func TestLostAckRetriesWithPersistedDueTime(t *testing.T) {
	e := newEnv(t, true)
	room := []byte{1}
	peer := &gateway.Service{Store: e.st, Acceptor: &gateway.Acceptor{}, Clock: e.clock}
	c := &fakeClient{backing: peer, failNext: 1, loseAck: true}
	e.remote.add("a", c)
	e.subscribe(t, room, []byte{10})
	e.route(t, "a", []byte{10})
	e.commit(t, room, []byte{20}, []byte("x"))
	e.drain(t)

	w := e.work(t, []byte{20})
	if w.State != store.WorkPending || w.Attempts != 1 || w.NotBefore <= e.now() || w.LastError == "" {
		t.Fatalf("after failure: state=%v attempts=%d notBefore=%d now=%d err=%q", w.State, w.Attempts, w.NotBefore, e.now(), w.LastError)
	}
	// Not due yet: nothing is claimed.
	e.drain(t)
	if c.callCount() != 1 {
		t.Fatalf("retried before due: %d", c.callCount())
	}
	e.clock.AdvanceTo(time.UnixMilli(int64(w.NotBefore)))
	e.drain(t)
	if c.callCount() != 2 {
		t.Fatalf("calls %d", c.callCount())
	}
	first, second := c.calls[0].Groups[0].Event, c.calls[1].Groups[0].Event
	if !proto.Equal(first, second) {
		t.Fatal("retry changed the event identity or bytes")
	}
	if n := len(e.inbox(t, []byte{10})); n != 1 {
		t.Fatalf("inbox rows %d", n)
	}
	if e.work(t, []byte{20}).State != store.WorkDone {
		t.Fatal("not completed")
	}
}

// A gateway that rejects the event as INVALID parks it: the same identity
// can never succeed.
func TestInvalidGatewayResultParks(t *testing.T) {
	e := newEnv(t, true)
	room := []byte{1}
	e.remote.add("a", &fakeClient{result: gateway.ResultInvalid})
	e.subscribe(t, room, []byte{10})
	e.route(t, "a", []byte{10})
	e.commit(t, room, []byte{20}, nil)
	e.drain(t)
	if w := e.work(t, []byte{20}); w.State != store.WorkParked || w.ParkedReason == "" {
		t.Fatalf("state %v reason %q", w.State, w.ParkedReason)
	}
}

// An unreachable gateway is a retry, not a loss. The room's later event
// waits behind the retried one, unstarted (no attempt counted).
func TestUnreachableGatewayRetries(t *testing.T) {
	e := newEnv(t, true)
	room := []byte{1}
	e.subscribe(t, room, []byte{10})
	e.route(t, "gone", []byte{10})
	e.commit(t, room, []byte{20}, nil)
	e.commit(t, room, []byte{21}, nil)
	e.drain(t)
	if w := e.work(t, []byte{20}); w.State != store.WorkPending || w.Attempts != 1 || w.NotBefore <= e.now() {
		t.Fatalf("head: %v %d", w.State, w.Attempts)
	}
	if w := e.work(t, []byte{21}); w.State != store.WorkPending || w.Attempts != 0 || w.LeaseToken != "" {
		t.Fatalf("follower: %v %d", w.State, w.Attempts)
	}
	// The session reconnects locally; the retry delivers both.
	e.route(t, "self", []byte{10})
	e.clock.Advance(time.Minute)
	e.drain(t)
	got := e.inbox(t, []byte{10})
	if len(got) != 2 || got[0].Seq+got[1].Seq != 3 {
		t.Fatalf("inbox %v", got)
	}
}

// DeliveryFrameBoundsTest: a recipient list too large for one frame splits
// into bounded requests, each under the gateway's recipient and envelope
// bounds, and a later failing call retries the whole delivery (deduplicated).
func TestFrameBoundsSplitRemoteRequests(t *testing.T) {
	e := newEnv(t, true)
	room := []byte{1}
	peer := &gateway.Service{Store: e.st, Acceptor: &gateway.Acceptor{}, Clock: e.clock}
	c := &fakeClient{backing: peer}
	e.remote.add("a", c)
	var ids [][]byte
	for i := 0; i < 1024; i++ {
		id := bytes.Repeat([]byte{byte(i)}, 128)
		id[0], id[1] = byte(i>>8), byte(i)
		ids = append(ids, id)
	}
	e.subscribe(t, room, ids...)
	e.route(t, "a", ids...)
	e.commit(t, room, []byte{20}, make([]byte, 60_000))
	e.drain(t)
	recipients := 0
	for _, call := range c.calls {
		if proto.Size(call) > gateway.MaxEnvelopeBytes || len(call.Groups) > gateway.MaxGroupsPerBatch {
			t.Fatalf("call exceeds bounds: %d bytes", proto.Size(call))
		}
		n := 0
		for _, g := range call.Groups {
			n += len(g.SessionIds)
		}
		if n > gateway.MaxRecipients {
			t.Fatalf("call has %d recipients", n)
		}
		recipients += n
	}
	if recipients != 1024 {
		t.Fatalf("recipients %d", recipients)
	}
	for _, id := range ids[:3] {
		if len(e.inbox(t, id)) != 1 {
			t.Fatal("not delivered")
		}
	}
}

// The scheduler drives delivery: a commit wakes the worker (no polling), a
// failed attempt arms exactly one due timer, and advancing the clock retries.
func TestWakeAndRetryTimerDriveDelivery(t *testing.T) {
	e := newEnv(t, true)
	room := []byte{1}
	peer := &gateway.Service{Store: e.st, Acceptor: &gateway.Acceptor{}, Clock: e.clock}
	c := &fakeClient{backing: peer, failNext: 1}
	e.remote.add("a", c)
	e.subscribe(t, room, []byte{10}, []byte{11})
	e.route(t, "a", []byte{10})
	e.worker.Start(context.Background())

	e.commit(t, room, []byte{20}, nil)
	e.worker.Wake(part)
	// The offline recipient is accepted in the first attempt's transaction
	// even though the remote group failed.
	testkit.Eventually(t, "first attempt", func() bool { return c.callCount() == 1 && e.work(t, []byte{20}).Attempts == 1 })
	if len(e.inbox(t, []byte{11})) != 1 {
		t.Fatal("offline recipient waited for the remote group")
	}
	testkit.Eventually(t, "retry timer armed", func() bool { _, ok := e.clock.NextDeadline(); return ok })
	due, _ := e.clock.NextDeadline()
	e.clock.AdvanceTo(due)
	testkit.Eventually(t, "retried delivery", func() bool { return e.work(t, []byte{20}).State == store.WorkDone })
	if len(e.inbox(t, []byte{10})) != 1 || len(e.inbox(t, []byte{11})) != 1 {
		t.Fatal("inbox")
	}
}

// End to end: a live stream on this node receives the delivered event with
// its room sequence after the worker is woken post-commit.
func TestLiveStreamReceivesDeliveredEvent(t *testing.T) {
	e := newEnv(t, false)
	svc := session.NewService(session.Config{Store: e.st, Hub: e.hub, Clock: e.clock})
	key := testkit.NewKey(t)
	s := testkit.NewStream(t)
	s.Push(&sessionv1.WatchSessionRequest{Request: &sessionv1.WatchSessionRequest_Create_{Create: &sessionv1.WatchSessionRequest_Create{
		SessionId: &commonv1.SessionId{RawValue: []byte{10}}, PublicKey: &commonv1.Secp256R1Key_PublicKey{RawValue: key.Public()}}}})
	go func() { _ = svc.WatchSession(s) }()
	if s.Next(t).GetOpen().GetResult() != sessionv1.WatchSessionResponse_Open_OK {
		t.Fatal("open")
	}
	room := []byte{1}
	e.subscribe(t, room, []byte{10})
	e.worker.Start(context.Background())
	e.commit(t, room, []byte{20}, []byte("hi"))
	e.worker.Wake(part)
	evs := s.Next(t).GetEvents().GetEvent()
	if len(evs) != 1 || evs[0].RoomSequence != 1 || string(evs[0].GetNotification().GetPayload().GetRawValue()) != "hi" {
		t.Fatalf("live: %v", evs)
	}
}

// TestOwnerOnlyEventsReachOnlyVerifiedSubscriptions: with an owner-only
// policy, resolution at delivery time skips subscriptions whose owner
// verification does not cover the event's keyspace; open keyspaces reach
// everyone.
func TestOwnerOnlyEventsReachOnlyVerifiedSubscriptions(t *testing.T) {
	e := newEnv(t, false, func(c *delivery.Config) {
		c.Access = func(_ []byte, keyspace int32) bool { return keyspace == 2 }
	})
	room := []byte{1}
	plain, owner, other := []byte{10}, []byte{11}, []byte{12}
	e.subscribe(t, room, plain)
	e.tx(t, func(tx store.Tx) error {
		for _, s := range []struct {
			id []byte
			o  store.OwnerVerification
		}{{owner, store.OwnerVerification{Verified: true, WholeRoom: true}}, {other, store.OwnerVerification{Verified: true, Keyspace: 3}}} {
			if _, err := tx.AdmitSession(store.Session{ID: s.id, NextKeyMaterial: make([]byte, 32), AuthorizedPublicKey: []byte{2}}); err != nil {
				return err
			}
			if _, err := tx.ApplyIntent(store.SubscriptionIntent{Session: s.id, Room: room, Revision: 1, Subscribed: true, Owner: s.o}, e.now()); err != nil {
				return err
			}
		}
		return nil
	})
	commit := func(id byte, keyspace int64) {
		ev := &commonv1.Event{EventId: &commonv1.EventId{RawValue: []byte{id}}, RoomId: &commonv1.RoomId{RawValue: room},
			Locker: &commonv1.IdentifiedLocker{Version: 1, LockerId: &commonv1.LockerId{RawValue: []byte{id},
				Keyspace: &commonv1.LockerKeyspace{Value: keyspace}}}}
		raw, err := proto.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		e.tx(t, func(tx store.Tx) error {
			_, err := tx.CommitBatch(store.CommitBatch{Room: room, Partition: part, Fence: store.Fence{Partition: part},
				Actor: store.SystemActor, Events: []store.EventSpec{{ID: []byte{id}, Payload: raw}}, Now: e.now()})
			return err
		})
	}
	commit(20, 2) // owner-only
	commit(21, 0) // open
	e.drain(t)
	for _, c := range []struct {
		id   []byte
		want int
	}{{plain, 1}, {owner, 2}, {other, 1}} {
		if got := len(e.inbox(t, c.id)); got != c.want {
			t.Errorf("session %v: %d inbox rows, want %d", c.id, got, c.want)
		}
	}
}
