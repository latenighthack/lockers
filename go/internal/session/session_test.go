package session_test

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	broadcastv1 "github.com/latenighthack/lockers/go/gen/broadcast/v1"
	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
	"github.com/latenighthack/lockers/go/internal/gateway"
	"github.com/latenighthack/lockers/go/internal/push"
	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/session"
	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/memstore"
	"github.com/latenighthack/lockers/go/internal/testkit"
)

type fixture struct {
	st    *memstore.Store
	clock *sched.FakeClock
	svc   *session.Service
	gw    *gateway.Service
	hub   *session.Hub
}

func newFixture(t *testing.T, mutate ...func(*store.Config, *session.Config)) *fixture {
	t.Helper()
	cfg := store.DefaultConfig()
	scfg := session.Config{}
	for _, m := range mutate {
		m(&cfg, &scfg)
	}
	f := &fixture{st: memstore.New(cfg), clock: sched.NewFakeClock(time.Now()), hub: session.NewHub()}
	scfg.Store, scfg.Clock, scfg.Hub, scfg.Limits = f.st, f.clock, f.hub, cfg.Limits
	f.svc = session.NewService(scfg)
	f.gw = &gateway.Service{Store: f.st, Acceptor: &gateway.Acceptor{Hub: f.hub}, Clock: f.clock}
	t.Cleanup(f.hub.CloseAll)
	return f
}

func sid(b ...byte) *commonv1.SessionId { return &commonv1.SessionId{RawValue: b} }

func createReq(id *commonv1.SessionId, key []byte) *sessionv1.WatchSessionRequest {
	return &sessionv1.WatchSessionRequest{Request: &sessionv1.WatchSessionRequest_Create_{Create: &sessionv1.WatchSessionRequest_Create{
		SessionId: id, PublicKey: &commonv1.Secp256R1Key_PublicKey{RawValue: key}}}}
}

func openReq(id *commonv1.SessionId, sig []byte) *sessionv1.WatchSessionRequest {
	return &sessionv1.WatchSessionRequest{Request: &sessionv1.WatchSessionRequest_Open_{Open: &sessionv1.WatchSessionRequest_Open{
		SessionId: id, SequenceKeySignature: &commonv1.Signature{Signature: sig}}}}
}

func pingReq() *sessionv1.WatchSessionRequest {
	return &sessionv1.WatchSessionRequest{Request: &sessionv1.WatchSessionRequest_Ping_{Ping: &sessionv1.WatchSessionRequest_Ping{}}}
}

func ackReq(evs ...*commonv1.Event) *sessionv1.WatchSessionRequest {
	var acks []*sessionv1.EventAck
	for _, e := range evs {
		acks = append(acks, &sessionv1.EventAck{RoomId: e.RoomId, EventId: e.EventId})
	}
	return &sessionv1.WatchSessionRequest{Request: &sessionv1.WatchSessionRequest_Ack_{Ack: &sessionv1.WatchSessionRequest_Ack{Acks: acks}}}
}

// watch starts WatchSession with first and returns the stream and its result.
func (f *fixture) watch(t *testing.T, first *sessionv1.WatchSessionRequest) (*testkit.Stream, chan error) {
	t.Helper()
	s := testkit.NewStream(t)
	s.Push(first)
	done := make(chan error, 1)
	go func() { done <- f.svc.WatchSession(s) }()
	return s, done
}

func waitDone(t *testing.T, done chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("stream did not end")
		return nil
	}
}

func openOf(t *testing.T, m *sessionv1.WatchSessionResponse) *sessionv1.WatchSessionResponse_Open {
	t.Helper()
	o := m.GetOpen()
	if o == nil {
		t.Fatalf("want open, got %v", m)
	}
	return o
}

// create opens a new session and returns its live stream and the open result.
func (f *fixture) create(t *testing.T, id *commonv1.SessionId, key testkit.Key) (*testkit.Stream, chan error, *sessionv1.WatchSessionResponse_Open) {
	t.Helper()
	s, done := f.watch(t, createReq(id, key.Public()))
	o := openOf(t, s.Next(t))
	if o.Result != sessionv1.WatchSessionResponse_Open_OK || len(o.NextSequenceKey) != 32 {
		t.Fatalf("create: %v", o)
	}
	return s, done, o
}

func (f *fixture) session(t *testing.T, id []byte) *store.Session {
	t.Helper()
	var s *store.Session
	if err := f.st.View(context.Background(), func(tx store.ReadTx) error {
		var err error
		s, err = tx.GetSession(id)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return s
}

func (f *fixture) inbox(t *testing.T, id []byte) []store.InboxEntry {
	t.Helper()
	var out []store.InboxEntry
	var after *store.InboxCursor
	for {
		var page store.InboxPage
		if err := f.st.View(context.Background(), func(tx store.ReadTx) error {
			var err error
			page, err = tx.ReplayInbox(id, after, nil, 64, 0)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		out = append(out, page.Entries...)
		if page.Next == nil {
			return out
		}
		after = page.Next
	}
}

func event(room []byte, id []byte, seq int64, payload []byte) *commonv1.Event {
	ev := &commonv1.Event{RoomId: &commonv1.RoomId{RawValue: room}, EventId: &commonv1.EventId{RawValue: id}, RoomSequence: seq}
	if payload != nil {
		ev.Notification = &commonv1.Notification{Payload: &commonv1.Payload{RawValue: payload}}
	}
	return ev
}

func (f *fixture) post(t *testing.T, ev *commonv1.Event, ids ...*commonv1.SessionId) sessionv1.PostEventResponse_Result {
	t.Helper()
	r, err := f.gw.PostEvent(context.Background(), &sessionv1.PostEventRequest{SessionIds: ids, Event: ev})
	if err != nil {
		t.Fatal(err)
	}
	return r.Result
}

func (f *fixture) seedSession(t *testing.T, id []byte, next, key []byte) {
	t.Helper()
	if err := f.st.InTx(context.Background(), func(tx store.Tx) error {
		_, err := tx.AdmitSession(store.Session{ID: id, NextKeyMaterial: next, AuthorizedPublicKey: key})
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// SessionHeartbeatTest: ping emits pong after the initial open snapshot.
func TestPingAfterOpen(t *testing.T) {
	f := newFixture(t)
	s, _, _ := f.create(t, sid(11), testkit.NewKey(t))
	s.Push(pingReq())
	if s.Next(t).GetPong() == nil {
		t.Fatal("want pong")
	}
}

// Open rotates the sequence key; a stale signature is rejected with the
// current challenge (recovery contract) and the right one is accepted.
func TestOpenRotatesSequenceKey(t *testing.T) {
	f := newFixture(t)
	key := testkit.NewKey(t)
	s, done, created := f.create(t, sid(1), key)
	s.Disconnect()
	waitDone(t, done)

	s2, done2 := f.watch(t, openReq(sid(1), key.SignChallenge([]byte{1}, created.NextSequenceKey)))
	o := openOf(t, s2.Next(t))
	if o.Result != sessionv1.WatchSessionResponse_Open_OK || bytes.Equal(o.NextSequenceKey, created.NextSequenceKey) {
		t.Fatalf("open: %v", o)
	}
	s2.Disconnect()
	waitDone(t, done2)

	// Replaying the old signature fails and returns the current challenge.
	s3, done3 := f.watch(t, openReq(sid(1), key.SignChallenge([]byte{1}, created.NextSequenceKey)))
	o3 := openOf(t, s3.Next(t))
	if o3.Result != sessionv1.WatchSessionResponse_Open_INVALID_SEQUENCE || !bytes.Equal(o3.NextSequenceKey, o.NextSequenceKey) {
		t.Fatalf("stale open: %v", o3)
	}
	if err := waitDone(t, done3); err != nil {
		t.Fatal(err)
	}
	// Desynced client recovers by signing the returned challenge.
	s4, _ := f.watch(t, openReq(sid(1), key.SignChallenge([]byte{1}, o3.NextSequenceKey)))
	if r := openOf(t, s4.Next(t)).Result; r != sessionv1.WatchSessionResponse_Open_OK {
		t.Fatalf("recovered open: %v", r)
	}
	// A wrong key never opens.
	s5, _ := f.watch(t, openReq(sid(1), testkit.NewKey(t).SignChallenge([]byte{1}, o3.NextSequenceKey)))
	if r := openOf(t, s5.Next(t)).Result; r != sessionv1.WatchSessionResponse_Open_INVALID_SEQUENCE {
		t.Fatalf("wrong key: %v", r)
	}
}

// The Open challenge is signed under watch_challenge_version 1: a signature
// over the raw material (Kotlin server / pre-negotiation connectors), one bound
// to another session id, or the high-S twin of a valid one is rejected with the
// current challenge and leaves it unrotated; the prefixed low-S one opens.
func TestOpenRequiresPrefixedLowSChallenge(t *testing.T) {
	f := newFixture(t)
	key := testkit.NewKey(t)
	s, done, created := f.create(t, sid(3), key)
	s.Disconnect()
	waitDone(t, done)
	material := created.NextSequenceKey
	for name, sig := range map[string][]byte{
		"raw":           key.Sign(material),
		"other session": key.SignChallenge([]byte{4}, material),
		"high-S":        key.SignHighS(signing.WatchChallengeContext([]byte{3}, material)),
	} {
		rs, rdone := f.watch(t, openReq(sid(3), sig))
		o := openOf(t, rs.Next(t))
		if o.Result != sessionv1.WatchSessionResponse_Open_INVALID_SEQUENCE || !bytes.Equal(o.NextSequenceKey, material) {
			t.Fatalf("%s: %v", name, o)
		}
		if err := waitDone(t, rdone); err != nil {
			t.Fatal(err)
		}
		if got := f.session(t, []byte{3}).NextKeyMaterial; !bytes.Equal(got, material) {
			t.Fatalf("%s: a rejected open must not rotate the challenge", name)
		}
	}
	ok, _ := f.watch(t, openReq(sid(3), key.SignChallenge([]byte{3}, material)))
	if r := openOf(t, ok.Next(t)).Result; r != sessionv1.WatchSessionResponse_Open_OK {
		t.Fatalf("prefixed open: %v", r)
	}
}

// SessionBoundaryValidationTest.malformedSessionKeyAndIdentityAreRejectedBeforePersistence.
func TestMalformedCreateRejectedBeforePersistence(t *testing.T) {
	f := newFixture(t)
	bad := append([]byte{3}, bytes.Repeat([]byte{0xff}, 32)...)
	for _, key := range [][]byte{{}, make([]byte, 33), bad} {
		s, done := f.watch(t, createReq(sid(1), key))
		if r := openOf(t, s.Next(t)).Result; r != sessionv1.WatchSessionResponse_Open_INVALID_PUBLIC_KEY {
			t.Fatalf("key %x: %v", key, r)
		}
		waitDone(t, done)
		if f.session(t, []byte{1}) != nil {
			t.Fatal("persisted")
		}
	}
	key := testkit.NewKey(t).Public()
	for _, raw := range [][]byte{{}, make([]byte, 129)} {
		s, _ := f.watch(t, createReq(sid(raw...), key))
		if r := openOf(t, s.Next(t)).Result; r != sessionv1.WatchSessionResponse_Open_INVALID_SESSION_ID {
			t.Fatalf("id %d: %v", len(raw), r)
		}
	}
	// First frame neither open nor create.
	s, _ := f.watch(t, pingReq())
	if r := openOf(t, s.Next(t)).Result; r != sessionv1.WatchSessionResponse_Open_INVALID_REQUEST {
		t.Fatalf("ping first: %v", r)
	}
}

// SessionBoundaryValidationTest.corruptStoredSessionKeyProducesAnExplicitOpenFailure.
func TestCorruptStoredKey(t *testing.T) {
	f := newFixture(t)
	f.seedSession(t, []byte{7}, make([]byte, 32), []byte{})
	s, _ := f.watch(t, openReq(sid(7), make([]byte, 64)))
	if r := openOf(t, s.Next(t)).Result; r != sessionv1.WatchSessionResponse_Open_INVALID_PUBLIC_KEY {
		t.Fatalf("got %v", r)
	}
}

// SessionFrameBoundaryTest.oversizedFirstFrameDoesNotReserveASession.
func TestOversizedFirstFrame(t *testing.T) {
	f := newFixture(t)
	req := createReq(sid(1), testkit.NewKey(t).Public())
	unknown := bytes.Repeat([]byte{0x98, 6, 1}, 3000)
	req.ProtoReflect().SetUnknown(unknown)
	s, _ := f.watch(t, req)
	if r := openOf(t, s.Next(t)).Result; r != sessionv1.WatchSessionResponse_Open_INVALID_REQUEST {
		t.Fatalf("got %v", r)
	}
	if f.session(t, []byte{1}) != nil {
		t.Fatal("persisted")
	}
}

// SessionFrameBoundaryTest.oversizedAckIsRejectedBeforeErasingInboxData.
func TestOversizedAckRejected(t *testing.T) {
	f := newFixture(t)
	key := testkit.NewKey(t)
	s, done, _ := f.create(t, sid(1), key)
	ev := event([]byte{2}, []byte{3}, 0, nil)
	if r := f.post(t, ev, sid(1)); r != gateway.ResultOK {
		t.Fatal(r)
	}
	s.Next(t) // live event
	evs := make([]*commonv1.Event, 257)
	for i := range evs {
		evs[i] = ev
	}
	s.Push(ackReq(evs...))
	err := waitDone(t, done)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("want INVALID_ARGUMENT, got %v", err)
	}
	if n := len(f.inbox(t, []byte{1})); n != 1 {
		t.Fatalf("inbox %d", n)
	}
}

type remoteOwner struct{}

func (remoteOwner) Resolve(context.Context, store.SessionID) (session.Owner, error) {
	return session.Owner{Address: "10.0.0.2:8080", Epoch: 7}, nil
}

// Session-open rejection on a non-owner happens before sequence-key rotation.
func TestNonOwnerRejectsBeforeRotation(t *testing.T) {
	f := newFixture(t, func(_ *store.Config, c *session.Config) { c.Ownership = remoteOwner{} })
	key := testkit.NewKey(t)
	f.seedSession(t, []byte{1}, bytes.Repeat([]byte{9}, 32), key.Public())
	s, _ := f.watch(t, openReq(sid(1), key.SignChallenge([]byte{1}, bytes.Repeat([]byte{9}, 32))))
	o := openOf(t, s.Next(t))
	if o.Result != sessionv1.WatchSessionResponse_Open_EPOCH_STALE || o.Redirect.GetOwnerAddress() != "10.0.0.2:8080" || o.Redirect.GetEpoch() != 7 {
		t.Fatalf("got %v", o)
	}
	if got := f.session(t, []byte{1}).NextKeyMaterial; !bytes.Equal(got, bytes.Repeat([]byte{9}, 32)) {
		t.Fatal("challenge rotated on a non-owner")
	}
}

// InboxReplayPagingTest: replay is bounded, ordered, finite and excludes other sessions.
func TestReplayPagingAndOrder(t *testing.T) {
	f := newFixture(t)
	key := testkit.NewKey(t)
	s, done, o := f.create(t, sid(1, 0xff), key)
	f.create(t, sid(2, 0), testkit.NewKey(t))
	s.Disconnect()
	waitDone(t, done)
	room := []byte{9}
	for seq := 150; seq >= 1; seq-- {
		ev := event(room, []byte{byte(seq >> 8), byte(seq)}, int64(seq), nil)
		if r := f.post(t, ev, sid(1, 0xff)); r != gateway.ResultOK {
			t.Fatal(r)
		}
	}
	f.post(t, event(room, []byte{9, 0}, 900, nil), sid(2, 0))

	s2, _ := f.watch(t, openReq(sid(1, 0xff), key.SignChallenge([]byte{1, 0xff}, o.NextSequenceKey)))
	first := openOf(t, s2.Next(t))
	got := []int64{}
	for _, e := range first.QueuedEvents {
		got = append(got, e.RoomSequence)
	}
	pages := 1
	for len(got) < 150 {
		m := s2.Next(t)
		pages++
		evs := m.GetEvents().GetEvent()
		if len(evs) == 0 || len(evs) > 64 {
			t.Fatalf("page size %d", len(evs))
		}
		for _, e := range evs {
			got = append(got, e.RoomSequence)
		}
	}
	if pages != 3 {
		t.Fatalf("pages %d", pages)
	}
	for i, seq := range got {
		if seq != int64(i+1) {
			t.Fatalf("order at %d: %d", i, seq)
		}
	}
	s2.None(t, 50*time.Millisecond)
}

// InboxReplayPagingTest.replayAlsoSplitsEncodedBytesBelowTransportEnvelope.
func TestReplaySplitsByEnvelopeBytes(t *testing.T) {
	f := newFixture(t)
	key := testkit.NewKey(t)
	s, done, o := f.create(t, sid(7), key)
	s.Disconnect()
	waitDone(t, done)
	for n := 1; n <= 12; n++ {
		// Like the Kotlin test, write below the gateway's notification bound.
		ev := event([]byte{9}, []byte{byte(n)}, 0, make([]byte, 1<<20))
		payload, _ := gateway.Encode(ev)
		if err := f.st.InTx(context.Background(), func(tx store.Tx) error {
			_, err := tx.AcceptInboxBatch([]store.InboxItem{{Session: []byte{7}, Event: []byte{byte(n)}, Room: []byte{9}, Payload: payload}}, 1)
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	s2, _ := f.watch(t, openReq(sid(7), key.SignChallenge([]byte{7}, o.NextSequenceKey)))
	first := openOf(t, s2.Next(t))
	frames := [][]*commonv1.Event{first.QueuedEvents}
	count := len(first.QueuedEvents)
	for count < 12 {
		evs := s2.Next(t).GetEvents().GetEvent()
		frames = append(frames, evs)
		count += len(evs)
	}
	if len(frames) != 2 {
		t.Fatalf("frames %d", len(frames))
	}
	for _, fr := range frames {
		size := 0
		for _, e := range fr {
			size += proto.Size(e)
		}
		if size >= session.MaxEnvelopeBytes-1024 {
			t.Fatalf("frame %d bytes", size)
		}
	}
}

// Disconnect and resume: unacknowledged events are replayed on reopen, acked
// ones are not, and newer events arrive live.
func TestDisconnectResumeReplaysUnacked(t *testing.T) {
	f := newFixture(t)
	key := testkit.NewKey(t)
	s, done, o := f.create(t, sid(4), key)
	a, b := event([]byte{9}, []byte{1}, 1, []byte{1}), event([]byte{9}, []byte{2}, 2, []byte{2})
	f.post(t, a, sid(4))
	f.post(t, b, sid(4))
	// Live frames may batch events that arrive together.
	var got []*commonv1.Event
	for len(got) < 2 {
		got = append(got, s.Next(t).GetEvents().GetEvent()...)
	}
	if len(got) != 2 || !proto.Equal(got[0], a) || !proto.Equal(got[1], b) {
		t.Fatalf("live: %v", got)
	}
	s.Push(ackReq(a))
	if c := s.Next(t).GetAck().GetConfirmedAcks(); len(c) != 1 || !bytes.Equal(c[0].EventId.RawValue, []byte{1}) {
		t.Fatalf("ack: %v", c)
	}
	s.Disconnect()
	waitDone(t, done)

	s2, _ := f.watch(t, openReq(sid(4), key.SignChallenge([]byte{4}, o.NextSequenceKey)))
	o2 := openOf(t, s2.Next(t))
	if len(o2.QueuedEvents) != 1 || !proto.Equal(o2.QueuedEvents[0], b) {
		t.Fatalf("replayed: %v", o2.QueuedEvents)
	}
	c := event([]byte{9}, []byte{3}, 3, nil)
	f.post(t, c, sid(4))
	if got := s2.Next(t).GetEvents().GetEvent(); len(got) != 1 || !proto.Equal(got[0], c) {
		t.Fatalf("live c: %v", got)
	}
	// A retried delivery of an acknowledged event is a no-op.
	if r := f.post(t, a, sid(4)); r != gateway.ResultOK {
		t.Fatal(r)
	}
	s2.None(t, 50*time.Millisecond)
}

// InboxDeliveryReceiptTest.oldUnacknowledgedDeliverySurvivesMoreThanOneThousandNewAcknowledgements.
func TestOldUnackedSurvivesManyAcks(t *testing.T) {
	f := newFixture(t, func(c *store.Config, _ *session.Config) { c.Limits.MaxInboxEventsPerSess = 2 })
	s, _, _ := f.create(t, sid(4), testkit.NewKey(t))
	old := event([]byte{9}, []byte{1}, 0, []byte{1})
	f.post(t, old, sid(4))
	if got := s.Next(t).GetEvents().GetEvent(); !proto.Equal(got[0], old) {
		t.Fatal(got)
	}
	for n := 0; n < 1030; n++ {
		next := event([]byte{9}, []byte{byte(n >> 8), byte(n), 0}, 0, []byte{1})
		if r := f.post(t, next, sid(4)); r != gateway.ResultOK {
			t.Fatalf("post %d: %v", n, r)
		}
		if got := s.Next(t).GetEvents().GetEvent(); !bytes.Equal(got[0].EventId.RawValue, next.EventId.RawValue) {
			t.Fatalf("event %d: %v", n, got)
		}
		s.Push(ackReq(next))
		if s.Next(t).GetAck() == nil {
			t.Fatal("want ack")
		}
	}
	if n := len(f.inbox(t, []byte{4})); n != 1 {
		t.Fatalf("inbox %d", n)
	}
	if r := f.post(t, old, sid(4)); r != gateway.ResultOK {
		t.Fatal(r)
	}
	s.None(t, 100*time.Millisecond)
}

// InboxDeliveryReceiptTest.retryAtNewGatewayWakesPendingInboxWithoutRepeatingDelivery.
func TestRetryAtNewGatewayCatchesUpOnce(t *testing.T) {
	f := newFixture(t)
	s, _, _ := f.create(t, sid(3), testkit.NewKey(t))
	ev := event([]byte{9}, []byte{11}, 0, []byte{5})
	// Accepted durably while the stream was routed elsewhere: no live hand-off.
	other := &gateway.Service{Store: f.st, Acceptor: &gateway.Acceptor{Hub: session.NewHub()}, Clock: f.clock}
	if r, _ := other.PostEvent(context.Background(), &sessionv1.PostEventRequest{SessionIds: []*commonv1.SessionId{sid(3)}, Event: ev}); r.Result != gateway.ResultOK {
		t.Fatal(r)
	}
	s.None(t, 30*time.Millisecond)
	// Retried at the stream's gateway: duplicate, but pending and undelivered.
	f.post(t, ev, sid(3))
	if got := s.Next(t).GetEvents().GetEvent(); len(got) != 1 || !proto.Equal(got[0], ev) {
		t.Fatalf("catch-up: %v", got)
	}
	f.post(t, ev, sid(3))
	s.None(t, 50*time.Millisecond)
	s.Push(ackReq(ev))
	s.Next(t)
	f.post(t, ev, sid(3))
	s.None(t, 50*time.Millisecond)
}

// A newer stream for the same session closes the older one.
func TestNewerStreamSupersedesOlder(t *testing.T) {
	f := newFixture(t)
	key := testkit.NewKey(t)
	_, done, o := f.create(t, sid(5), key)
	s2, _ := f.watch(t, openReq(sid(5), key.SignChallenge([]byte{5}, o.NextSequenceKey)))
	if openOf(t, s2.Next(t)).Result != sessionv1.WatchSessionResponse_Open_OK {
		t.Fatal("open")
	}
	if err := waitDone(t, done); err != nil {
		t.Fatalf("old stream: %v", err)
	}
	ev := event([]byte{9}, []byte{1}, 0, nil)
	f.post(t, ev, sid(5))
	if got := s2.Next(t).GetEvents().GetEvent(); len(got) != 1 {
		t.Fatal(got)
	}
}

// A frame other than ping/ack after open closes the stream normally.
func TestSecondOpenFrameCloses(t *testing.T) {
	f := newFixture(t)
	s, done, _ := f.create(t, sid(6), testkit.NewKey(t))
	s.Push(createReq(sid(6), testkit.NewKey(t).Public()))
	if err := waitDone(t, done); err != nil {
		t.Fatal(err)
	}
}

// SessionAdmissionFailure: capacity and namespace exhaustion map to explicit results.
func TestCreateAdmissionLimits(t *testing.T) {
	f := newFixture(t, func(c *store.Config, _ *session.Config) {
		c.Limits.MaxSessions = 1
		c.Limits.MaxReservedSessionIDs = 2
	})
	f.create(t, sid(1), testkit.NewKey(t))
	s, _ := f.watch(t, createReq(sid(2), testkit.NewKey(t).Public()))
	if r := openOf(t, s.Next(t)).Result; r != sessionv1.WatchSessionResponse_Open_RESOURCE_EXHAUSTED {
		t.Fatalf("got %v", r)
	}
	s, _ = f.watch(t, createReq(sid(1), testkit.NewKey(t).Public()))
	if r := openOf(t, s.Next(t)).Result; r != sessionv1.WatchSessionResponse_Open_SESSION_EXISTS {
		t.Fatalf("got %v", r)
	}
	if err := f.st.InTx(context.Background(), func(tx store.Tx) error { return tx.DestroySession([]byte{1}, 1) }); err != nil {
		t.Fatal(err)
	}
	f.create(t, sid(2), testkit.NewKey(t))
	s, _ = f.watch(t, createReq(sid(3), testkit.NewKey(t).Public()))
	if r := openOf(t, s.Next(t)).Result; r != sessionv1.WatchSessionResponse_Open_NAMESPACE_EXHAUSTED {
		t.Fatalf("got %v", r)
	}
}

func destroyReq(t *testing.T, f *fixture, id *commonv1.SessionId, key testkit.Key) *sessionv1.DestroySessionRequest {
	req := &sessionv1.DestroySessionRequest{SessionId: id}
	req.Proof = key.Proof(t, signing.OpDestroy, req, f.clock.Now().UnixMilli())
	return req
}

// SessionRevocationTest + committed-destroy-with-lost-reply recovery.
func TestDestroySession(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	key := testkit.NewKey(t)
	s, done, _ := f.create(t, sid(41), key)
	room := []byte{43}
	if err := f.st.InTx(ctx, func(tx store.Tx) error {
		_, err := tx.ApplyIntent(store.SubscriptionIntent{Session: []byte{41}, Room: room, Revision: 1, Subscribed: true}, 1)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	f.post(t, event(room, []byte{44}, 0, []byte{45}), sid(41))
	s.Next(t)

	unsigned := &sessionv1.DestroySessionRequest{SessionId: sid(41)}
	if r, _ := f.svc.DestroySession(ctx, unsigned); r.Result == sessionv1.DestroySessionResponse_OK {
		t.Fatal("unsigned destroy accepted")
	}
	if f.session(t, []byte{41}) == nil {
		t.Fatal("unsigned destroy removed the session")
	}
	signed := destroyReq(t, f, sid(41), key)
	if r, err := f.svc.DestroySession(ctx, signed); err != nil || r.Result != sessionv1.DestroySessionResponse_OK {
		t.Fatalf("destroy: %v %v", r, err)
	}
	if err := waitDone(t, done); err != nil {
		t.Fatalf("stream after destroy: %v", err)
	}
	if f.session(t, []byte{41}) != nil || len(f.inbox(t, []byte{41})) != 0 {
		t.Fatal("authority or inbox survived")
	}
	_ = f.st.View(ctx, func(tx store.ReadTx) error {
		subs, _ := tx.ListSubscriptions([]byte{41})
		if len(subs) != 0 {
			t.Error("subscription survived")
		}
		return nil
	})
	// The consumed nonce stays rejected.
	if r, _ := f.svc.DestroySession(ctx, signed); r.Result == sessionv1.DestroySessionResponse_OK {
		t.Fatal("replayed proof accepted")
	}
	// A wrong key cannot confirm.
	if r, _ := f.svc.DestroySession(ctx, destroyReq(t, f, sid(41), testkit.NewKey(t))); r.Result == sessionv1.DestroySessionResponse_OK {
		t.Fatal("wrong key confirmed destruction")
	}
	// The retained key cannot authorize live operations.
	pr, err := session.DecodeProof(signing.OpDestroy, destroyReq(t, f, sid(41), key))
	if err != nil {
		t.Fatal(err)
	}
	pr.Operation = signing.OpSubscription
	_ = f.st.InTx(ctx, func(tx store.Tx) error {
		if ok, _ := session.AuthorizeProof(tx, pr, store.UnixMillis(f.clock.Now().UnixMilli())); ok {
			t.Error("retained key authorized a live operation")
		}
		return nil
	})
	// Committed destroy with a lost reply: a fresh proof confirms it.
	if r, _ := f.svc.DestroySession(ctx, destroyReq(t, f, sid(41), key)); r.Result != sessionv1.DestroySessionResponse_OK {
		t.Fatalf("confirmation: %v", r)
	}
	// The identity is reserved forever.
	s2, _ := f.watch(t, createReq(sid(41), key.Public()))
	if r := openOf(t, s2.Next(t)).Result; r != sessionv1.WatchSessionResponse_Open_SESSION_EXISTS {
		t.Fatalf("recreate: %v", r)
	}
	// Deliveries to the destroyed session are an accepted discard.
	if r := f.post(t, event(room, []byte{46}, 0, nil), sid(41)); r != gateway.ResultOK {
		t.Fatalf("post to revoked: %v", r)
	}
	if len(f.inbox(t, []byte{41})) != 0 {
		t.Fatal("revoked inbox written")
	}
}

// Stale proofs (outside the freshness window) are rejected.
func TestDestroyProofWindow(t *testing.T) {
	f := newFixture(t)
	key := testkit.NewKey(t)
	f.create(t, sid(9), key)
	req := &sessionv1.DestroySessionRequest{SessionId: sid(9)}
	req.Proof = key.Proof(t, signing.OpDestroy, req, f.clock.Now().Add(-61*time.Second).UnixMilli())
	if r, _ := f.svc.DestroySession(context.Background(), req); r.Result == sessionv1.DestroySessionResponse_OK {
		t.Fatal("stale proof accepted")
	}
	req.Proof = key.Proof(t, signing.OpDestroy, &sessionv1.DestroySessionRequest{SessionId: sid(9)}, f.clock.Now().Add(6*time.Second).UnixMilli())
	if r, _ := f.svc.DestroySession(context.Background(), req); r.Result == sessionv1.DestroySessionResponse_OK {
		t.Fatal("future proof accepted")
	}
}

// SessionProofQuotaTest: outstanding proof capacity is RESOURCE_EXHAUSTED after verification.
func TestProofCapacity(t *testing.T) {
	f := newFixture(t, func(c *store.Config, _ *session.Config) { c.Limits.MaxProofsPerSession = 1 })
	ctx := context.Background()
	key := testkit.NewKey(t)
	f.create(t, sid(8), key)
	// Independent proofs, each with a fresh nonce.
	mk := func() signing.ProofRequest {
		p, err := session.DecodeProof(signing.OpDestroy, destroyReq(t, f, sid(8), key))
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	now := store.UnixMillis(f.clock.Now().UnixMilli())
	for i, want := range []error{nil, session.ErrProofCapacity} {
		p := mk()
		err := f.st.InTx(ctx, func(tx store.Tx) error {
			ok, err := session.AuthorizeProof(tx, p, now)
			if err == nil && !ok {
				return fmt.Errorf("proof %d rejected", i)
			}
			return err
		})
		if err != want {
			t.Fatalf("proof %d: %v", i, err)
		}
	}
}

// Broadcast (push agent) writes an Event with an empty room into the inbox
// and announces it through the acceptor's InboxNotifier: the live stream
// receives it from the durable inbox, can acknowledge it, and an offline
// session replays it on open.
func TestBroadcastInboxRowsReachLiveAndReplay(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	live, _, _ := f.create(t, sid(1), testkit.NewKey(t))
	offKey := testkit.NewKey(t)
	off, offDone, offOpen := f.create(t, sid(2), offKey)
	off.Disconnect()
	waitDone(t, offDone)

	svc, err := push.New(f.st, push.Config{WorkerDisabled: true, Clock: f.clock})
	if err != nil {
		t.Fatal(err)
	}
	acc := &gateway.Acceptor{Hub: f.hub}
	note := &commonv1.Notification{Payload: &commonv1.Payload{RawValue: []byte("all hands")}}
	if _, err := svc.Broadcast(acc).Broadcast(ctx, &broadcastv1.BroadcastRequest{Notification: note,
		Target: &commonv1.BroadcastTarget{Kind: &commonv1.BroadcastTarget_Sessions{Sessions: &commonv1.BroadcastTarget_SessionList{
			SessionIds: []*commonv1.SessionId{sid(1), sid(2)}}}}}); err != nil {
		t.Fatal(err)
	}
	evs := live.Next(t).GetEvents().GetEvent()
	if len(evs) != 1 || !proto.Equal(evs[0].Notification, note) || len(evs[0].GetRoomId().GetRawValue()) != 0 {
		t.Fatalf("live broadcast: %v", evs)
	}
	live.Push(ackReq(evs[0]))
	if c := live.Next(t).GetAck().GetConfirmedAcks(); len(c) != 1 {
		t.Fatalf("ack: %v", c)
	}
	if n := len(f.inbox(t, []byte{1})); n != 0 {
		t.Fatalf("acked broadcast still pending: %d", n)
	}
	s2, _ := f.watch(t, openReq(sid(2), offKey.SignChallenge([]byte{2}, offOpen.NextSequenceKey)))
	if q := openOf(t, s2.Next(t)).QueuedEvents; len(q) != 1 || !proto.Equal(q[0].Notification, note) {
		t.Fatalf("replayed broadcast: %v", q)
	}
}

// A burst far larger than the in-flight window reaches a slow live stream
// without ever exceeding the window, in order and exactly once; the rest
// waits in the durable inbox and flows as acks arrive.
func TestBurstToSlowStreamIsWindowed(t *testing.T) {
	const total = 5000
	f := newFixture(t)
	win := session.DefaultInFlight
	s, _, _ := f.create(t, sid(7), testkit.NewKey(t))
	room := []byte{9}
	for seq := 1; seq <= total; seq++ {
		ev := event(room, []byte{byte(seq >> 8), byte(seq)}, int64(seq), []byte("payload"))
		if r := f.post(t, ev, sid(7)); r != gateway.ResultOK {
			t.Fatalf("post %d: %v", seq, r)
		}
	}

	var unacked []*commonv1.Event // received, not yet acked, in order
	var frames []int              // unacked events remaining per frame, oldest first
	received, acked := 0, 0
	next := int64(1)
	maxFrames, maxEvents := 0, 0
	deadline := time.Now().Add(30 * time.Second)
	for acked < total {
		if time.Now().After(deadline) {
			t.Fatalf("stalled: received %d acked %d", received, acked)
		}
		// Read whatever the server has sent, without acking (a slow consumer).
	drain:
		for {
			select {
			case m := <-s.Out:
				if m.GetAck() != nil {
					continue
				}
				evs := m.GetEvents().GetEvent()
				if len(evs) == 0 {
					t.Fatalf("unexpected frame %v", m)
				}
				for _, e := range evs {
					if e.RoomSequence != next {
						t.Fatalf("out of order or duplicate: got %d want %d", e.RoomSequence, next)
					}
					next++
				}
				unacked = append(unacked, evs...)
				frames = append(frames, len(evs))
				received += len(evs)
			case <-time.After(10 * time.Millisecond):
				break drain
			}
		}
		maxFrames = max(maxFrames, len(frames))
		maxEvents = max(maxEvents, len(unacked))
		if len(frames) > win.Frames || len(unacked) > win.Events {
			t.Fatalf("window exceeded: %d frames, %d events", len(frames), len(unacked))
		}
		if len(unacked) == 0 {
			continue // the refill after the last ack is still in flight
		}
		// Ack one small batch, as a slow consumer would.
		n := min(len(unacked), 64)
		s.Push(ackReq(unacked[:n]...))
		unacked = unacked[n:]
		acked += n
		for left := n; left > 0; {
			if frames[0] <= left {
				left -= frames[0]
				frames = frames[1:]
			} else {
				frames[0] -= left
				left = 0
			}
		}
	}
	if received != total {
		t.Fatalf("received %d", received)
	}
	t.Logf("max unacked frames %d events %d", maxFrames, maxEvents)
	// The final ack confirmation means every ack was applied.
	for done := false; !done; {
		done = s.Next(t).GetAck() != nil && len(s.Out) == 0
	}
	if n := len(f.inbox(t, []byte{7})); n != 0 {
		t.Fatalf("inbox %d", n)
	}
	s.None(t, 50*time.Millisecond)
}
