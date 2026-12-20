package testkit

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
	"github.com/latenighthack/lockers/go/internal/signing"
)

// This file is a minimal connector-like wire client over the ktbuf
// transports (HTTP unary calls, websocket streams), for tests that drive a
// host through its public handler or a lockersd process.

const apiPrefix = "/api/com.latenighthack.lockers."

// Call makes a unary ktbuf call (service like "room.v1.Room") and returns
// the grpc-status code ("0" = OK). resp is filled on success.
func Call(ctx context.Context, base, service, method string, req, resp proto.Message) (string, error) {
	body, err := proto.Marshal(req)
	if err != nil {
		return "", err
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, base+apiPrefix+service+"/"+method, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	res, err := http.DefaultClient.Do(r)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		return "", err
	}
	st := res.Header.Get("Grpc-Status")
	if st == "0" && resp != nil {
		if err := proto.Unmarshal(b, resp); err != nil {
			return st, err
		}
	}
	return st, nil
}

// CallHeaders is Call with extra request headers (admin and peer tokens for
// the privileged handler). It returns the grpc-status and grpc-message.
func CallHeaders(ctx context.Context, base, service, method string, hdr map[string]string, req, resp proto.Message) (status, message string, err error) {
	body, err := proto.Marshal(req)
	if err != nil {
		return "", "", err
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, base+apiPrefix+service+"/"+method, bytes.NewReader(body))
	if err != nil {
		return "", "", err
	}
	for k, v := range hdr {
		r.Header.Set(k, v)
	}
	res, err := http.DefaultClient.Do(r)
	if err != nil {
		return "", "", err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		return "", "", err
	}
	status, message = res.Header.Get("Grpc-Status"), res.Header.Get("Grpc-Message")
	if status == "0" && resp != nil {
		if err := proto.Unmarshal(b, resp); err != nil {
			return status, message, err
		}
	}
	return status, message, nil
}

// WireSession is a client session identity: id, key and the sequence key the
// server expects the next Open to sign.
type WireSession struct {
	ID      []byte
	Key     Key
	NextSeq []byte
}

// NewWireSession returns a fresh identity (not yet created on a server).
func NewWireSession(t testing.TB) *WireSession {
	id := make([]byte, 16)
	_, _ = rand.Read(id)
	return &WireSession{ID: id, Key: NewKey(t)}
}

// SessionID is the wire identity.
func (s *WireSession) SessionID() *commonv1.SessionId { return &commonv1.SessionId{RawValue: s.ID} }

// Watch is an open WatchSession stream. A background reader pumps frames
// (a read deadline would close a coder/websocket connection).
type Watch struct {
	conn *websocket.Conn
	ctx  context.Context
	stop context.CancelFunc
	in   chan *sessionv1.WatchSessionResponse
	err  error // set before in is closed
	// Queued are the events replayed in the Open reply.
	Queued []*commonv1.Event
}

func dialWatch(ctx context.Context, base string) (*websocket.Conn, error) {
	u := "ws" + strings.TrimPrefix(base, "http") + apiPrefix + "session.v1.Session/WatchSession"
	conn, _, err := websocket.Dial(ctx, u, &websocket.DialOptions{Subprotocols: []string{"ktbuf.stream.v1"}})
	if err != nil {
		return nil, err
	}
	conn.SetReadLimit(64 << 20)
	return conn, nil
}

// Create creates the session on base and keeps the stream open.
func (s *WireSession) Create(ctx context.Context, base string) (*Watch, error) {
	return s.watch(ctx, base, &sessionv1.WatchSessionRequest{Request: &sessionv1.WatchSessionRequest_Create_{Create: &sessionv1.WatchSessionRequest_Create{
		SessionId: s.SessionID(), PublicKey: &commonv1.Secp256R1Key_PublicKey{RawValue: s.Key.Public()}}}})
}

// Open reopens the existing session (signing the current sequence key).
func (s *WireSession) Open(ctx context.Context, base string) (*Watch, error) {
	return s.watch(ctx, base, &sessionv1.WatchSessionRequest{Request: &sessionv1.WatchSessionRequest_Open_{Open: &sessionv1.WatchSessionRequest_Open{
		SessionId: s.SessionID(), SequenceKeySignature: &commonv1.Signature{Signature: s.Key.SignChallenge(s.ID, s.NextSeq)}}}})
}

func (s *WireSession) watch(ctx context.Context, base string, first *sessionv1.WatchSessionRequest) (*Watch, error) {
	sctx, stop := context.WithCancel(context.Background())
	conn, err := dialWatch(ctx, base)
	if err != nil {
		stop()
		return nil, err
	}
	w := &Watch{conn: conn, ctx: sctx, stop: stop, in: make(chan *sessionv1.WatchSessionResponse, 256)}
	go w.pump()
	if err := w.send(ctx, first); err != nil {
		w.Close()
		return nil, err
	}
	m, err := w.next(ctx)
	if err != nil {
		w.Close()
		return nil, err
	}
	o := m.GetOpen()
	if o == nil || o.Result != sessionv1.WatchSessionResponse_Open_OK {
		w.Close()
		return nil, fmt.Errorf("testkit: open failed: %v", m)
	}
	s.NextSeq = o.NextSequenceKey
	w.Queued = o.QueuedEvents
	return w, nil
}

func (w *Watch) send(ctx context.Context, m *sessionv1.WatchSessionRequest) error {
	b, err := proto.Marshal(m)
	if err != nil {
		return err
	}
	return w.conn.Write(ctx, websocket.MessageBinary, b)
}

func (w *Watch) pump() {
	defer close(w.in)
	for {
		kind, b, err := w.conn.Read(w.ctx)
		if err != nil {
			w.err = err
			return
		}
		if kind != websocket.MessageBinary {
			continue
		}
		m := &sessionv1.WatchSessionResponse{}
		if err := proto.Unmarshal(b, m); err != nil {
			w.err = err
			return
		}
		w.in <- m
	}
}

// next returns the next frame, or ctx's error.
func (w *Watch) next(ctx context.Context) (*sessionv1.WatchSessionResponse, error) {
	select {
	case m, ok := <-w.in:
		if !ok {
			return nil, fmt.Errorf("testkit: stream ended: %w", w.err)
		}
		return m, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Events waits up to d for the next Events frame (nil on timeout). Pongs
// and ack confirmations are skipped.
func (w *Watch) Events(d time.Duration) ([]*commonv1.Event, error) {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	for {
		m, err := w.next(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil, nil
			}
			return nil, err
		}
		if ev := m.GetEvents(); ev != nil {
			return ev.Event, nil
		}
	}
}

// Ack acknowledges events.
func (w *Watch) Ack(ctx context.Context, evs ...*commonv1.Event) error {
	var acks []*sessionv1.EventAck
	for _, e := range evs {
		acks = append(acks, &sessionv1.EventAck{RoomId: e.RoomId, EventId: e.EventId})
	}
	return w.send(ctx, &sessionv1.WatchSessionRequest{Request: &sessionv1.WatchSessionRequest_Ack_{Ack: &sessionv1.WatchSessionRequest_Ack{Acks: acks}}})
}

// AckWait acknowledges events and waits up to d for the server's ack
// confirmation (other frames received meanwhile are dropped).
func (w *Watch) AckWait(d time.Duration, evs ...*commonv1.Event) error {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	if err := w.Ack(ctx, evs...); err != nil {
		return err
	}
	for {
		m, err := w.next(ctx)
		if err != nil {
			return err
		}
		if m.GetAck() != nil {
			return nil
		}
	}
}

// Close drops the connection (the session stays; it goes offline).
func (w *Watch) Close() {
	w.stop()
	_ = w.conn.CloseNow()
}

// Subscribe subscribes the session to room through SubscribeAndSnapshot
// (intent revision rev, proof issued at now) and returns the reply.
func (s *WireSession) Subscribe(t testing.TB, ctx context.Context, base string, room []byte, rev int64, now time.Time) (*roomv1.SubscribeAndSnapshotResponse, error) {
	req := &roomv1.SubscribeAndSnapshotRequest{RoomId: &commonv1.RoomId{RawValue: room}, SessionId: s.SessionID(), IntentRevision: rev}
	req.Proof = s.Key.Proof(t, signing.OpSnapshot, req, now.UnixMilli())
	resp := &roomv1.SubscribeAndSnapshotResponse{}
	st, err := Call(ctx, base, "room.v1.Room", "SubscribeAndSnapshot", req, resp)
	if err != nil {
		return nil, err
	}
	if st != "0" {
		return nil, fmt.Errorf("testkit: SubscribeAndSnapshot grpc-status %s", st)
	}
	return resp, nil
}

// OpenLocker is an unlocked locker carrying payload.
func OpenLocker(payload []byte) *commonv1.Locker {
	return &commonv1.Locker{Open: &commonv1.Locker_OpenLocker{EncodedPayload: payload}}
}

// PostLocker writes one open locker (no lock) with PostLockerChanges.
func PostLocker(ctx context.Context, base string, room, locker []byte, parent int64, payload []byte, op []byte,
	notification *commonv1.Notification) (*roomv1.PostLockerChangesResponse, error) {
	req := &roomv1.PostLockerChangesRequest{RoomId: &commonv1.RoomId{RawValue: room}, WriteRequestId: op,
		Changes: []*roomv1.PostLockerChangeRequest{{LockerId: &commonv1.LockerId{RawValue: locker}, Locker: OpenLocker(payload),
			ParentVersion: parent, Notification: notification}}}
	resp := &roomv1.PostLockerChangesResponse{}
	st, err := Call(ctx, base, "room.v1.Room", "PostLockerChanges", req, resp)
	if err != nil {
		return nil, err
	}
	if st != "0" {
		return nil, fmt.Errorf("testkit: PostLockerChanges grpc-status %s", st)
	}
	return resp, nil
}

// RegisterPush registers an FCM push credential (token) for the session at
// credential revision rev.
func (s *WireSession) RegisterPush(t testing.TB, ctx context.Context, base, token string, rev int64, now time.Time) error {
	req := &pushv1.RegisterSessionRequest{SessionId: s.SessionID(), CredentialRevision: rev,
		Registration: &pushv1.PushRegistration{Backend: &pushv1.PushRegistration_Fcm{Fcm: &pushv1.FcmRegistration{RegistrationToken: token}}}}
	req.Proof = s.Key.Proof(t, signing.OpRegisterPush, req, now.UnixMilli())
	resp := &pushv1.RegisterSessionResponse{}
	st, err := Call(ctx, base, "push.v1.Push", "RegisterSession", req, resp)
	if err != nil {
		return err
	}
	if st != "0" || resp.Result != pushv1.RegisterSessionResponse_OK {
		return fmt.Errorf("testkit: RegisterSession grpc-status %s result %v", st, resp.Result)
	}
	return nil
}
