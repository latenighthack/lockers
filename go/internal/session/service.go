package session

import (
	"sync/atomic"

	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"github.com/latenighthack/lockers/go/internal/access"
	"io"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/store"
)

// Service implements sessionv1.SessionServer.
type Service struct {
	sessionv1.UnimplementedSessionServer
	cfg    Config
	access atomic.Pointer[access.Policy]
}

var _ sessionv1.SessionServer = (*Service)(nil)

// NewService builds the session service.
func NewService(cfg Config) *Service {
	cfg.defaults()
	return &Service{cfg: cfg}
}

// Hub returns the live-stream registry.
func (s *Service) Hub() *Hub { return s.cfg.Hub }

type openResult = sessionv1.WatchSessionResponse_Open_Result

const (
	openOK                 = sessionv1.WatchSessionResponse_Open_OK
	openSessionExists      = sessionv1.WatchSessionResponse_Open_SESSION_EXISTS
	openInvalidSessionID   = sessionv1.WatchSessionResponse_Open_INVALID_SESSION_ID
	openInvalidPublicKey   = sessionv1.WatchSessionResponse_Open_INVALID_PUBLIC_KEY
	openUnknownSession     = sessionv1.WatchSessionResponse_Open_UNKNOWN_SESSION
	openInvalidSequence    = sessionv1.WatchSessionResponse_Open_INVALID_SEQUENCE
	openEpochStale         = sessionv1.WatchSessionResponse_Open_EPOCH_STALE
	openResourceExhausted  = sessionv1.WatchSessionResponse_Open_RESOURCE_EXHAUSTED
	openInvalidRequest     = sessionv1.WatchSessionResponse_Open_INVALID_REQUEST
	openNamespaceExhausted = sessionv1.WatchSessionResponse_Open_NAMESPACE_EXHAUSTED
	openUnknownError       = sessionv1.WatchSessionResponse_Open_UNKNOWN_ERROR
)

func (s *Service) countOpen(kind string, r openResult) {
	s.cfg.Metrics.Inc("lockers.session."+kind, "result", r.String())
}

// ---------- DestroySession ----------

// DestroySession ports AuthorizedSessionServer.destroySession +
// SessionServiceImpl.destroySession. The proof is verified and consumed, and
// the identity destroyed, in one transaction. A destroyed session's retained
// key accepts a fresh destroy proof, so a client whose first reply was lost
// can confirm the committed destruction.
func (s *Service) DestroySession(ctx context.Context, req *sessionv1.DestroySessionRequest) (*sessionv1.DestroySessionResponse, error) {
	rejected := &sessionv1.DestroySessionResponse{Result: sessionv1.DestroySessionResponse_INVALID_SEQUENCE}
	preq, err := DecodeProof(signing.OpDestroy, req)
	if err != nil {
		s.cfg.Metrics.Inc("lockers.session.destroy", "result", "INVALID_SEQUENCE")
		return rejected, nil
	}
	now := NowMillis(s.cfg.Clock)
	var sid store.SessionID
	accepted := false
	err = s.cfg.Store.InTx(ctx, func(tx store.Tx) error {
		accepted = false
		ok, err := AuthorizeProof(tx, preq, now)
		if err != nil || !ok {
			return err
		}
		raw := req.GetSessionId().GetRawValue()
		if !signing.ValidIdentity(raw) {
			return nil
		}
		sid = store.SessionID(raw)
		if err := tx.DestroySession(sid, now); err != nil {
			return err
		}
		accepted = true
		return nil
	})
	if err != nil {
		if errors.Is(err, ErrProofCapacity) {
			return nil, err
		}
		s.cfg.Logger.Warn("session destroy failed", "error", err)
		return nil, status.Error(codes.Unavailable, "session destroy failed")
	}
	if !accepted {
		s.cfg.Metrics.Inc("lockers.session.destroy", "result", "INVALID_SEQUENCE")
		return rejected, nil
	}
	s.cfg.Hub.Close(sid)
	if s.cfg.OnDestroyed != nil {
		s.cfg.OnDestroyed(sid)
	}
	s.cfg.Metrics.Inc("lockers.session.destroy", "result", "OK")
	return &sessionv1.DestroySessionResponse{Result: sessionv1.DestroySessionResponse_OK}, nil
}

// ---------- WatchSession ----------

// WatchSession ports SessionServiceImpl.watchSession. The first frame must be
// Create or Open; a rejected first frame is answered with an Open result and
// the stream closes normally. Afterwards the stream replays the durable inbox
// in bounded pages (the first page rides on the Open response), then delivers
// live events, answers pings and applies acks. A later Create/Open/empty frame
// closes the stream. Destruction (local or, via the Hub, another node's) closes
// it too.
func (s *Service) WatchSession(stream sessionv1.Session_WatchSessionServer) error {
	ctx := stream.Context()
	first, err := stream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		return err
	}
	open := &sessionv1.WatchSessionResponse_Open{}
	var sid store.SessionID
	switch {
	case proto.Size(first) > MaxFirstFrameBytes:
		open.Result = openInvalidRequest
	case first.GetOpen() != nil:
		sid = s.handleOpen(ctx, open, first.GetOpen())
	case first.GetCreate() != nil:
		sid = s.handleCreate(ctx, open, first.GetCreate())
	default:
		// The proto default is OK; answering OK here made a client believe it
		// was connected to a stream that then closed.
		open.Result = openInvalidRequest
		s.cfg.Metrics.Inc("lockers.session.events.preopen")
	}
	if sid == nil {
		return sendOpen(stream, open)
	}

	l, err := s.attach(ctx, sid, open)
	if err != nil {
		return err
	}
	if l == nil {
		return sendOpen(stream, open) // INVALID_SEQUENCE: rotated or destroyed meanwhile
	}
	defer s.detach(l)

	w := &watch{s: s, stream: stream, l: l, sid: sid, delivered: map[string]struct{}{}, inflight: map[string]*inflightEvent{}}
	return w.run(ctx, open)
}

func sendOpen(stream sessionv1.Session_WatchSessionServer, open *sessionv1.WatchSessionResponse_Open) error {
	return stream.Send(&sessionv1.WatchSessionResponse{Response: &sessionv1.WatchSessionResponse_Open_{Open: open}})
}

// attach registers the stream, then confirms that the accepted challenge is
// still current (a later open may have rotated it, or destruction revoked the
// session). Registration happens under the hub's attach lock, which
// destruction's Close also takes, so a destruction either is seen here or
// closes the registered stream afterwards.
func (s *Service) attach(ctx context.Context, sid store.SessionID, open *sessionv1.WatchSessionResponse_Open) (*live, error) {
	hub := s.cfg.Hub
	hub.attach.Lock()
	var cur *store.Session
	err := s.cfg.Store.View(ctx, func(tx store.ReadTx) error {
		var err error
		cur, err = tx.GetSession(sid)
		return err
	})
	if err != nil {
		hub.attach.Unlock()
		return nil, status.Error(codes.Unavailable, "session attach failed")
	}
	if cur == nil || !bytes.Equal(cur.NextKeyMaterial, open.NextSequenceKey) {
		hub.attach.Unlock()
		open.Result = openInvalidSequence
		open.NextSequenceKey = nil
		if cur != nil {
			open.NextSequenceKey = cur.NextKeyMaterial
		}
		return nil, nil
	}
	l := hub.register(sid)
	hub.attach.Unlock()
	s.cfg.Metrics.Inc("lockers.session.streams.opened")
	if err := s.cfg.Registry.AttachBeforeSnapshot(ctx, sid); err != nil {
		s.detach(l)
		return nil, status.Error(codes.Unavailable, "session routing attachment failed")
	}
	return l, nil
}

func (s *Service) detach(l *live) {
	l.close()
	if s.cfg.Hub.unregister(l) {
		s.cfg.Registry.Detach(l.session)
	}
	s.cfg.Metrics.Inc("lockers.session.streams.closed")
}

func randomKey() []byte {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return b
}

// signatureOf converts a wire Signature, keeping its unknown fields in the
// encoded size the way ktbuf's toByteArray does.
func signatureOf(sig *commonv1.Signature) *signing.Signature {
	if sig == nil {
		return nil
	}
	wire, err := proto.Marshal(sig)
	if err != nil {
		return nil
	}
	parsed, err := signing.ParseSignature(wire)
	if err != nil {
		return nil
	}
	return parsed
}

func (s *Service) handleOpen(ctx context.Context, out *sessionv1.WatchSessionResponse_Open, open *sessionv1.WatchSessionRequest_Open) store.SessionID {
	sig := signatureOf(open.GetSequenceKeySignature())
	if sig == nil || proto.Size(open) > MaxEnvelopeBytes || !signing.OpenSignatureShape(sig) {
		out.Result = openInvalidSequence
		s.countOpen("opens", out.Result)
		return nil
	}
	raw := open.GetSessionId().GetRawValue()
	if open.GetSessionId() == nil || !signing.ValidIdentity(raw) {
		out.Result = openInvalidSessionID
		s.countOpen("opens", out.Result)
		return nil
	}
	sid := store.SessionID(raw)
	var session *store.Session
	if err := s.cfg.Store.View(ctx, func(tx store.ReadTx) error {
		var err error
		session, err = tx.GetSession(sid)
		return err
	}); err != nil {
		out.Result = openUnknownError
		s.cfg.Logger.Warn("session open failed unexpectedly", "error", err)
		s.countOpen("opens", out.Result)
		return nil
	}
	if session == nil {
		out.Result = openUnknownSession
		s.countOpen("opens", out.Result)
		return nil
	}
	// Ownership is resolved before the sequence key rotates: a non-owner
	// rejects with a redirect and leaves the challenge untouched.
	owner, err := s.cfg.Ownership.Resolve(ctx, sid)
	if err != nil {
		out.Result = openUnknownError
		s.countOpen("opens", out.Result)
		return nil
	}
	if !owner.Local {
		out.Result = openEpochStale
		out.Redirect = &commonv1.ShardRedirect{OwnerAddress: owner.Address, Epoch: owner.Epoch}
		s.countOpen("opens", out.Result)
		return nil
	}
	if !signing.ValidPublicKey(session.AuthorizedPublicKey) {
		out.Result = openInvalidPublicKey
		s.countOpen("opens", out.Result)
		return nil
	}
	if !signing.VerifySequenceSignature(session.AuthorizedPublicKey, session.ID, session.NextKeyMaterial, sig) {
		// Recovery contract: hand back the material the client must sign; it
		// is useless without the session's private key.
		out.Result = openInvalidSequence
		out.NextSequenceKey = session.NextKeyMaterial
		s.countOpen("opens", out.Result)
		return nil
	}
	next := store.Session{ID: session.ID, NextKeyMaterial: randomKey(), AuthorizedPublicKey: session.AuthorizedPublicKey}
	var rotated bool
	var current []byte
	err = s.cfg.Store.InTx(ctx, func(tx store.Tx) error {
		var err error
		rotated, err = tx.RotateSession(*session, next)
		if err != nil || rotated {
			return err
		}
		cur, err := tx.GetSession(sid)
		current = nil
		if cur != nil {
			current = cur.NextKeyMaterial
		}
		return err
	})
	if err != nil {
		out.Result = openUnknownError
		s.cfg.Logger.Warn("session open failed unexpectedly", "error", err)
		s.countOpen("opens", out.Result)
		return nil
	}
	if !rotated {
		out.Result = openInvalidSequence
		out.NextSequenceKey = current
		s.countOpen("opens", out.Result)
		return nil
	}
	out.Result = openOK
	out.NextSequenceKey = next.NextKeyMaterial
	s.countOpen("opens", out.Result)
	return sid
}

func (s *Service) handleCreate(ctx context.Context, out *sessionv1.WatchSessionResponse_Open, create *sessionv1.WatchSessionRequest_Create) store.SessionID {
	raw := create.GetSessionId().GetRawValue()
	if create.GetSessionId() == nil || !signing.ValidIdentity(raw) {
		out.Result = openInvalidSessionID
		s.countOpen("creates", out.Result)
		return nil
	}
	key := create.GetPublicKey().GetRawValue()
	if create.GetPublicKey() == nil || !signing.KeyShape(key) || proto.Size(create) > MaxEnvelopeBytes || !signing.ValidPublicKey(key) {
		out.Result = openInvalidPublicKey
		s.countOpen("creates", out.Result)
		return nil
	}
	sid := store.SessionID(raw)
	session := store.Session{ID: sid, NextKeyMaterial: randomKey(), AuthorizedPublicKey: key}
	var admission store.Admission
	err := s.cfg.Store.InTx(ctx, func(tx store.Tx) error {
		var err error
		admission, err = tx.AdmitSession(session)
		return err
	})
	if err != nil {
		s.cfg.Logger.Warn("session create failed unexpectedly", "error", err)
		out.Result = openUnknownError
		s.countOpen("creates", out.Result)
		return nil
	}
	switch admission {
	case store.AdmissionCreated:
	case store.AdmissionExists:
		out.Result = openSessionExists
	case store.AdmissionExhausted:
		out.Result = openResourceExhausted
	case store.AdmissionNamespaceExhausted:
		out.Result = openNamespaceExhausted
	default:
		out.Result = openUnknownError
	}
	if admission != store.AdmissionCreated {
		s.countOpen("creates", out.Result)
		return nil
	}
	out.Result = openOK
	out.NextSequenceKey = session.NextKeyMaterial
	s.countOpen("creates", out.Result)
	return sid
}
