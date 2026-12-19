// Package testkit holds helpers shared by the session, gateway and delivery
// tests: P-256 session keys, signed session proofs, a fake WatchSession
// stream, a fake clock and an in-process scheduler.
package testkit

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"io"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
	"github.com/latenighthack/lockers/go/internal/signing"
)

// Key is a session key pair.
type Key struct{ priv *ecdsa.PrivateKey }

// NewKey generates a P-256 key.
func NewKey(t testing.TB) Key {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return Key{k}
}

// Public is the 33-byte compressed public key.
func (k Key) Public() []byte { return elliptic.MarshalCompressed(elliptic.P256(), k.priv.X, k.priv.Y) }

// Sign returns a raw r||s signature over SHA-256(msg).
func (k Key) Sign(msg []byte) []byte {
	d := sha256.Sum256(msg)
	r, s, err := ecdsa.Sign(rand.Reader, k.priv, d[:])
	if err != nil {
		panic(err)
	}
	out := make([]byte, 64)
	r.FillBytes(out[:32])
	s.FillBytes(out[32:])
	return out
}

// Proof builds a SessionProof for a proof-guarded request (whose proof field
// must be unset) signed by k at issuedAt.
func (k Key) Proof(t testing.TB, operation string, req proto.Message, issuedAt int64) *commonv1.SessionProof {
	t.Helper()
	wire, err := proto.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	pr, err := signing.DecodeProofRequest(operation, wire)
	if err != nil {
		t.Fatal(err)
	}
	nonce := make([]byte, 32)
	_, _ = rand.Read(nonce)
	digest := sha256.Sum256(pr.EncodedRequest)
	msg := signing.SessionContext(operation, pr.SessionID.Raw, digest[:], issuedAt, nonce)
	return &commonv1.SessionProof{IssuedAtMs: issuedAt, Nonce: nonce, Signature: &commonv1.Signature{Signature: k.Sign(msg), SigningVersion: 2}}
}

// Stream is a fake WatchSession server stream.
type Stream struct {
	ctx    context.Context
	cancel context.CancelFunc
	in     chan *sessionv1.WatchSessionRequest
	Out    chan *sessionv1.WatchSessionResponse
	once   sync.Once
}

// NewStream returns a stream whose context ends with the test.
func NewStream(t testing.TB) *Stream {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return &Stream{ctx: ctx, cancel: cancel, in: make(chan *sessionv1.WatchSessionRequest, 1024), Out: make(chan *sessionv1.WatchSessionResponse, 4096)}
}

// Push queues a client frame.
func (s *Stream) Push(m *sessionv1.WatchSessionRequest) { s.in <- m }

// HalfClose ends the client's request stream.
func (s *Stream) HalfClose() { s.once.Do(func() { close(s.in) }) }

// Disconnect cancels the stream context (socket closed).
func (s *Stream) Disconnect() { s.cancel() }

func (s *Stream) Recv() (*sessionv1.WatchSessionRequest, error) {
	select {
	case m, ok := <-s.in:
		if !ok {
			return nil, io.EOF
		}
		return m, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

func (s *Stream) Send(m *sessionv1.WatchSessionResponse) error {
	select {
	case s.Out <- proto.Clone(m).(*sessionv1.WatchSessionResponse):
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func (s *Stream) Context() context.Context      { return s.ctx }
func (s *Stream) SetHeader(metadata.MD) error  { return nil }
func (s *Stream) SendHeader(metadata.MD) error { return nil }
func (s *Stream) SetTrailer(metadata.MD)       {}
func (s *Stream) SendMsg(any) error            { panic("unused") }
func (s *Stream) RecvMsg(any) error            { panic("unused") }

// Next waits for the next response.
func (s *Stream) Next(t testing.TB) *sessionv1.WatchSessionResponse {
	t.Helper()
	select {
	case m := <-s.Out:
		return m
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a stream response")
		return nil
	}
}

// None asserts that nothing is sent for d.
func (s *Stream) None(t testing.TB, d time.Duration) {
	t.Helper()
	select {
	case m := <-s.Out:
		t.Fatalf("unexpected response %v", m)
	case <-time.After(d):
	}
}

// Clock is a settable clock.
type Clock struct {
	mu  sync.Mutex
	now time.Time
}

// NewClock starts at t.
func NewClock(t time.Time) *Clock { return &Clock{now: t} }

func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock forward.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

// Sched is an in-process scheduler with coalesced per-partition runs and
// real one-shot timers measured against a Clock-independent wall time. It
// records Schedule calls so tests can assert the armed due time.
type Sched struct {
	mu        sync.Mutex
	subs      map[string]func(context.Context)
	running   map[string]bool
	pending   map[string]bool
	Scheduled map[string]time.Time
	timers    []*time.Timer
	ctx       context.Context
	wg        sync.WaitGroup
	// Fire, when set, makes Schedule fire after this wall delay instead of
	// never (tests drive time explicitly by default).
	Fire time.Duration
}

// NewSched returns a scheduler stopped at test end.
func NewSched(t testing.TB) *Sched {
	ctx, cancel := context.WithCancel(context.Background())
	s := &Sched{subs: map[string]func(context.Context){}, running: map[string]bool{}, pending: map[string]bool{},
		Scheduled: map[string]time.Time{}, ctx: ctx}
	t.Cleanup(func() {
		cancel()
		s.mu.Lock()
		for _, tm := range s.timers {
			tm.Stop()
		}
		s.mu.Unlock()
		s.wg.Wait()
	})
	return s
}

func (s *Sched) Schedule(p string, due time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Scheduled[p] = due
	if s.Fire > 0 {
		s.timers = append(s.timers, time.AfterFunc(s.Fire, func() { s.Wake(p) }))
	}
}

// Due returns the last armed due time for p.
func (s *Sched) Due(p string) (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, ok := s.Scheduled[p]
	return d, ok
}

func (s *Sched) Wake(p string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx.Err() != nil {
		return
	}
	fn := s.subs[p]
	if fn == nil {
		return
	}
	if s.running[p] {
		s.pending[p] = true
		return
	}
	s.running[p] = true
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			fn(s.ctx)
			s.mu.Lock()
			if !s.pending[p] || s.ctx.Err() != nil {
				s.running[p] = false
				s.mu.Unlock()
				return
			}
			s.pending[p] = false
			s.mu.Unlock()
		}
	}()
}

func (s *Sched) Subscribe(p string, fn func(context.Context)) func() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subs[p] = fn
	return func() {
		s.mu.Lock()
		delete(s.subs, p)
		s.mu.Unlock()
	}
}

// Eventually polls cond until it holds (test-only).
func Eventually(t testing.TB, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
