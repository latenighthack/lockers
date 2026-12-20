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
	"math/big"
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
	// Go's ecdsa.Sign does not normalise s; the server only accepts low-S.
	return signing.NormalizeLowS(out)
}

// SignHighS is Sign with s forced above n/2 (the malleated twin of a valid
// signature), which the server must reject.
func (k Key) SignHighS(msg []byte) []byte {
	sig := k.Sign(msg)
	n := elliptic.P256().Params().N
	s := new(big.Int).SetBytes(sig[32:])
	s.Sub(n, s).FillBytes(sig[32:])
	return sig
}

// SignChallenge signs a WatchSession Open challenge the way a connector does
// against the Go server (challenge version 1).
func (k Key) SignChallenge(sessionID, nextSequenceKey []byte) []byte {
	return k.Sign(signing.WatchChallengeContext(sessionID, nextSequenceKey))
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

func (s *Stream) Context() context.Context     { return s.ctx }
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

// ProofWithNonce is Proof with a caller-chosen nonce, for requests whose
// other fields (an owner attestation) must bind the nonce before signing.
func (k Key) ProofWithNonce(t testing.TB, operation string, req proto.Message, issuedAt int64, nonce []byte) *commonv1.SessionProof {
	t.Helper()
	wire, err := proto.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	pr, err := signing.DecodeProofRequest(operation, wire)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(pr.EncodedRequest)
	msg := signing.SessionContext(operation, pr.SessionID.Raw, digest[:], issuedAt, nonce)
	return &commonv1.SessionProof{IssuedAtMs: issuedAt, Nonce: nonce, Signature: &commonv1.Signature{Signature: k.Sign(msg), SigningVersion: 2}}
}

// OwnerAttestation signs the owner-read preimage of (room, keyspace,
// session, nonce) with k (keyspace signing.OwnerReadWholeRoom for a
// whole-room request).
func (k Key) OwnerAttestation(room []byte, keyspace int32, session, nonce []byte) *commonv1.OwnerAttestation {
	return &commonv1.OwnerAttestation{Signature: &commonv1.Signature{Signature: k.Sign(signing.OwnerReadContext(room, keyspace, session, nonce)),
		SigningVersion: 2, PublicKey: &commonv1.Secp256R1Key_PublicKey{RawValue: k.Public()}}}
}
