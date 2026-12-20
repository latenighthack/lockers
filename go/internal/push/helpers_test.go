package push

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/memstore"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

type env struct {
	t     *testing.T
	st    *memstore.Store
	clock *sched.FakeClock
	svc   *Service
	sinks map[Backend]*Sink
}

type envOpt struct {
	store func(*store.Config)
	cfg   func(*Config)
	noWrk bool
}

func newEnv(t *testing.T, o envOpt) *env {
	t.Helper()
	sc := store.DefaultConfig()
	if o.store != nil {
		o.store(&sc)
	}
	e := &env{t: t, st: memstore.New(sc), clock: sched.NewFakeClock(t0), sinks: map[Backend]*Sink{}}
	cfg := Config{Clock: e.clock, WorkerID: "test-node", SendConcurrencyPerBackend: 4}
	for _, b := range Backends {
		e.sinks[b] = NewSink(b)
		cfg.Providers = append(cfg.Providers, e.sinks[b])
	}
	if o.cfg != nil {
		o.cfg(&cfg)
	}
	svc, err := New(e.st, cfg)
	if err != nil {
		t.Fatal(err)
	}
	e.svc = svc
	if !o.noWrk {
		if err := svc.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		e.idle() // startup recovery drains finish before the test writes anything
	}
	t.Cleanup(func() { _ = svc.Stop(context.Background()); _ = e.st.Close() })
	return e
}

func (e *env) idle() {
	if e.svc.worker != nil {
		e.svc.worker.WaitIdle()
	}
}

func (e *env) advance(d time.Duration) { e.clock.Advance(d); e.idle() }

func sid(b byte) store.SessionID { return store.SessionID{b} }

func apnsReg(token string) *pushv1.PushRegistration {
	return &pushv1.PushRegistration{Backend: &pushv1.PushRegistration_Apns{Apns: &pushv1.ApnsRegistration{DeviceToken: []byte(token)}}}
}

func fcmReg(token string) *pushv1.PushRegistration {
	return &pushv1.PushRegistration{Backend: &pushv1.PushRegistration_Fcm{Fcm: &pushv1.FcmRegistration{RegistrationToken: token}}}
}

// session admits a session and optionally registers credentials (revision 1).
func (e *env) session(id store.SessionID, key []byte, regs ...*pushv1.PushRegistration) {
	e.t.Helper()
	err := e.st.InTx(context.Background(), func(tx store.Tx) error {
		adm, err := tx.AdmitSession(store.Session{ID: id, NextKeyMaterial: make([]byte, 32), AuthorizedPublicKey: key})
		if err != nil || adm != store.AdmissionCreated {
			e.t.Fatalf("admit: %v %v", adm, err)
		}
		for _, r := range regs {
			b, _ := proto.Marshal(r)
			if ok, err := tx.ApplyPushCredential(id, int32(BackendOf(r)), b, 1); err != nil || !ok {
				e.t.Fatalf("apply: %v %v", ok, err)
			}
		}
		return nil
	})
	if err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) sendPush(id store.SessionID, title string, delivery []byte) *pushv1.SendPushResponse {
	e.t.Helper()
	resp, err := e.svc.Gateway().SendPush(context.Background(), &pushv1.SendPushRequest{
		SessionId: &commonv1.SessionId{RawValue: id}, Push: &commonv1.Push{Title: title, Body: "body"}, DeliveryId: delivery})
	if err != nil {
		e.t.Fatal(err)
	}
	return resp
}

func (e *env) work(kind string, id store.WorkID) *store.WorkItem {
	var w *store.WorkItem
	_ = e.st.View(context.Background(), func(tx store.ReadTx) (err error) { w, err = tx.GetWork(kind, id); return })
	return w
}

func (e *env) regs(id store.SessionID) []store.PushRegistration {
	var r []store.PushRegistration
	_ = e.st.View(context.Background(), func(tx store.ReadTx) (err error) { r, err = tx.GetPushRegistrations(id); return })
	return r
}

type key struct {
	priv *ecdsa.PrivateKey
	pub  []byte
}

func newKey(t *testing.T) key {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return key{k, elliptic.MarshalCompressed(elliptic.P256(), k.X, k.Y)}
}

// proof signs req (which must have no proof) for op and returns the proof.
func (k key) proof(t *testing.T, op string, id store.SessionID, req proto.Message, at time.Time) *commonv1.SessionProof {
	t.Helper()
	wire, _ := proto.Marshal(req)
	pr, err := signing.DecodeProofRequest(op, wire)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(pr.EncodedRequest)
	nonce := make([]byte, signing.SessionNonceLength)
	_, _ = rand.Read(nonce)
	msg := signing.SessionContext(op, id, digest[:], at.UnixMilli(), nonce)
	h := sha256.Sum256(msg)
	r, s, err := ecdsa.Sign(rand.Reader, k.priv, h[:])
	if err != nil {
		t.Fatal(err)
	}
	sig := make([]byte, 64)
	r.FillBytes(sig[:32])
	s.FillBytes(sig[32:])
	sig = signing.NormalizeLowS(sig)
	return &commonv1.SessionProof{IssuedAtMs: at.UnixMilli(), Nonce: nonce,
		Signature: &commonv1.Signature{Signature: sig, SigningVersion: 2}}
}

func mustEqual[T comparable](t *testing.T, what string, got, want T) {
	t.Helper()
	if got != want {
		t.Fatalf("%s = %v, want %v", what, got, want)
	}
}

var _ = bytes.Equal
