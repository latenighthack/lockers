package lockers

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/memstore"
)

func call(t *testing.T, base, service, method string, req, resp proto.Message, hdr map[string]string) (grpcStatus string) {
	t.Helper()
	body, _ := proto.Marshal(req)
	r, _ := http.NewRequest(http.MethodPost, base+"/api/com.latenighthack.lockers."+service+"/"+method, bytes.NewReader(body))
	for k, v := range hdr {
		r.Header.Set(k, v)
	}
	res, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	st := res.Header.Get("grpc-status")
	if st == "" {
		st = res.Header.Get("Grpc-Status")
	}
	if st == "0" && resp != nil {
		if err := proto.Unmarshal(b, resp); err != nil {
			t.Fatal(err)
		}
	}
	return st
}

func TestPushServicesAreSurfacedAndGuarded(t *testing.T) {
	h, err := New(Config{AdminToken: "adm", PeerToken: "peer"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := h.Open(ctx); err != nil {
		t.Fatal(err)
	}
	defer h.Shutdown(ctx)
	pub, priv := httptest.NewServer(h.Handler()), httptest.NewServer(h.PrivilegedHandler())
	defer pub.Close()
	defer priv.Close()

	// Before storage integration the services answer UNIMPLEMENTED (12).
	if st := call(t, priv.URL, "push.v1.PushAdmin", "GetQueueStats", &pushv1.GetQueueStatsRequest{}, nil, map[string]string{"x-admin-token": "adm"}); st != "12" {
		t.Fatalf("detached push: %q", st)
	}

	st := memstore.New(store.DefaultConfig())
	defer st.Close()
	svc, err := h.attachPush(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(svc.Supported()) != 3 {
		t.Fatalf("default config must serve all backends through the dev sink: %v", svc.Supported())
	}
	_ = st.InTx(ctx, func(tx store.Tx) error {
		if _, err := tx.AdmitSession(store.Session{ID: []byte{1}, NextKeyMaterial: make([]byte, 32)}); err != nil {
			return err
		}
		reg, _ := proto.Marshal(&pushv1.PushRegistration{Backend: &pushv1.PushRegistration_Fcm{Fcm: &pushv1.FcmRegistration{RegistrationToken: "tok"}}})
		_, err := tx.ApplyPushCredential([]byte{1}, 2, reg, 1)
		return err
	})

	admin := map[string]string{"x-admin-token": "adm"}
	peer := map[string]string{"x-lockers-peer-token": "peer"}
	stats := &pushv1.GetQueueStatsResponse{}
	// PushAdmin: only on the privileged handler, only with the admin token.
	if got := call(t, priv.URL, "push.v1.PushAdmin", "GetQueueStats", &pushv1.GetQueueStatsRequest{}, stats, admin); got != "0" {
		t.Fatalf("admin call: %q", got)
	}
	for name, hdr := range map[string]map[string]string{"no credential": nil, "wrong token": {"x-admin-token": "nope"}, "peer token": peer} {
		if got := call(t, priv.URL, "push.v1.PushAdmin", "GetQueueStats", &pushv1.GetQueueStatsRequest{}, nil, hdr); got != "16" {
			t.Fatalf("%s: grpc-status %q, want UNAUTHENTICATED(16)", name, got)
		}
	}
	if got := call(t, pub.URL, "push.v1.PushAdmin", "GetQueueStats", &pushv1.GetQueueStatsRequest{}, nil, admin); got == "0" {
		t.Fatal("PushAdmin must not be served on the public handler")
	}
	if got := call(t, pub.URL, "broadcast.v1.BroadcastAdmin", "Broadcast", &commonv1.Notification{}, nil, admin); got == "0" {
		t.Fatal("BroadcastAdmin must not be served on the public handler")
	}
	if got := call(t, pub.URL, "push.v1.PushGateway", "SendPush", &pushv1.SendPushRequest{}, nil, peer); got == "0" {
		t.Fatal("PushGateway must not be served on the public handler")
	}
	// PushGateway: peer token only.
	req := &pushv1.SendPushRequest{SessionId: &commonv1.SessionId{RawValue: []byte{1}}, Push: &commonv1.Push{Title: "t"}}
	if got := call(t, priv.URL, "push.v1.PushGateway", "SendPush", req, nil, admin); got != "16" {
		t.Fatalf("admin token on peer service: %q", got)
	}
	out := &pushv1.SendPushResponse{}
	if got := call(t, priv.URL, "push.v1.PushGateway", "SendPush", req, out, peer); got != "0" || out.Result != pushv1.SendPushResponse_OK {
		t.Fatalf("peer SendPush: %q %v", got, out)
	}
	// The dev sink received it (default config, no real providers).
	deadline := 0
	for len(h.PushSinkAttempts()) == 0 && deadline < 200 {
		deadline++
		_, _ = http.Get(pub.URL + "/healthz")
		waitMs(5)
	}
	if a := h.PushSinkAttempts(); len(a) != 1 || a[0].Backend != 2 || a[0].Push.Title != "t" {
		t.Fatalf("sink attempts: %v", a)
	}
	// GetPushConfig is a public, unauthenticated read.
	cfg := &pushv1.GetPushConfigResponse{}
	if got := call(t, pub.URL, "push.v1.Push", "GetPushConfig", &pushv1.GetPushConfigRequest{}, cfg, nil); got != "0" || len(cfg.Config.Supported) != 3 {
		t.Fatalf("config: %q %v", got, cfg)
	}
}

func TestPushSinkCanBeDisabledAndRealProvidersReplaceIt(t *testing.T) {
	ps, sinks, err := buildPushProviders(PushConfig{DisableSink: true})
	if err != nil || len(ps) != 0 || len(sinks) != 0 {
		t.Fatalf("%v %v %v", ps, sinks, err)
	}
	k, _ := rsa.GenerateKey(rand.Reader, 2048)
	der, _ := x509.MarshalPKCS8PrivateKey(k)
	creds, _ := json.Marshal(map[string]string{"project_id": "p", "client_email": "e@x",
		"private_key": string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))})
	if _, _, err := buildPushProviders(PushConfig{FCM: PushFCMConfig{CredentialsJSON: []byte(`{"project_id":"p","private_key":"x","client_email":"e@x"}`)}}); err == nil {
		t.Fatal("bad FCM key must fail at boot")
	}
	ps, sinks, err = buildPushProviders(PushConfig{FCM: PushFCMConfig{CredentialsJSON: creds}})
	if err != nil || len(ps) != 1 || len(sinks) != 0 {
		t.Fatalf("a configured real provider replaces the sink: %v %v %v", ps, sinks, err)
	}
}

func waitMs(n int) { timeSleep(n) }

func timeSleep(n int) { time.Sleep(time.Duration(n) * time.Millisecond) }
