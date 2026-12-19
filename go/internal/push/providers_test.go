package push

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
)

type apnsCall struct {
	proto, method, path string
	header              http.Header
	body                string
}

func p8(t *testing.T) (*ecdsa.PrivateKey, []byte) {
	t.Helper()
	k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	der, err := x509.MarshalPKCS8PrivateKey(k)
	if err != nil {
		t.Fatal(err)
	}
	return k, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}

func fakeAPNS(t *testing.T, status int, body string) (*httptest.Server, *[]apnsCall, *sync.Mutex) {
	t.Helper()
	var mu sync.Mutex
	var calls []apnsCall
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		calls = append(calls, apnsCall{r.Proto, r.Method, r.URL.Path, r.Header.Clone(), string(b)})
		mu.Unlock()
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv, &calls, &mu
}

func TestAPNSRequestShape(t *testing.T) {
	key, pemBytes := p8(t)
	prod, prodCalls, _ := fakeAPNS(t, 200, "")
	sand, sandCalls, _ := fakeAPNS(t, 200, "")
	now := time.Unix(1_800_000_000, 0)
	p, err := NewAPNSProvider(APNSConfig{TeamID: "TEAM123456", KeyID: "KEY1234567", KeyPEM: pemBytes,
		ProductionURL: prod.URL, SandboxURL: sand.URL, HTTPClient: prod.Client(), Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	// One client must trust both servers: reuse prod's, whose root pool is shared by httptest.
	push := &commonv1.Push{Title: "Hello", Body: "World"}
	reg := apnsReg("<AB cd-12 34>")
	reg.GetApns().Production = true
	if r := p.Send(context.Background(), reg, push); r.Kind != Accepted {
		t.Fatalf("prod send: %+v", r)
	}
	if len(*prodCalls) != 1 {
		t.Fatalf("prod calls %d", len(*prodCalls))
	}
	c := (*prodCalls)[0]
	mustEqual(t, "proto", c.proto, "HTTP/2.0")
	mustEqual(t, "method", c.method, "POST")
	mustEqual(t, "path (sanitised token)", c.path, "/3/device/ABcd1234")
	mustEqual(t, "topic default", c.header.Get("apns-topic"), "com.latenighthack.lockers")
	mustEqual(t, "priority", c.header.Get("apns-priority"), "10")
	for _, h := range []string{"apns-push-type", "apns-collapse-id", "apns-id"} {
		mustEqual(t, h+" absent", c.header.Get(h), "")
	}
	exp, _ := strconv.ParseInt(c.header.Get("apns-expiration"), 10, 64)
	mustEqual(t, "expiration", exp, now.Add(24*time.Hour).Unix())
	var payload map[string]any
	if err := json.Unmarshal([]byte(c.body), &payload); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"aps": map[string]any{"alert": map[string]any{"title": "Hello", "body": "World"}}}
	if b1, b2 := mustJSON(payload), mustJSON(want); b1 != b2 {
		t.Fatalf("payload %s", c.body)
	}

	// JWT: ES256, kid header, iss/iat claims, valid signature, "bearer" scheme.
	auth := c.header.Get("authorization")
	token, ok := strings.CutPrefix(auth, "bearer ")
	if !ok {
		t.Fatalf("authorization scheme: %q", auth[:min(len(auth), 10)])
	}
	parts := strings.Split(token, ".")
	var hdr map[string]string
	var claims map[string]any
	unb64(t, parts[0], &hdr)
	unb64(t, parts[1], &claims)
	mustEqual(t, "alg", hdr["alg"], "ES256")
	mustEqual(t, "kid", hdr["kid"], "KEY1234567")
	mustEqual(t, "iss", claims["iss"], any("TEAM123456"))
	mustEqual(t, "iat", claims["iat"], any(float64(now.Unix())))
	sig, _ := base64.RawURLEncoding.DecodeString(parts[2])
	if len(sig) != 64 {
		t.Fatalf("signature length %d", len(sig))
	}
	h := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if !ecdsa.Verify(&key.PublicKey, h[:], new(big.Int).SetBytes(sig[:32]), new(big.Int).SetBytes(sig[32:])) {
		t.Fatal("JWT signature invalid")
	}

	// Sandbox host + registration topic; token reused while fresh.
	reg2 := apnsReg("ff00")
	reg2.GetApns().Topic = "com.example.app"
	if r := p.Send(context.Background(), reg2, &commonv1.Push{Body: "only body"}); r.Kind != Accepted {
		t.Fatalf("sandbox send: %+v", r)
	}
	s := (*sandCalls)[0]
	mustEqual(t, "sandbox topic", s.header.Get("apns-topic"), "com.example.app")
	mustEqual(t, "token cached", s.header.Get("authorization"), auth)
	mustEqual(t, "body-only payload", s.body, `{"aps":{"alert":{"body":"only body"}}}`)

	// Token refreshes after 50 minutes.
	now = now.Add(51 * time.Minute)
	p.Send(context.Background(), reg2, push)
	if (*sandCalls)[1].header.Get("authorization") == auth {
		t.Fatal("JWT not refreshed")
	}
}

func TestAPNSClassification(t *testing.T) {
	_, pemBytes := p8(t)
	cases := []struct {
		name   string
		status int
		body   string
		want   Result
	}{
		{"accepted", 200, "", Result{Kind: Accepted}},
		{"unregistered", 410, `{"reason":"Unregistered","timestamp":1700000000000}`, Result{Kind: Rejected, Reason: "Unregistered", TokenInvalid: true}},
		{"410 without body", 410, ``, Result{Kind: Rejected, Reason: "HTTP 410", TokenInvalid: true}},
		{"bad device token is a permanent non-token rejection (Kotlin)", 400, `{"reason":"BadDeviceToken"}`, Result{Kind: Rejected, Reason: "BadDeviceToken"}},
		{"payload too large", 413, `{"reason":"PayloadTooLarge"}`, Result{Kind: Rejected, Reason: "PayloadTooLarge"}},
		{"throttled", 429, `{"reason":"TooManyRequests"}`, Result{Kind: Retryable, Reason: "TooManyRequests"}},
		{"service unavailable", 503, `{"reason":"ServiceUnavailable"}`, Result{Kind: Retryable, Reason: "ServiceUnavailable"}},
		{"internal error", 500, `{"reason":"InternalServerError"}`, Result{Kind: Retryable, Reason: "InternalServerError"}},
		{"expired provider token", 403, `{"reason":"ExpiredProviderToken"}`, Result{Kind: Retryable, Reason: "ExpiredProviderToken"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, _, _ := fakeAPNS(t, tc.status, tc.body)
			p, err := NewAPNSProvider(APNSConfig{TeamID: "T", KeyID: "K", KeyPEM: pemBytes, SandboxURL: srv.URL, HTTPClient: srv.Client()})
			if err != nil {
				t.Fatal(err)
			}
			if got := p.Send(context.Background(), apnsReg("ab"), &commonv1.Push{Title: "t"}); got != tc.want {
				t.Fatalf("got %+v want %+v", got, tc.want)
			}
		})
	}
}

func TestAPNSLocalRejections(t *testing.T) {
	_, pemBytes := p8(t)
	p, _ := NewAPNSProvider(APNSConfig{TeamID: "T", KeyID: "K", KeyPEM: pemBytes})
	ctx := context.Background()
	if r := p.Send(ctx, apnsReg(""), &commonv1.Push{}); r != (Result{Kind: Rejected, Reason: "empty APNS device token", TokenInvalid: true}) {
		t.Fatalf("%+v", r)
	}
	if r := p.Send(ctx, fcmReg("x"), &commonv1.Push{}); r.Kind != Rejected || r.TokenInvalid {
		t.Fatalf("%+v", r)
	}
	un, _ := NewAPNSProvider(APNSConfig{})
	mustEqual(t, "unconfigured", un.Configured(), false)
	if r := un.Send(ctx, apnsReg("ab"), &commonv1.Push{}); r.Kind != Retryable {
		t.Fatalf("%+v", r)
	}
	if _, err := NewAPNSProvider(APNSConfig{TeamID: "T", KeyID: "K", KeyPEM: []byte("junk")}); err == nil {
		t.Fatal("bad key accepted")
	}
}

func TestAPNSTransportErrorsDoNotLeakTokens(t *testing.T) {
	_, pemBytes := p8(t)
	p, _ := NewAPNSProvider(APNSConfig{TeamID: "T", KeyID: "K", KeyPEM: pemBytes, SandboxURL: "https://127.0.0.1:1"})
	r := p.Send(context.Background(), apnsReg("deadbeefcafe"), &commonv1.Push{Title: "secret title"})
	if r.Kind != Retryable || strings.Contains(r.Reason, "deadbeef") || strings.Contains(r.Reason, "127.0.0.1") {
		t.Fatalf("%+v", r)
	}
}

// ---------- FCM ----------

type fcmCall struct {
	path   string
	header http.Header
	body   string
}

func serviceAccount(t *testing.T, tokenURI string) []byte {
	t.Helper()
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, _ := x509.MarshalPKCS8PrivateKey(k)
	out, _ := json.Marshal(map[string]string{"type": "service_account", "project_id": "demo-project", "private_key_id": "kid1",
		"private_key":  string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})),
		"client_email": "svc@demo-project.iam.gserviceaccount.com", "token_uri": tokenURI})
	return out
}

func fakeFCM(t *testing.T, status int, body string) (send *httptest.Server, tokenSrv *httptest.Server, calls *[]fcmCall, grants *[]url.Values) {
	t.Helper()
	var mu sync.Mutex
	var cs []fcmCall
	var gs []url.Values
	send = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		cs = append(cs, fcmCall{r.URL.Path, r.Header.Clone(), string(b)})
		mu.Unlock()
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	tokenSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		mu.Lock()
		gs = append(gs, r.PostForm)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"ya29.fake","token_type":"Bearer","expires_in":3600}`)
	}))
	t.Cleanup(send.Close)
	t.Cleanup(tokenSrv.Close)
	return send, tokenSrv, &cs, &gs
}

func TestFCMRequestShapeAndOAuth(t *testing.T) {
	send, tokens, calls, grants := fakeFCM(t, 200, `{"name":"projects/demo-project/messages/1"}`)
	p, err := NewFCMProvider(FCMConfig{CredentialsJSON: serviceAccount(t, tokens.URL), Endpoint: send.URL})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if r := p.Send(context.Background(), fcmReg("device-token"), &commonv1.Push{Title: "Hello", Body: "World"}); r.Kind != Accepted {
			t.Fatalf("%+v", r)
		}
	}
	c := (*calls)[0]
	mustEqual(t, "path", c.path, "/v1/projects/demo-project/messages:send")
	mustEqual(t, "auth", c.header.Get("Authorization"), "Bearer ya29.fake")
	mustEqual(t, "format version", c.header.Get("X-GOOG-API-FORMAT-VERSION"), "2")
	mustEqual(t, "content type", c.header.Get("Content-Type"), "application/json; charset=UTF-8")
	mustEqual(t, "body", c.body, `{"message":{"notification":{"body":"World","title":"Hello"},"token":"device-token"}}`)
	// One token exchange (cached for the second send): a JWT-bearer grant for the messaging scope.
	mustEqual(t, "token exchanges", len(*grants), 1)
	g := (*grants)[0]
	mustEqual(t, "grant type", g.Get("grant_type"), "urn:ietf:params:oauth:grant-type:jwt-bearer")
	var claims map[string]any
	unb64(t, strings.Split(g.Get("assertion"), ".")[1], &claims)
	mustEqual(t, "iss", claims["iss"], any("svc@demo-project.iam.gserviceaccount.com"))
	mustEqual(t, "scope", claims["scope"], any("https://www.googleapis.com/auth/firebase.messaging"))
	mustEqual(t, "aud", claims["aud"], any(tokens.URL))

	// Body-only and title-only omit the empty field.
	p.Send(context.Background(), fcmReg("t2"), &commonv1.Push{Body: "b"})
	mustEqual(t, "body only", (*calls)[2].body, `{"message":{"notification":{"body":"b"},"token":"t2"}}`)
}

func TestFCMClassification(t *testing.T) {
	detail := func(code string) string {
		return `{"error":{"code":404,"message":"Requested entity was not found.","status":"NOT_FOUND","details":[{"@type":"type.googleapis.com/google.firebase.fcm.v1.FcmError","errorCode":"` + code + `"}]}}`
	}
	cases := []struct {
		name   string
		status int
		body   string
		want   Result
	}{
		{"unregistered", 404, detail("UNREGISTERED"), Result{Kind: Rejected, Reason: "UNREGISTERED", TokenInvalid: true}},
		{"sender mismatch", 403, detail("SENDER_ID_MISMATCH"), Result{Kind: Rejected, Reason: "SENDER_ID_MISMATCH", TokenInvalid: true}},
		{"invalid argument", 400, detail("INVALID_ARGUMENT"), Result{Kind: Rejected, Reason: "INVALID_ARGUMENT"}},
		{"third party auth", 401, detail("THIRD_PARTY_AUTH_ERROR"), Result{Kind: Rejected, Reason: "THIRD_PARTY_AUTH_ERROR"}},
		{"unavailable", 503, detail("UNAVAILABLE"), Result{Kind: Retryable, Reason: "UNAVAILABLE"}},
		{"internal", 500, detail("INTERNAL"), Result{Kind: Retryable, Reason: "INTERNAL"}},
		{"quota", 429, detail("QUOTA_EXCEEDED"), Result{Kind: Retryable, Reason: "QUOTA_EXCEEDED"}},
		{"no detail retries (Kotlin: null code)", 500, `{"error":{"status":"INTERNAL","message":"boom"}}`, Result{Kind: Retryable, Reason: "INTERNAL"}},
		{"garbage body", 502, `<html>`, Result{Kind: Retryable, Reason: "FCM error HTTP 502"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			send, tokens, _, _ := fakeFCM(t, tc.status, tc.body)
			p, _ := NewFCMProvider(FCMConfig{CredentialsJSON: serviceAccount(t, tokens.URL), Endpoint: send.URL})
			if got := p.Send(context.Background(), fcmReg("x"), &commonv1.Push{Title: "t"}); got != tc.want {
				t.Fatalf("got %+v want %+v", got, tc.want)
			}
		})
	}
}

func TestFCMLocalRejectionsAndConfig(t *testing.T) {
	un, _ := NewFCMProvider(FCMConfig{})
	mustEqual(t, "unconfigured", un.Configured(), false)
	if r := un.Send(context.Background(), fcmReg("x"), &commonv1.Push{}); r.Kind != Retryable {
		t.Fatalf("%+v", r)
	}
	if _, err := NewFCMProvider(FCMConfig{CredentialsJSON: []byte(`{"project_id":"x"}`)}); err == nil {
		t.Fatal("incomplete credentials accepted")
	}
	send, tokens, _, _ := fakeFCM(t, 200, "")
	p, _ := NewFCMProvider(FCMConfig{CredentialsJSON: serviceAccount(t, tokens.URL), Endpoint: send.URL})
	if r := p.Send(context.Background(), fcmReg(""), &commonv1.Push{}); r != (Result{Kind: Rejected, Reason: "empty FCM registration token", TokenInvalid: true}) {
		t.Fatalf("%+v", r)
	}
	if r := p.Send(context.Background(), apnsReg("ab"), &commonv1.Push{}); r.Kind != Rejected || r.TokenInvalid {
		t.Fatalf("%+v", r)
	}
	// An OAuth failure is transient and reveals nothing.
	badTok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(500) }))
	defer badTok.Close()
	p2, _ := NewFCMProvider(FCMConfig{CredentialsJSON: serviceAccount(t, badTok.URL), Endpoint: send.URL})
	if r := p2.Send(context.Background(), fcmReg("x"), &commonv1.Push{}); r != (Result{Kind: Retryable, Reason: "FCM auth unavailable"}) {
		t.Fatalf("%+v", r)
	}
}

func unb64(t *testing.T, s string, out any) {
	t.Helper()
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || json.Unmarshal(b, out) != nil {
		t.Fatalf("bad JWT segment: %v", err)
	}
}

func mustJSON(v any) string { b, _ := json.Marshal(v); return string(b) }
