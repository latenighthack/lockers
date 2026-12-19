package push

import (
	"context"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
)

func wpDecode(t *testing.T, s string) []byte {
	t.Helper()
	b, err := base64.RawURLEncoding.DecodeString(strings.Join(strings.Fields(s), ""))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestWebPushRFC8291Vector replays the worked example of RFC 8291 section 5 /
// appendix A: fixed application server key, salt, user agent key and auth
// secret must produce exactly the RFC's header and ciphertext.
func TestWebPushRFC8291Vector(t *testing.T) {
	plaintext := wpDecode(t, "V2hlbiBJIGdyb3cgdXAsIEkgd2FudCB0byBiZSBhIHdhdGVybWVsb24")
	if string(plaintext) != "When I grow up, I want to be a watermelon" {
		t.Fatalf("plaintext %q", plaintext)
	}
	asPriv, err := ecdh.P256().NewPrivateKey(wpDecode(t, "yfWPiYE-n46HLnH0KqZOF1fJJU3MYrct3AELtAQ-oRw"))
	if err != nil {
		t.Fatal(err)
	}
	asPublic := wpDecode(t, "BP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27mlmlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A8")
	if string(asPriv.PublicKey().Bytes()) != string(asPublic) {
		t.Fatal("as_public does not match as_private")
	}
	uaPriv, err := ecdh.P256().NewPrivateKey(wpDecode(t, "q1dXpw3UpT5VOmu_cf_v6ih07Aems3njxI-JWgLcM94"))
	if err != nil {
		t.Fatal(err)
	}
	uaPublic := wpDecode(t, "BCVxsr7N_eNgVRqvHtD0zTZsEc6-VV-JvLexhqUzORcxaOzi6-AYWXvTBHm4bjyPjs7Vd8pZGH6SRpkNtoIAiw4")
	if string(uaPriv.PublicKey().Bytes()) != string(uaPublic) {
		t.Fatal("ua_public does not match ua_private")
	}
	auth := wpDecode(t, "BTBZMqHH6r4Tts7J_aSIgg")
	salt := wpDecode(t, "DGv6ra1nlYgDCS1FRnbzlw")

	header := wpDecode(t, "DGv6ra1nlYgDCS1FRnbzlwAAEABBBP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27mlmlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A8")
	ciphertext := wpDecode(t, "8pfeW0KbunFT06SuDKoJH9Ql87S1QUrdirN6GcG7sFz1y1sqLgVi1VhjVkHsUoEsbI_0LpXMuGvnzQ")
	want := append(append([]byte{}, header...), ciphertext...)
	if len(header) != 86 {
		t.Fatalf("header %d octets", len(header))
	}

	got, err := encryptWebPush(plaintext, uaPublic, auth, asPriv, salt)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(want) {
		t.Fatalf("RFC 8291 vector mismatch:\n got %x\nwant %x", got, want)
	}
	// The user agent recovers the plaintext from the RFC's own bytes.
	back, err := decryptWebPush(want, uaPriv, auth)
	if err != nil || string(back) != string(plaintext) {
		t.Fatalf("decrypt RFC body: %q %v", back, err)
	}
}

func TestWebPushEncryptionRejectsBadInputs(t *testing.T) {
	ua, _ := ecdh.P256().GenerateKey(rand.Reader)
	auth := make([]byte, 16)
	if _, err := encryptWebPush([]byte("x"), ua.PublicKey().Bytes(), auth[:8], nil, nil); !errors.Is(err, errWebPushAuth) {
		t.Fatalf("short auth: %v", err)
	}
	if _, err := encryptWebPush([]byte("x"), ua.PublicKey().Bytes()[:30], auth, nil, nil); !errors.Is(err, errWebPushKey) {
		t.Fatalf("short key: %v", err)
	}
	bad := append([]byte{4}, make([]byte, 64)...) // not on the curve
	if _, err := encryptWebPush([]byte("x"), bad, auth, nil, nil); !errors.Is(err, errWebPushKey) {
		t.Fatalf("off-curve key: %v", err)
	}
	if _, err := encryptWebPush(make([]byte, webPushMaxPlaintext+1), ua.PublicKey().Bytes(), auth, nil, nil); !errors.Is(err, errWebPushTooBig) {
		t.Fatalf("oversize: %v", err)
	}
	body, err := encryptWebPush(make([]byte, webPushMaxPlaintext), ua.PublicKey().Bytes(), auth, nil, nil)
	if err != nil || len(body) != webPushRecordSize {
		t.Fatalf("max record: %d %v", len(body), err)
	}
}

// vapidPair returns a base64url VAPID key pair.
func vapidPair(t *testing.T) (pub, priv string, key *ecdsa.PrivateKey) {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := k.Bytes()
	pb, _ := k.PublicKey.Bytes()
	return b64(pb), b64(raw), k
}

type subscription struct {
	priv *ecdh.PrivateKey
	auth []byte
}

func (s subscription) reg(endpoint string) *pushv1.PushRegistration {
	return &pushv1.PushRegistration{Backend: &pushv1.PushRegistration_WebPush{WebPush: &pushv1.WebPushRegistration{
		Endpoint: endpoint, P256Dh: s.priv.PublicKey().Bytes(), Auth: s.auth}}}
}

func newSubscription(t *testing.T) subscription {
	t.Helper()
	k, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	auth := make([]byte, 16)
	_, _ = rand.Read(auth)
	return subscription{k, auth}
}

type pushCall struct {
	method, path string
	header       http.Header
	body         []byte
}

// fakePushService is an httptest push service answering every POST with status.
func fakePushService(t *testing.T, status int) (*httptest.Server, func() []pushCall) {
	t.Helper()
	var mu sync.Mutex
	var calls []pushCall
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		calls = append(calls, pushCall{r.Method, r.URL.Path, r.Header.Clone(), b})
		mu.Unlock()
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv, func() []pushCall { mu.Lock(); defer mu.Unlock(); return append([]pushCall(nil), calls...) }
}

func newTestWebPush(t *testing.T, srv *httptest.Server) (*WebPushProvider, *ecdsa.PrivateKey) {
	t.Helper()
	pub, priv, key := vapidPair(t)
	now := time.Unix(1_800_000_000, 0)
	p, err := NewWebPushProvider(WebPushConfig{VapidPublicKey: pub, VapidPrivateKey: priv, Subject: "mailto:ops@example.test",
		HTTPClient: srv.Client(), Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	p.skipPolicy = true // the fake push service listens on loopback
	return p, key
}

// TestWebPushRequestShapeAndDecryption is the end-to-end proof: the provider
// POSTs to the fake push service, the VAPID JWT verifies with the application
// server key, and the subscription's private key decrypts the body.
func TestWebPushRequestShapeAndDecryption(t *testing.T) {
	srv, calls := fakePushService(t, http.StatusCreated)
	p, vapid := newTestWebPush(t, srv)
	sub := newSubscription(t)
	endpoint := srv.URL + "/wpush/v2/abc"
	title, body := `He said "hi"`, "line1\nline2 \u00e9\u4e16 <b>&"

	r := p.Send(context.Background(), sub.reg(endpoint), &commonv1.Push{Title: title, Body: body})
	if r.Kind != Accepted {
		t.Fatalf("result %+v", r)
	}
	cs := calls()
	if len(cs) != 1 {
		t.Fatalf("%d calls", len(cs))
	}
	c := cs[0]
	if c.method != http.MethodPost || c.path != "/wpush/v2/abc" {
		t.Fatalf("request %s %s", c.method, c.path)
	}
	h := c.header
	if h.Get("Content-Encoding") != "aes128gcm" || h.Get("Content-Type") != "application/octet-stream" || h.Get("TTL") != "2419200" {
		t.Fatalf("headers %v", h)
	}
	if _, ok := h["Urgency"]; ok {
		t.Fatal("Kotlin sends no Urgency header")
	}
	if _, ok := h["Topic"]; ok {
		t.Fatal("Kotlin sends no Topic header")
	}

	// Authorization: vapid t=<jwt>, k=<application server key>.
	auth := h.Get("Authorization")
	rest, ok := strings.CutPrefix(auth, "vapid t=")
	if !ok {
		t.Fatalf("authorization %q", auth)
	}
	jwt, k, ok := strings.Cut(rest, ", k=")
	if !ok {
		t.Fatalf("authorization %q", auth)
	}
	appKey, _ := vapid.PublicKey.Bytes()
	if k != b64(appKey) {
		t.Fatal("k is not the VAPID public key")
	}
	if string(p.VapidPublicKey()) != string(appKey) {
		t.Fatal("VapidPublicKey differs")
	}
	parts := strings.Split(jwt, ".")
	if len(parts) != 3 {
		t.Fatalf("jwt %q", jwt)
	}
	if string(wpDecode(t, parts[0])) != `{"alg":"ES256","typ":"JWT"}` {
		t.Fatalf("jwt header %s", wpDecode(t, parts[0]))
	}
	var claims struct {
		Sub, Aud string
		Exp      int64
	}
	if err := json.Unmarshal(wpDecode(t, parts[1]), &claims); err != nil {
		t.Fatal(err)
	}
	if claims.Sub != "mailto:ops@example.test" || claims.Aud != srv.URL || claims.Exp != 1_800_000_000+43200 {
		t.Fatalf("claims %+v (want aud %s)", claims, srv.URL)
	}
	sig := wpDecode(t, parts[2])
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if len(sig) != 64 || !ecdsa.Verify(&vapid.PublicKey, digest[:], new(big.Int).SetBytes(sig[:32]), new(big.Int).SetBytes(sig[32:])) {
		t.Fatal("VAPID signature does not verify")
	}

	// RFC 8291: only the subscription's private key opens the body.
	plain, err := decryptWebPush(c.body, sub.priv, sub.auth)
	if err != nil {
		t.Fatalf("decrypt: %v", err)
	}
	var msg struct{ Title, Body string }
	if err := json.Unmarshal(plain, &msg); err != nil || msg.Title != title || msg.Body != body {
		t.Fatalf("payload %q %v", plain, err)
	}
	want := `{"title":"He said \"hi\"","body":"line1\nline2 é世 <b>&"}`
	if string(plain) != want {
		t.Fatalf("plaintext bytes %s, want %s", plain, want)
	}
	other := newSubscription(t)
	if _, err := decryptWebPush(c.body, other.priv, sub.auth); err == nil {
		t.Fatal("another key decrypted the body")
	}
	if _, err := decryptWebPush(c.body, sub.priv, make([]byte, 16)); err == nil {
		t.Fatal("wrong auth secret decrypted the body")
	}
}

// TestWebPushErrorClassification matches WebPush.getSubscriptionState: 2xx
// delivered, 404/410 expire the subscription, everything else is retried.
func TestWebPushErrorClassification(t *testing.T) {
	for _, tc := range []struct {
		status  int
		kind    ResultKind
		invalid bool
	}{
		{200, Accepted, false}, {201, Accepted, false}, {202, Accepted, false},
		{404, Rejected, true}, {410, Rejected, true},
		{401, Retryable, false}, {403, Retryable, false}, {502, Retryable, false}, {503, Retryable, false},
		{400, Retryable, false}, {413, Retryable, false}, {429, Retryable, false}, {500, Retryable, false},
		{301, Retryable, false}, // redirects are never followed
	} {
		srv, calls := fakePushService(t, tc.status)
		p, _ := newTestWebPush(t, srv)
		r := p.Send(context.Background(), newSubscription(t).reg(srv.URL+"/x"), &commonv1.Push{Title: "t"})
		if r.Kind != tc.kind || r.TokenInvalid != tc.invalid {
			t.Errorf("status %d: %+v, want kind %d invalid %v", tc.status, r, tc.kind, tc.invalid)
		}
		if len(calls()) != 1 {
			t.Errorf("status %d: %d calls (a redirect must not be followed)", tc.status, len(calls()))
		}
		if strings.Contains(r.Reason, srv.URL) {
			t.Errorf("reason leaks the endpoint: %q", r.Reason)
		}
	}
}

func TestWebPushTransportFailureIsRetryableAndDoesNotLeakEndpoint(t *testing.T) {
	srv, _ := fakePushService(t, 200)
	p, _ := newTestWebPush(t, srv)
	endpoint := srv.URL + "/secret-capability"
	srv.Close()
	r := p.Send(context.Background(), newSubscription(t).reg(endpoint), &commonv1.Push{Title: "t"})
	if r.Kind != Retryable || r.TokenInvalid || strings.Contains(r.Reason, "secret-capability") {
		t.Fatalf("%+v", r)
	}
}

func TestWebPushRejectsWrongRegistrationsAndKeys(t *testing.T) {
	srv, calls := fakePushService(t, 201)
	p, _ := newTestWebPush(t, srv)
	if r := p.Send(context.Background(), apnsReg("aa"), &commonv1.Push{}); r.Kind != Rejected || r.TokenInvalid {
		t.Fatalf("non web push registration: %+v", r)
	}
	sub := newSubscription(t)
	bad := sub.reg(srv.URL)
	bad.GetWebPush().Auth = []byte("short")
	if r := p.Send(context.Background(), bad, &commonv1.Push{}); r.Kind != Rejected || !r.TokenInvalid {
		t.Fatalf("bad auth: %+v", r)
	}
	huge := &commonv1.Push{Title: strings.Repeat("a", 5000)}
	if r := p.Send(context.Background(), sub.reg(srv.URL), huge); r.Kind != Rejected || r.TokenInvalid {
		t.Fatalf("oversize payload must dead-letter without dropping the credential: %+v", r)
	}
	if len(calls()) != 0 {
		t.Fatal("nothing should reach the push service")
	}
}

func TestWebPushConfiguration(t *testing.T) {
	pub, priv, _ := vapidPair(t)
	otherPub, _, _ := vapidPair(t)
	if p, err := NewWebPushProvider(WebPushConfig{}); err != nil || p.Configured() || p.VapidPublicKey() != nil {
		t.Fatalf("empty config: %v %v", p, err)
	}
	if p, err := NewWebPushProvider(WebPushConfig{VapidPublicKey: pub, VapidPrivateKey: priv}); err != nil || p.Configured() {
		t.Fatalf("missing subject leaves the backend off (Kotlin isConfigured): %v", err)
	}
	for name, cfg := range map[string]WebPushConfig{
		"bad subject":     {VapidPublicKey: pub, VapidPrivateKey: priv, Subject: "ops@example.test"},
		"short public":    {VapidPublicKey: "AAAA", VapidPrivateKey: priv, Subject: "mailto:a@b"},
		"short private":   {VapidPublicKey: pub, VapidPrivateKey: "AAAA", Subject: "mailto:a@b"},
		"mismatched pair": {VapidPublicKey: otherPub, VapidPrivateKey: priv, Subject: "mailto:a@b"},
	} {
		if _, err := NewWebPushProvider(cfg); err == nil {
			t.Errorf("%s: want a boot error", name)
		}
	}
	p, err := NewWebPushProvider(WebPushConfig{VapidPublicKey: pub, VapidPrivateKey: priv, Subject: "https://example.test/contact"})
	if err != nil || !p.Configured() || b64(p.VapidPublicKey()) != pub {
		t.Fatalf("valid config: %v", err)
	}
}

// TestWebPushEndpointPolicy ports WebPushEndpointTest: trusted hosts keep
// exact boundaries, every resolved address must be public, and a DNS outage is
// transient.
func TestWebPushEndpointPolicy(t *testing.T) {
	public, private := net.ParseIP("8.8.8.8"), net.ParseIP("127.0.0.1")
	mk := func(hosts []string, ips ...net.IP) *webPushEndpointPolicy {
		return &webPushEndpointPolicy{hosts: hosts, resolve: func(context.Context, string) ([]net.IP, error) { return ips, nil }}
	}
	ctx := context.Background()
	rej := func(p *webPushEndpointPolicy, endpoint string) string {
		r, err := p.rejection(ctx, endpoint)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	if r := rej(mk([]string{"fcm.googleapis.com"}, public), "https://fcm.googleapis.com/send/token"); r != "" {
		t.Fatalf("trusted host rejected: %s", r)
	}
	if rej(mk([]string{"fcm.googleapis.com"}, public, private), "https://fcm.googleapis.com/send/token") == "" {
		t.Fatal("one private address must reject")
	}
	if rej(mk([]string{"*.notify.windows.com"}, public), "https://evilenotify.windows.com/send/token") == "" {
		t.Fatal("wildcard must require a dot boundary")
	}
	if rej(mk([]string{"*.notify.windows.com"}, public), "https://notify.windows.com/send/token") == "" {
		t.Fatal("wildcard must not match its apex")
	}
	if r := rej(mk([]string{"*.notify.windows.com"}, public), "https://x.notify.windows.com/send/token"); r != "" {
		t.Fatalf("wildcard subdomain rejected: %s", r)
	}
	all := mk(DefaultWebPushEndpointHosts, public)
	for _, e := range []string{"http://127.0.0.1/metadata", "https://127.0.0.1/", "https://[::1]/", "https://169.254.169.254/",
		"https://attacker.invalid/", "https://fcm.googleapis.com.attacker.invalid/", "https://fcm.googleapis.com:8443/",
		"https://user:password@fcm.googleapis.com/", "https://fcm.googleapis.com/x#frag", "http://fcm.googleapis.com/", "not a url", "https:///x"} {
		if rej(all, e) == "" {
			t.Errorf("endpoint %q must be rejected", e)
		}
	}
	if r := rej(all, "https://FCM.googleapis.com:443/send/token"); r != "" {
		t.Errorf("explicit 443 and mixed case host: %s", r)
	}
	for _, ip := range []string{"10.1.2.3", "172.16.0.1", "192.168.1.1", "100.64.0.1", "0.0.0.0", "224.0.0.1", "198.51.100.1",
		"203.0.113.9", "::1", "fe80::1", "fc00::1", "2001:db8::1", "::ffff:127.0.0.1", "::"} {
		if isPublicIP(net.ParseIP(ip)) {
			t.Errorf("%s must not be public", ip)
		}
	}
	for _, ip := range []string{"8.8.8.8", "1.1.1.1", "2606:4700:4700::1111"} {
		if !isPublicIP(net.ParseIP(ip)) {
			t.Errorf("%s must be public", ip)
		}
	}
	if r := rej(mk([]string{"fcm.googleapis.com"}), "https://fcm.googleapis.com/x"); r == "" {
		t.Error("no addresses must reject")
	}
	outage := &webPushEndpointPolicy{hosts: []string{"fcm.googleapis.com"},
		resolve: func(context.Context, string) ([]net.IP, error) { return nil, errors.New("temporary DNS outage") }}
	if _, err := outage.rejection(ctx, "https://fcm.googleapis.com/x"); err == nil {
		t.Fatal("DNS outage must surface as an error")
	}
}

// TestWebPushSendEnforcesPolicy runs Send with the policy enabled.
func TestWebPushSendEnforcesPolicy(t *testing.T) {
	pub, priv, _ := vapidPair(t)
	var dnsFails bool
	p, err := NewWebPushProvider(WebPushConfig{VapidPublicKey: pub, VapidPrivateKey: priv, Subject: "mailto:a@b.test",
		Resolve: func(context.Context, string) ([]net.IP, error) {
			if dnsFails {
				return nil, errors.New("temporary DNS outage")
			}
			return []net.IP{net.ParseIP("127.0.0.1")}, nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	sub := newSubscription(t)
	for _, e := range []string{"http://127.0.0.1/metadata", "https://attacker.invalid/", "https://fcm.googleapis.com:8443/", "https://fcm.googleapis.com/x"} {
		if r := p.Send(context.Background(), sub.reg(e), &commonv1.Push{Title: "secret"}); r.Kind != Rejected || !r.TokenInvalid {
			t.Errorf("%s: %+v", e, r)
		}
	}
	dnsFails = true
	if r := p.Send(context.Background(), sub.reg("https://fcm.googleapis.com/x"), &commonv1.Push{Title: "secret"}); r.Kind != Retryable || r.TokenInvalid {
		t.Errorf("DNS outage must stay retryable without invalidating: %+v", r)
	}
}

// TestWebPushServiceInvalidatesGoneSubscription drives the real Service: a 410
// from the push service drops the session's web credential; a 503 retries.
func TestWebPushServiceInvalidatesGoneSubscription(t *testing.T) {
	var status = http.StatusServiceUnavailable
	var mu sync.Mutex
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		s := status
		mu.Unlock()
		w.WriteHeader(s)
	}))
	t.Cleanup(srv.Close)
	p, _ := newTestWebPush(t, srv)
	e := newEnv(t, envOpt{cfg: func(c *Config) { c.Providers = []Provider{p} }})
	cfg, err := e.svc.Public().GetPushConfig(context.Background(), &pushv1.GetPushConfigRequest{})
	if err != nil || len(cfg.Config.Supported) != 1 || cfg.Config.Supported[0] != pushv1.PushBackend_PUSH_BACKEND_WEB_PUSH ||
		string(cfg.Config.VapidPublicKey) != string(p.VapidPublicKey()) {
		t.Fatalf("GetPushConfig %+v %v", cfg, err)
	}
	sub := newSubscription(t)
	e.session(sid(1), nil, sub.reg(srv.URL+"/gone"))
	e.sendPush(sid(1), "hello", nil)
	e.idle()
	if len(e.regs(sid(1))) != 1 {
		t.Fatal("a retryable 503 must keep the credential")
	}
	mu.Lock()
	status = http.StatusGone
	mu.Unlock()
	e.advance(time.Minute)
	if got := e.regs(sid(1)); len(got) != 0 {
		t.Fatalf("410 must invalidate the subscription, %d credentials left", len(got))
	}
}
