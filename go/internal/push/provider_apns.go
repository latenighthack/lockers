package push

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"sync"
	"time"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
)

// APNSConfig configures token-based (.p8) APNs delivery. Port of
// ApnsConfig + ApnsPushProvider (pushy 0.15.4).
type APNSConfig struct {
	TeamID string
	KeyID  string
	// KeyPEM is the .p8 file contents; KeyPath is read when KeyPEM is empty.
	KeyPEM  []byte
	KeyPath string
	// Topic is the default apns-topic (a registration's own topic wins).
	// Default "com.latenighthack.lockers", like APNS_TOPIC.
	Topic string
	// ProductionURL / SandboxURL override the vendor hosts (tests).
	ProductionURL string
	SandboxURL    string
	// HTTPClient must speak HTTP/2 to the vendor. Default: a TLS transport
	// with ForceAttemptHTTP2.
	HTTPClient *http.Client
	// Now overrides time.Now (tests).
	Now func() time.Time
}

// Configured mirrors ApnsConfig.isConfigured (team, key id and key present).
func (c APNSConfig) Configured() bool {
	return c.TeamID != "" && c.KeyID != "" && (len(c.KeyPEM) > 0 || c.KeyPath != "")
}

const (
	apnsProductionHost = "https://api.push.apple.com"
	apnsSandboxHost    = "https://api.sandbox.push.apple.com"
	apnsDefaultTopic   = "com.latenighthack.lockers"
	// Pushy's default notification expiry (SimpleApnsPushNotification.DEFAULT_EXPIRATION_PERIOD).
	apnsExpiry = 24 * time.Hour
	// APNs rejects tokens older than one hour and throttles refreshes; pushy
	// renews well inside the hour.
	apnsTokenLifetime = 50 * time.Minute
)

var nonHex = regexp.MustCompile(`[^a-fA-F0-9]`)

// APNSProvider delivers to Apple devices over HTTP/2.
type APNSProvider struct {
	cfg    APNSConfig
	client *http.Client

	mu       sync.Mutex
	key      *ecdsa.PrivateKey
	loadErr  error
	loaded   bool
	token    string
	issuedAt time.Time
}

// NewAPNSProvider builds the provider. An unconfigured config yields a
// provider with Configured() == false (no key is read). A configured one
// loads and validates the key eagerly so misconfiguration fails at boot.
func NewAPNSProvider(cfg APNSConfig) (*APNSProvider, error) {
	if cfg.Topic == "" {
		cfg.Topic = apnsDefaultTopic
	}
	if cfg.ProductionURL == "" {
		cfg.ProductionURL = apnsProductionHost
	}
	if cfg.SandboxURL == "" {
		cfg.SandboxURL = apnsSandboxHost
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	p := &APNSProvider{cfg: cfg, client: cfg.HTTPClient}
	if p.client == nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.ForceAttemptHTTP2 = true
		p.client = &http.Client{Transport: tr}
	}
	if cfg.Configured() {
		if err := p.loadKey(); err != nil {
			return nil, err
		}
	}
	return p, nil
}

func (p *APNSProvider) loadKey() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.loaded {
		return p.loadErr
	}
	p.loaded = true
	raw := p.cfg.KeyPEM
	if len(raw) == 0 {
		var err error
		if raw, err = os.ReadFile(p.cfg.KeyPath); err != nil {
			p.loadErr = errors.New("push: apns: cannot read signing key file")
			return p.loadErr
		}
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		p.loadErr = errors.New("push: apns: signing key is not PEM")
		return p.loadErr
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		p.loadErr = errors.New("push: apns: signing key is not PKCS#8")
		return p.loadErr
	}
	ec, ok := parsed.(*ecdsa.PrivateKey)
	if !ok || ec.Curve.Params().BitSize != 256 {
		p.loadErr = errors.New("push: apns: signing key must be P-256")
		return p.loadErr
	}
	p.key = ec
	return nil
}

func (p *APNSProvider) Backend() Backend       { return BackendAPNS }
func (p *APNSProvider) Configured() bool       { return p.cfg.Configured() }
func (p *APNSProvider) VapidPublicKey() []byte { return nil }
func (p *APNSProvider) Close() error {
	p.client.CloseIdleConnections()
	return nil
}

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

// providerToken returns the cached ES256 JWT, minting a new one when stale.
func (p *APNSProvider) providerToken() (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.cfg.Now()
	if p.token != "" && now.Sub(p.issuedAt) < apnsTokenLifetime {
		return p.token, nil
	}
	if p.key == nil {
		return "", errors.New("apns key unavailable")
	}
	header, _ := json.Marshal(map[string]string{"alg": "ES256", "typ": "JWT", "kid": p.cfg.KeyID})
	claims, _ := json.Marshal(map[string]any{"iss": p.cfg.TeamID, "iat": now.Unix()})
	signing := b64(header) + "." + b64(claims)
	digest := sha256.Sum256([]byte(signing))
	r, s, err := ecdsa.Sign(rand.Reader, p.key, digest[:])
	if err != nil {
		return "", err
	}
	sig := make([]byte, 64)
	r.FillBytes(sig[:32])
	s.FillBytes(sig[32:])
	p.token, p.issuedAt = signing+"."+b64(sig), now
	return p.token, nil
}

func (p *APNSProvider) dropToken() {
	p.mu.Lock()
	p.token = ""
	p.mu.Unlock()
}

// apnsPayload is pushy's SimpleApnsPayloadBuilder output for a title/body.
func apnsPayload(push *commonv1.Push) []byte {
	alert := map[string]string{}
	if push.GetTitle() != "" {
		alert["title"] = push.GetTitle()
	}
	if push.GetBody() != "" {
		alert["body"] = push.GetBody()
	}
	aps := map[string]any{}
	if len(alert) > 0 {
		aps["alert"] = alert
	}
	out, _ := json.Marshal(map[string]any{"aps": aps})
	return out
}

// Send implements Provider. Request shape (matching pushy 0.15.4's default
// SimpleApnsPushNotification): POST /3/device/<sanitized token>, headers
// authorization: bearer <ES256 JWT kid/iss/iat>, apns-topic, apns-priority: 10,
// apns-expiration: now+24h (epoch seconds); no apns-push-type, apns-id or
// collapse id. Body {"aps":{"alert":{"title":..,"body":..}}}.
func (p *APNSProvider) Send(ctx context.Context, reg *pushv1.PushRegistration, push *commonv1.Push) Result {
	apns := reg.GetApns()
	if apns == nil {
		return Result{Kind: Rejected, Reason: "registration is not APNS"}
	}
	if len(apns.DeviceToken) == 0 {
		return Result{Kind: Rejected, Reason: "empty APNS device token", TokenInvalid: true}
	}
	if !p.Configured() || p.loadKey() != nil {
		return Result{Kind: Retryable, Reason: "APNS client unavailable"}
	}
	jwt, err := p.providerToken()
	if err != nil {
		return Result{Kind: Retryable, Reason: "APNS client unavailable"}
	}
	token := nonHex.ReplaceAllString(string(apns.DeviceToken), "")
	topic := apns.Topic
	if topic == "" {
		topic = p.cfg.Topic
	}
	base := p.cfg.SandboxURL
	if apns.Production {
		base = p.cfg.ProductionURL
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/3/device/"+token, bytes.NewReader(apnsPayload(push)))
	if err != nil {
		return Result{Kind: Rejected, Reason: "invalid APNS request"}
	}
	req.Header.Set("apns-expiration", strconv.FormatInt(p.cfg.Now().Add(apnsExpiry).Unix(), 10))
	req.Header.Set("apns-priority", "10")
	req.Header.Set("apns-topic", topic)
	req.Header.Set("authorization", "bearer "+jwt)

	resp, err := p.client.Do(req)
	if err != nil {
		// Never include err: transport errors embed the request URL (the device token).
		return Result{Kind: Retryable, Reason: transportReason("APNS", ctx, err)}
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode == http.StatusOK {
		return Result{Kind: Accepted}
	}
	var er struct {
		Reason    string `json:"reason"`
		Timestamp *int64 `json:"timestamp"`
	}
	_ = json.Unmarshal(body, &er)
	reason := er.Reason
	if reason == "" {
		reason = "HTTP " + strconv.Itoa(resp.StatusCode)
	}
	switch {
	case resp.StatusCode == http.StatusGone || er.Timestamp != nil:
		return Result{Kind: Rejected, Reason: reason, TokenInvalid: true}
	case er.Reason == "ExpiredProviderToken":
		p.dropToken()
		return Result{Kind: Retryable, Reason: reason}
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		return Result{Kind: Retryable, Reason: reason}
	}
	return Result{Kind: Rejected, Reason: reason}
}

// transportReason labels a transport failure without leaking URLs or tokens.
func transportReason(vendor string, ctx context.Context, err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded):
		return "Provider send deadline exceeded"
	case errors.Is(err, context.Canceled):
		return fmt.Sprintf("%s send canceled", vendor)
	}
	return vendor + " transport error"
}
