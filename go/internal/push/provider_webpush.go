package push

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
)

// DefaultWebPushEndpointHosts are the operator-trusted push services of the
// Kotlin WebPushConfig (a leading "*." matches subdomains only).
var DefaultWebPushEndpointHosts = []string{
	"fcm.googleapis.com", "updates.push.services.mozilla.com", "web.push.apple.com", "*.notify.windows.com",
}

// WebPushConfig configures Web Push delivery (RFC 8030 + VAPID RFC 8292 +
// payload encryption RFC 8291). Port of WebPushConfig + WebPushProvider.
type WebPushConfig struct {
	// VapidPublicKey is the base64url 65-octet uncompressed P-256 point and
	// VapidPrivateKey the base64url 32-octet scalar (WEBPUSH_VAPID_PUBLIC_KEY,
	// WEBPUSH_VAPID_PRIVATE_KEY). Subject is the VAPID "sub" claim, a mailto:
	// or https:// URL (WEBPUSH_SUBJECT). All three enable the backend.
	VapidPublicKey  string
	VapidPrivateKey string
	Subject         string
	// EndpointHosts are the trusted push services (WEBPUSH_ENDPOINT_HOSTS);
	// empty takes DefaultWebPushEndpointHosts.
	EndpointHosts []string
	// HTTPClient overrides the default client (tests). The default client
	// never follows redirects and refuses to connect to non-public addresses
	// at dial time, so a DNS answer cannot change between check and use.
	HTTPClient *http.Client
	// Resolve overrides DNS resolution for the endpoint policy (tests).
	Resolve func(ctx context.Context, host string) ([]net.IP, error)
	// Now overrides time.Now (tests).
	Now func() time.Time
}

// Configured mirrors WebPushConfig.isConfigured.
func (c WebPushConfig) Configured() bool {
	return strings.TrimSpace(c.VapidPublicKey) != "" && strings.TrimSpace(c.VapidPrivateKey) != "" && strings.TrimSpace(c.Subject) != ""
}

const (
	// webPushTTL is the library default (2419200 s = 28 days) the Kotlin
	// provider sends as the RFC 8030 TTL header. It sets no Urgency or Topic.
	webPushTTL = 2419200
	// webPushJWTLifetime is the library's VAPID token lifetime (12 h).
	webPushJWTLifetime = 43200
)

// WebPushProvider delivers to browsers through their push service.
type WebPushProvider struct {
	cfg     WebPushConfig
	client  *http.Client
	policy  *webPushEndpointPolicy
	vapid   *ecdsa.PrivateKey
	appKey  []byte // 65-octet application server key
	appKeyB string
	// skipPolicy bypasses the endpoint policy (in-package tests against a
	// loopback fake push service).
	skipPolicy bool
}

// NewWebPushProvider builds the provider. An unconfigured config yields a
// provider with Configured() == false. A configured one validates the VAPID
// key pair and subject eagerly so misconfiguration fails at boot.
func NewWebPushProvider(cfg WebPushConfig) (*WebPushProvider, error) {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	hosts := cfg.EndpointHosts
	if len(hosts) == 0 {
		hosts = DefaultWebPushEndpointHosts
	}
	p := &WebPushProvider{cfg: cfg, client: cfg.HTTPClient}
	resolve := cfg.Resolve
	if resolve == nil {
		resolve = func(ctx context.Context, host string) ([]net.IP, error) {
			return net.DefaultResolver.LookupIP(ctx, "ip", host)
		}
	}
	p.policy = &webPushEndpointPolicy{hosts: normalizeHosts(hosts), resolve: resolve}
	if p.client == nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		dialer := &net.Dialer{Timeout: 10 * time.Second}
		tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			ips, err := resolve(ctx, host)
			if err != nil {
				return nil, err
			}
			if len(ips) == 0 {
				return nil, errors.New("push: web push endpoint has no address")
			}
			for _, ip := range ips {
				if !isPublicIP(ip) {
					return nil, errNonPublicEndpoint
				}
			}
			// Dial the address that was just validated.
			return dialer.DialContext(ctx, network, net.JoinHostPort(ips[0].String(), port))
		}
		p.client = &http.Client{Transport: tr}
	}
	// A redirect would leave the trusted host list.
	p.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if !cfg.Configured() {
		return p, nil
	}
	if !strings.HasPrefix(cfg.Subject, "mailto:") && !strings.HasPrefix(cfg.Subject, "https://") {
		return nil, errors.New("push: web push subject must start with mailto: or https://")
	}
	pub, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(strings.TrimSpace(cfg.VapidPublicKey), "="))
	if err != nil || len(pub) != 65 {
		return nil, errors.New("push: web push VAPID public key must be a base64url 65-octet P-256 point")
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(strings.TrimSpace(cfg.VapidPrivateKey), "="))
	if err != nil || len(raw) != 32 {
		return nil, errors.New("push: web push VAPID private key must be a base64url 32-octet scalar")
	}
	key, err := ecdsa.ParseRawPrivateKey(elliptic.P256(), raw)
	if err != nil {
		return nil, errors.New("push: web push VAPID private key is not a valid P-256 scalar")
	}
	if derived, err := key.PublicKey.Bytes(); err != nil || !bytes.Equal(derived, pub) {
		return nil, errors.New("push: web push VAPID keys are not a pair")
	}
	p.vapid, p.appKey, p.appKeyB = key, pub, b64(pub)
	return p, nil
}

func (p *WebPushProvider) Backend() Backend { return BackendWebPush }
func (p *WebPushProvider) Configured() bool { return p.cfg.Configured() }

// VapidPublicKey is the 65-octet application server key browsers subscribe with.
func (p *WebPushProvider) VapidPublicKey() []byte {
	if p.appKey == nil {
		return nil
	}
	return append([]byte(nil), p.appKey...)
}

func (p *WebPushProvider) Close() error {
	p.client.CloseIdleConnections()
	return nil
}

// vapidJWT mints the ES256 VAPID token (RFC 8292) with the library's claim
// layout {"sub","aud","exp"}.
func (p *WebPushProvider) vapidJWT(audience string, now time.Time) (string, error) {
	header := `{"alg":"ES256","typ":"JWT"}`
	claims := `{"sub":` + jsonString(p.cfg.Subject) + `,"aud":` + jsonString(audience) + `,"exp":` +
		strconv.FormatInt(now.Unix()+webPushJWTLifetime, 10) + `}`
	signing := b64([]byte(header)) + "." + b64([]byte(claims))
	digest := sha256.Sum256([]byte(signing))
	r, s, err := ecdsa.Sign(rand.Reader, p.vapid, digest[:])
	if err != nil {
		return "", err
	}
	sig := make([]byte, 64)
	r.FillBytes(sig[:32])
	s.FillBytes(sig[32:])
	return signing + "." + b64(sig), nil
}

// webPushBody is the plaintext the Kotlin provider encrypts.
func webPushBody(push *commonv1.Push) []byte {
	return []byte(`{"title":` + jsonString(push.GetTitle()) + `,"body":` + jsonString(push.GetBody()) + `}`)
}

// jsonString mirrors the Kotlin encoder: only quote, backslash and C0
// controls are escaped; everything else (including non-ASCII) stays raw UTF-8.
func jsonString(v string) string {
	var sb strings.Builder
	sb.Grow(len(v) + 2)
	sb.WriteByte('"')
	for _, c := range v {
		switch c {
		case '"':
			sb.WriteString(`\"`)
		case '\\':
			sb.WriteString(`\\`)
		case '\n':
			sb.WriteString(`\n`)
		case '\r':
			sb.WriteString(`\r`)
		case '\t':
			sb.WriteString(`\t`)
		default:
			if c < ' ' {
				fmt.Fprintf(&sb, `\u%04x`, c)
			} else {
				sb.WriteRune(c)
			}
		}
	}
	sb.WriteByte('"')
	return sb.String()
}

// Send implements Provider with the Kotlin classification:
//   - an endpoint outside the trusted host list, not HTTPS/443, carrying
//     credentials or a fragment, or resolving to a non-public address is
//     Rejected and invalidates the subscription; a DNS failure is Retryable;
//   - 200/201/202 is Accepted; 404 and 410 mean the subscription is gone
//     (Rejected, TokenInvalid);
//   - every other status (401/403 VAPID refusal, 400, 413, 429, 5xx) and every
//     transport failure is Retryable.
//
// Request: POST <endpoint> with Authorization "vapid t=<ES256 JWT>, k=<app
// key>", Content-Encoding aes128gcm, Content-Type application/octet-stream
// and TTL 2419200; no Urgency or Topic header. The body is the RFC 8291
// encryption of {"title":..,"body":..}.
func (p *WebPushProvider) Send(ctx context.Context, reg *pushv1.PushRegistration, push *commonv1.Push) Result {
	web := reg.GetWebPush()
	if web == nil {
		return Result{Kind: Rejected, Reason: "registration is not web push"}
	}
	if !p.skipPolicy {
		reason, err := p.policy.rejection(ctx, web.Endpoint)
		if err != nil {
			return Result{Kind: Retryable, Reason: "web push endpoint DNS unavailable"}
		}
		if reason != "" {
			return Result{Kind: Rejected, Reason: reason, TokenInvalid: true}
		}
	}
	if !p.Configured() || p.vapid == nil {
		return Result{Kind: Retryable, Reason: "web push service unavailable"}
	}
	u, err := url.Parse(web.Endpoint)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return Result{Kind: Rejected, Reason: "invalid web push endpoint", TokenInvalid: true}
	}
	body, err := encryptWebPush(webPushBody(push), web.P256Dh, web.Auth, nil, nil)
	switch {
	case errors.Is(err, errWebPushTooBig):
		return Result{Kind: Rejected, Reason: "web push payload too large"}
	case err != nil:
		// A malformed p256dh/auth can never encrypt: the registration is unusable.
		return Result{Kind: Rejected, Reason: "invalid web push subscription keys", TokenInvalid: true}
	}
	jwt, err := p.vapidJWT(u.Scheme+"://"+u.Host, p.cfg.Now())
	if err != nil {
		return Result{Kind: Retryable, Reason: "web push service unavailable"}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, web.Endpoint, bytes.NewReader(body))
	if err != nil {
		return Result{Kind: Rejected, Reason: "invalid web push endpoint", TokenInvalid: true}
	}
	req.Header.Set("Authorization", "vapid t="+jwt+", k="+p.appKeyB)
	req.Header.Set("Content-Encoding", "aes128gcm")
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("TTL", strconv.Itoa(webPushTTL))

	resp, err := p.client.Do(req)
	if err != nil {
		// Never include err: it embeds the endpoint URL (a capability).
		return Result{Kind: Retryable, Reason: transportReason("web push", ctx, err)}
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	switch resp.StatusCode {
	case http.StatusOK, http.StatusCreated, http.StatusAccepted:
		return Result{Kind: Accepted}
	case http.StatusNotFound, http.StatusGone:
		return Result{Kind: Rejected, Reason: "subscription expired", TokenInvalid: true}
	case http.StatusUnauthorized, http.StatusForbidden:
		return Result{Kind: Retryable, Reason: "web push authentication failed: HTTP " + strconv.Itoa(resp.StatusCode)}
	case http.StatusBadGateway, http.StatusServiceUnavailable:
		return Result{Kind: Retryable, Reason: "web push service unavailable: HTTP " + strconv.Itoa(resp.StatusCode)}
	}
	return Result{Kind: Retryable, Reason: "web push unexpected response: HTTP " + strconv.Itoa(resp.StatusCode)}
}

// ---------- endpoint policy (WebPushEndpointPolicy.kt) ----------

var errNonPublicEndpoint = errors.New("push: web push endpoint resolves to a non-public address")

type webPushEndpointPolicy struct {
	hosts   []string
	resolve func(ctx context.Context, host string) ([]net.IP, error)
}

func normalizeHosts(in []string) []string {
	out := make([]string, 0, len(in))
	for _, h := range in {
		if h = strings.ToLower(strings.TrimSpace(h)); h != "" {
			out = append(out, h)
		}
	}
	return out
}

// rejection returns a non-empty reason when the endpoint may not be used, or
// an error when DNS could not answer (transient).
func (w *webPushEndpointPolicy) rejection(ctx context.Context, endpoint string) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return "invalid web push endpoint", nil
	}
	host := strings.ToLower(u.Hostname())
	if host == "" {
		return "web push endpoint requires a host", nil
	}
	if u.Scheme != "https" || (u.Port() != "" && u.Port() != "443") || u.User != nil || u.Fragment != "" || strings.Contains(endpoint, "#") {
		return "web push endpoint requires HTTPS on port 443 without credentials or fragment", nil
	}
	trusted := false
	for _, t := range w.hosts {
		if host == t || (strings.HasPrefix(t, "*.") && strings.HasSuffix(host, t[1:]) && host != t[2:]) {
			trusted = true
			break
		}
	}
	if !trusted {
		return "web push endpoint host is not a trusted push service", nil
	}
	ips, err := w.resolve(ctx, host)
	if err != nil {
		return "", err
	}
	if len(ips) == 0 {
		return "web push endpoint resolves to a non-public address", nil
	}
	for _, ip := range ips {
		if !isPublicIP(ip) {
			return "web push endpoint resolves to a non-public address", nil
		}
	}
	return "", nil
}

// isPublicIP ports WebPushEndpointPolicy.isPublic: it refuses loopback,
// link-local, site-local, multicast, unspecified, private, shared (CGNAT),
// documentation and reserved ranges.
func isPublicIP(ip net.IP) bool {
	if ip4 := ip.To4(); ip4 != nil {
		a, c, d := ip4[0], ip4[1], ip4[2]
		switch {
		case a == 0, a == 10, a == 127, a >= 224:
		case a == 100 && c >= 64 && c <= 127:
		case a == 169 && c == 254:
		case a == 172 && c >= 16 && c <= 31:
		case a == 192 && (c == 168 || c == 0 || c == 2):
		case a == 198 && (c == 18 || c == 19 || (c == 51 && d == 100)):
		case a == 203 && c == 0 && d == 113:
		default:
			return true
		}
		return false
	}
	ip16 := ip.To16()
	if ip16 == nil || ip.IsUnspecified() || ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsMulticast() {
		return false
	}
	switch {
	case ip16[0]&0xfe == 0xfc: // unique local fc00::/7
	case ip16[0] == 0x20 && ip16[1] == 0x01 && ip16[2] == 0x0d && ip16[3] == 0xb8: // documentation
	case isZero(ip16[:12]): // IPv4-compatible
	default:
		return true
	}
	return false
}

func isZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}
