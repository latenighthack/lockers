package push

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/jwt"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
)

// FCMConfig configures FCM HTTP v1 delivery with a service-account key.
type FCMConfig struct {
	// CredentialsJSON is the service-account key; CredentialsPath is read when
	// it is empty (FCM_CREDENTIALS_PATH in Kotlin).
	CredentialsJSON []byte
	CredentialsPath string
	// Endpoint overrides https://fcm.googleapis.com (tests).
	Endpoint string
	// HTTPClient is used for both FCM and the OAuth token exchange.
	HTTPClient *http.Client
}

// Configured mirrors FcmConfig.isConfigured.
func (c FCMConfig) Configured() bool { return len(c.CredentialsJSON) > 0 || c.CredentialsPath != "" }

const (
	fcmDefaultEndpoint = "https://fcm.googleapis.com"
	fcmScope           = "https://www.googleapis.com/auth/firebase.messaging"
)

// FCMProvider delivers to Android devices via the FCM HTTP v1 API.
type FCMProvider struct {
	cfg       FCMConfig
	client    *http.Client
	projectID string
	tokens    oauth2.TokenSource
}

// NewFCMProvider builds the provider, parsing the service account eagerly when
// configured. Tokens are minted lazily and cached until expiry.
func NewFCMProvider(cfg FCMConfig) (*FCMProvider, error) {
	if cfg.Endpoint == "" {
		cfg.Endpoint = fcmDefaultEndpoint
	}
	p := &FCMProvider{cfg: cfg, client: cfg.HTTPClient}
	if p.client == nil {
		p.client = &http.Client{}
	}
	if !cfg.Configured() {
		return p, nil
	}
	raw := cfg.CredentialsJSON
	if len(raw) == 0 {
		var err error
		if raw, err = os.ReadFile(cfg.CredentialsPath); err != nil {
			return nil, errors.New("push: fcm: cannot read credentials file")
		}
	}
	var meta struct {
		Type         string `json:"type"`
		ProjectID    string `json:"project_id"`
		PrivateKeyID string `json:"private_key_id"`
		PrivateKey   string `json:"private_key"`
		ClientEmail  string `json:"client_email"`
		TokenURI     string `json:"token_uri"`
	}
	if json.Unmarshal(raw, &meta) != nil || meta.ProjectID == "" || meta.PrivateKey == "" ||
		meta.ClientEmail == "" || (meta.Type != "" && meta.Type != "service_account") {
		return nil, errors.New("push: fcm: credentials must be a service-account key")
	}
	if block, _ := pem.Decode([]byte(meta.PrivateKey)); block == nil {
		return nil, errors.New("push: fcm: service-account private_key is not PEM")
	} else if _, err := x509.ParsePKCS8PrivateKey(block.Bytes); err != nil {
		return nil, errors.New("push: fcm: service-account private_key is not PKCS#8")
	}
	if meta.TokenURI == "" {
		meta.TokenURI = "https://oauth2.googleapis.com/token"
	}
	jc := &jwt.Config{Email: meta.ClientEmail, PrivateKey: []byte(meta.PrivateKey), PrivateKeyID: meta.PrivateKeyID,
		Scopes: []string{fcmScope}, TokenURL: meta.TokenURI}
	p.projectID = meta.ProjectID
	ctx := context.WithValue(context.Background(), oauth2.HTTPClient, p.client)
	p.tokens = oauth2.ReuseTokenSource(nil, jc.TokenSource(ctx))
	return p, nil
}

func (p *FCMProvider) Backend() Backend       { return BackendFCM }
func (p *FCMProvider) Configured() bool       { return p.cfg.Configured() }
func (p *FCMProvider) VapidPublicKey() []byte { return nil }
func (p *FCMProvider) Close() error {
	p.client.CloseIdleConnections()
	return nil
}

// Send implements Provider. Request shape (matching Firebase Admin SDK 9.4.3):
// POST {endpoint}/v1/projects/{project_id}/messages:send with
// Authorization: Bearer <OAuth2 access token>, X-GOOG-API-FORMAT-VERSION: 2,
// Content-Type: application/json; charset=UTF-8 and body
// {"message":{"token":..,"notification":{"title":..,"body":..}}} (empty title or
// body omitted; no android/apns overrides, so no priority or collapse key).
func (p *FCMProvider) Send(ctx context.Context, reg *pushv1.PushRegistration, push *commonv1.Push) Result {
	fcm := reg.GetFcm()
	if fcm == nil {
		return Result{Kind: Rejected, Reason: "registration is not FCM"}
	}
	if fcm.RegistrationToken == "" {
		return Result{Kind: Rejected, Reason: "empty FCM registration token", TokenInvalid: true}
	}
	if !p.Configured() || p.tokens == nil {
		return Result{Kind: Retryable, Reason: "FCM client unavailable"}
	}
	tok, err := p.tokens.Token()
	if err != nil {
		return Result{Kind: Retryable, Reason: "FCM auth unavailable"}
	}
	notification := map[string]string{}
	if push.GetTitle() != "" {
		notification["title"] = push.GetTitle()
	}
	if push.GetBody() != "" {
		notification["body"] = push.GetBody()
	}
	body, _ := json.Marshal(map[string]any{"message": map[string]any{
		"token": fcm.RegistrationToken, "notification": notification}})
	url := p.cfg.Endpoint + "/v1/projects/" + p.projectID + "/messages:send"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return Result{Kind: Rejected, Reason: "invalid FCM request"}
	}
	req.Header.Set("Authorization", "Bearer "+tok.AccessToken)
	req.Header.Set("Content-Type", "application/json; charset=UTF-8")
	req.Header.Set("X-GOOG-API-FORMAT-VERSION", "2")
	req.Header.Set("X-Firebase-Client", "lockers-go/1")

	resp, err := p.client.Do(req)
	if err != nil {
		return Result{Kind: Retryable, Reason: transportReason("FCM", ctx, err)}
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return Result{Kind: Accepted}
	}
	return classifyFCM(resp.StatusCode, raw)
}

// classifyFCM is FcmPushProvider.mapError over the v1 error envelope.
func classifyFCM(status int, body []byte) Result {
	var env struct {
		Error struct {
			Status  string `json:"status"`
			Details []struct {
				Type      string `json:"@type"`
				ErrorCode string `json:"errorCode"`
			} `json:"details"`
		} `json:"error"`
	}
	_ = json.Unmarshal(body, &env)
	code := ""
	for _, d := range env.Error.Details {
		if d.ErrorCode != "" {
			code = d.ErrorCode
			break
		}
	}
	switch code {
	case "UNREGISTERED", "SENDER_ID_MISMATCH":
		return Result{Kind: Rejected, Reason: code, TokenInvalid: true}
	case "INVALID_ARGUMENT", "THIRD_PARTY_AUTH_ERROR":
		return Result{Kind: Rejected, Reason: code}
	case "UNAVAILABLE", "INTERNAL", "QUOTA_EXCEEDED":
		return Result{Kind: Retryable, Reason: code}
	}
	reason := env.Error.Status
	if reason == "" {
		reason = "FCM error HTTP " + strconv.Itoa(status)
	}
	return Result{Kind: Retryable, Reason: reason}
}
