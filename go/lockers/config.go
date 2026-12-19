package lockers

import (
	"net/http"
	"time"

	"github.com/latenighthack/lockers/go/internal/push"
)

// StorageKind selects the storage backend.
type StorageKind string

const (
	StorageMemory   StorageKind = "memory"
	StorageSQLite   StorageKind = "sqlite"
	StoragePostgres StorageKind = "postgres"
)

// Limits mirror the Kotlin LockersConfig / ProtocolValidation values.
type Limits struct {
	// MaxMessageBytes caps each protobuf message (Kotlin MAX_ENVELOPE_BYTES, 8 MiB).
	MaxMessageBytes int
	// MaxLockerPayloadBytes is LOCKERS_MAX_LOCKER_BYTES (default 1 MiB).
	MaxLockerPayloadBytes int
}

// Config configures a Host.
type Config struct {
	Storage StorageKind // default memory
	DSN     string      // sqlite path or postgres URL; ignored for memory

	// ListenAddr and PrivilegedListenAddr are used by composition roots such as
	// lockersd; Host itself never listens.
	ListenAddr           string
	PrivilegedListenAddr string

	Limits Limits

	// Push configures vendor push delivery (see PushConfig).
	Push PushConfig

	// DisableDeliveryOutbox mirrors LOCKERS_DELIVERY_OUTBOX_ENABLED=false.
	DisableDeliveryOutbox bool

	// AdminToken guards PushAdmin/BroadcastAdmin/Cluster and extension Privileged
	// services (header x-admin-token); PeerToken guards SessionGateway/PushGateway/Room
	// (header x-lockers-peer-token). Empty means that surface rejects every call.
	AdminToken string
	PeerToken  string

	// AllowedOrigins enables credentialed CORS for browsers. Kotlin installs no CORS.
	AllowedOrigins []string
	// APIGatewayPaths also serves flattened /ws_ paths. Kotlin does not.
	APIGatewayPaths bool

	// Clock and Metrics default to the system clock and a no-op sink.
	Clock   Clock
	Metrics Metrics

	// Agents is the trusted LockerAgentRegistry (default NoAgents, as Kotlin's
	// LockerAgentRegistry.None). ExampleLockerAgent is the illustrative agent.
	Agents AgentRegistry

	// AccessPolicy, when set, marks keyspaces owner-only (see Access). It is
	// combined with every registered AccessPolicyProvider extension.
	AccessPolicy func(room []byte, keyspace int32) Access

	// Cluster, when set, runs this host as a node of a cluster sharing one
	// PostgreSQL database (see ClusterConfig and docs/go/CLUSTER.md).
	Cluster *ClusterConfig

	// MetricsHandler, when set, is served at /metrics on the public handler.
	MetricsHandler http.Handler
}

// PushAPNSConfig and PushFCMConfig configure the real vendor providers.
type (
	PushAPNSConfig    = push.APNSConfig
	PushFCMConfig     = push.FCMConfig
	PushWebPushConfig = push.WebPushConfig
)

// PushConfig mirrors the Kotlin APNS_*, FCM_CREDENTIALS_PATH and push dispatch
// settings. With no real provider configured the dev sink serves every backend
// (records attempts, sends nothing). Tokens and payloads are never logged.
type PushConfig struct {
	// APNS: APNS_TEAM_ID, APNS_KEY_ID, APNS_KEY_PATH (or KeyPEM), APNS_TOPIC.
	APNS PushAPNSConfig
	// FCM: FCM_CREDENTIALS_PATH (or CredentialsJSON).
	FCM PushFCMConfig
	// WebPush: WEBPUSH_VAPID_PUBLIC_KEY, WEBPUSH_VAPID_PRIVATE_KEY,
	// WEBPUSH_SUBJECT and WEBPUSH_ENDPOINT_HOSTS (RFC 8030/8291/8292).
	WebPush PushWebPushConfig
	// DisableSink turns off the dev sink: backends without a configured real
	// provider are then unsupported (not advertised, not drained).
	DisableSink bool
	// Dispatch knobs; zero values take the Kotlin defaults (5 attempts,
	// 1s..60s backoff, 32 sends per backend, 30s send timeout, 1024 pending
	// pushes per session).
	MaxAttempts               int
	BaseDelay, MaxDelay       time.Duration
	SendConcurrencyPerBackend int
	SendTimeout               time.Duration
	MaxPendingPerSession      int
	// WorkerDisabled makes this node enqueue-only (PUSH_WORKER_ENABLED=false).
	WorkerDisabled bool
}
