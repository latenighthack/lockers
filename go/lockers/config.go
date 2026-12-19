package lockers

import (
	"net/http"
	"time"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/latenighthack/lockers/go/internal/push"
)

// StorageKind selects the storage backend.
type StorageKind string

const (
	StorageMemory   StorageKind = "memory"
	StorageSQLite   StorageKind = "sqlite"
	StoragePostgres StorageKind = "postgres"
)

// Limits mirror the Kotlin LockersConfig / ServerResourceLimits / ProtocolValidation
// values. A zero field takes the Kotlin default (see DefaultLimits), so the
// zero Limits is the Kotlin configuration; New validates the result with
// the Kotlin ServerResourceLimits invariants (see Limits.Validate).
//
// Each field names its Kotlin environment variable. Fixed protocol bounds that
// Kotlin does not make configurable (64 items per batch, page size 64, the 8 MiB
// envelope) are not fields here.
type Limits struct {
	// MaxMessageBytes caps each protobuf message (Kotlin MAX_ENVELOPE_BYTES, 8 MiB).
	MaxMessageBytes int
	// MaxLockerPayloadBytes is LOCKERS_MAX_LOCKER_BYTES (default 1 MiB).
	MaxLockerPayloadBytes int

	// RoomWritesPerSecond and RoomWriteBurst are LOCKERS_ROOM_WRITES_PER_SEC
	// (default 50) and LOCKERS_ROOM_WRITE_BURST (default 100). A negative
	// RoomWritesPerSecond disables the per-room write limiter (Kotlin: <= 0).
	RoomWritesPerSecond int64
	RoomWriteBurst      int64

	// Read and CPU admission: LOCKERS_ROOM_READS_PER_SEC (100),
	// LOCKERS_ROOM_READ_BURST (200), LOCKERS_READS_PER_SEC (1000),
	// LOCKERS_READ_BURST (2000), LOCKERS_CPU_UNITS_PER_SEC (2000),
	// LOCKERS_CPU_BURST (4000), LOCKERS_MAX_READ_ROOM_BUCKETS (4096).
	RoomReadsPerSecond      int64
	RoomReadBurst           int64
	GlobalReadsPerSecond    int64
	GlobalReadBurst         int64
	GlobalCPUUnitsPerSecond int64
	GlobalCPUBurst          int64
	MaxTrackedReadRooms     int64

	// Snapshots: LOCKERS_MAX_SNAPSHOT_LOCKERS (10000), LOCKERS_MAX_SNAPSHOT_BYTES
	// (64 MiB), LOCKERS_MAX_SNAPSHOT_LEASES (128), LOCKERS_MAX_ROOM_SNAPSHOT_LEASES
	// (4), LOCKERS_MAX_RETAINED_SNAPSHOT_BYTES (256 MiB), LOCKERS_SNAPSHOT_LEASE_MS
	// (60000), LOCKERS_MAX_LEGACY_SNAPSHOT_LOCKERS (1024, the GetAllLockers cap).
	MaxSnapshotLockers       int64
	MaxSnapshotBytes         int64
	MaxSnapshotLeases        int64
	MaxSnapshotLeasesPerRoom int64
	MaxSnapshotRetainedBytes int64
	SnapshotLeaseMillis      int64
	MaxLegacySnapshotLockers int64

	// Sessions and proofs: LOCKERS_MAX_SESSIONS (100000),
	// LOCKERS_MAX_RESERVED_SESSION_IDS (1000000), LOCKERS_MAX_PROOFS (1000000),
	// LOCKERS_MAX_SESSION_PROOFS (4096).
	MaxSessions                    int64
	MaxReservedSessionIDs          int64
	MaxOutstandingProofs           int64
	MaxOutstandingProofsPerSession int64

	// Inbox: LOCKERS_MAX_INBOX_EVENTS (1000000), LOCKERS_MAX_SESSION_INBOX_EVENTS
	// (10000), LOCKERS_MAX_INBOX_BYTES (1 GiB), LOCKERS_MAX_SESSION_INBOX_BYTES
	// (64 MiB), LOCKERS_MAX_INBOX_RECEIPTS (10000000),
	// LOCKERS_MAX_SESSION_INBOX_RECEIPTS (1000000).
	MaxInboxEvents             int64
	MaxInboxEventsPerSession   int64
	MaxInboxBytes              int64
	MaxInboxBytesPerSession    int64
	MaxInboxReceipts           int64
	MaxInboxReceiptsPerSession int64

	// Quotas: LOCKERS_MAX_ROOM_CLAIMS (1000000; Go bounds the closest object,
	// owned work partitions), LOCKERS_MAX_STORED_LOCKERS (1000000),
	// LOCKERS_MAX_ROOM_LOCKERS (100000), LOCKERS_MAX_LOCK_HISTORY (1000000),
	// LOCKERS_MAX_ROOM_LOCK_HISTORY (10000).
	MaxRoomClaims     int64
	MaxLockers        int64
	MaxLockersPerRoom int64
	MaxLocks          int64
	MaxLocksPerRoom   int64

	// Subscriptions: LOCKERS_MAX_SUBSCRIPTIONS (1000000),
	// LOCKERS_MAX_SESSION_SUBSCRIPTIONS (10000), LOCKERS_MAX_ROOM_SUBSCRIPTIONS
	// (1024, at most 1024), LOCKERS_MAX_SUBSCRIPTION_INTENTS (1000000),
	// LOCKERS_MAX_SESSION_SUBSCRIPTION_INTENTS (10000).
	MaxSubscriptions                 int64
	MaxSubscriptionsPerSession       int64
	MaxSubscriptionsPerRoom          int64
	MaxSubscriptionIntents           int64
	MaxSubscriptionIntentsPerSession int64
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

	// Telemetry enables OpenTelemetry tracing (off by default; see TelemetryConfig).
	Telemetry TelemetryConfig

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

// TelemetryConfig enables optional OpenTelemetry tracing. The zero value is
// disabled: no wrapper is installed and no span is created.
//
// When TracerProvider is set the host extracts W3C trace context (traceparent
// and tracestate, as Kotlin does, from headers and from a websocket upgrade's
// query) on every RPC route of Handler and PrivilegedHandler, runs each RPC in
// a SERVER span named "<service>/<method>", wraps every read-write storage
// transaction (the commit path) in a "lockers.commit" child span, and records
// delivery outcomes as "lockers.delivery" spans.
//
// Privacy: spans carry no peer labels, payloads or object capabilities and no
// session, room, locker, write-request or delivery identifiers, hashed or
// not. Attributes are limited to rpc.system, rpc.service, rpc.method,
// rpc.grpc.status_code, lockers.transport, lockers.queue, lockers.outcome and
// lockers.events (a count). Error messages are never recorded.
type TelemetryConfig struct {
	// TracerProvider turns tracing on. Use the application's SDK provider.
	TracerProvider trace.TracerProvider
	// Propagator extracts the remote parent; the default is W3C trace context.
	Propagator propagation.TextMapPropagator
}
