package lockers

import "net/http"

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

	// MetricsHandler, when set, is served at /metrics on the public handler.
	MetricsHandler http.Handler
}
