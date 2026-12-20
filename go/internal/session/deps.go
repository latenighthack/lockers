// Package session ports the Kotlin session service
// (server/.../services/session/v1: SessionServiceImpl, SessionRegistry,
// SessionOwnership, SessionProofVerifier, AuthorizedSessionServer).
//
// It serves WatchSession (create/open with sequence-key rotation, inbox replay
// from the durable inbox in bounded pages, live delivery, acks) and
// DestroySession (proof-guarded, including confirmation of an already
// committed destruction). Live delivery is event driven: the gateway accept
// path hands committed inbox rows to the Hub, and destruction closes streams
// through the Hub. Nothing polls.
package session

import (
	"context"
	"log/slog"
	"time"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	"github.com/latenighthack/lockers/go/internal/store"
)

// Clock is the subset of lockers.Clock the session layer needs.
type Clock interface{ Now() time.Time }

// NowMillis converts the clock to store time.
func NowMillis(c Clock) store.UnixMillis { return store.UnixMillis(c.Now().UnixMilli()) }

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

// SystemClock is the wall clock.
var SystemClock Clock = systemClock{}

// Metrics matches lockers.Metrics. Never pass session, room or event ids as
// labels.
type Metrics interface {
	Inc(name string, labels ...string)
	Observe(name string, value float64, labels ...string)
}

type noopMetrics struct{}

func (noopMetrics) Inc(string, ...string)              {}
func (noopMetrics) Observe(string, float64, ...string) {}

// NoopMetrics discards everything.
var NoopMetrics Metrics = noopMetrics{}

// Owner is the result of resolving which node hosts a session (Kotlin SessionOwner).
type Owner struct {
	// Local is true when this node owns the session's shard.
	Local bool
	// Address and Epoch redirect the client when Local is false.
	Address string
	Epoch   int64
}

// Ownership decides whether this node hosts a session's live stream and inbox
// (Kotlin SessionOwnership). The standalone host uses LocalOwnership.
type Ownership interface {
	Resolve(ctx context.Context, session store.SessionID) (Owner, error)
}

// LocalOwnership owns every session (Kotlin LocalSessionOwnership).
type LocalOwnership struct{}

// Resolve implements Ownership.
func (LocalOwnership) Resolve(context.Context, store.SessionID) (Owner, error) {
	return Owner{Local: true}, nil
}

// Registry tracks where a session's stream lives (Kotlin SessionRegistry).
// Claim-mode clusters publish gateway rows from AttachBeforeSnapshot so peers
// can route deliveries to this node. The standalone host uses NoopRegistry.
type Registry interface {
	// AttachBeforeSnapshot runs before the inbox replay starts; a failure
	// rejects the stream.
	AttachBeforeSnapshot(ctx context.Context, session store.SessionID) error
	// Detach runs when the registered stream ends.
	Detach(session store.SessionID)
	// RemoteSessions returns the sessions whose live stream has moved to
	// another node, so a gateway that just accepted them answers
	// RETRY_ROUTING and the sender re-resolves.
	RemoteSessions(ctx context.Context, sessions []store.SessionID) ([]store.SessionID, error)
}

// NoopRegistry is the single-node registry.
type NoopRegistry struct{}

func (NoopRegistry) AttachBeforeSnapshot(context.Context, store.SessionID) error { return nil }
func (NoopRegistry) Detach(store.SessionID)                                      {}
func (NoopRegistry) RemoteSessions(context.Context, []store.SessionID) ([]store.SessionID, error) {
	return nil, nil
}

// Config wires a Service.
type Config struct {
	Store     store.Store
	Hub       *Hub
	Clock     Clock
	Metrics   Metrics
	Ownership Ownership
	Registry  Registry
	Logger    *slog.Logger
	// Limits bound in-memory stream bookkeeping (MaxInboxEventsPerSess caps the
	// per-stream delivered-identity set, as Kotlin's pendingDelivered).
	Limits store.Limits
	// OnDestroyed runs after a committed destruction, after local streams were
	// closed. Cluster mode uses it to wake other nodes.
	OnDestroyed func(session store.SessionID)
	// InFlight bounds the unacknowledged deliveries on one stream; zero fields
	// take DefaultInFlight.
	InFlight InFlight
}

// InFlight is the per-stream window of delivered-but-unacknowledged work.
// Further events stay in the durable inbox and are sent as acks free room, so
// a slow client sees a bounded number of frames regardless of transport
// buffering (clients queue about 64 response frames).
type InFlight struct {
	Frames int // event frames with at least one unacknowledged event
	Events int
	Bytes  int
}

// DefaultInFlight leaves room under a 64-frame client queue for the ack
// confirmations (one per client ack frame) and pongs that share it.
var DefaultInFlight = InFlight{Frames: 24, Events: 1024, Bytes: 16 << 20}

func (f InFlight) withDefaults() InFlight {
	if f.Frames <= 0 {
		f.Frames = DefaultInFlight.Frames
	}
	if f.Events <= 0 {
		f.Events = DefaultInFlight.Events
	}
	if f.Bytes <= 0 {
		f.Bytes = DefaultInFlight.Bytes
	}
	return f
}

func (c *Config) defaults() {
	c.InFlight = c.InFlight.withDefaults()
	if c.Clock == nil {
		c.Clock = SystemClock
	}
	if c.Metrics == nil {
		c.Metrics = NoopMetrics
	}
	if c.Ownership == nil {
		c.Ownership = LocalOwnership{}
	}
	if c.Registry == nil {
		c.Registry = NoopRegistry{}
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Hub == nil {
		c.Hub = NewHub()
	}
	if c.Limits == (store.Limits{}) {
		c.Limits = store.DefaultLimits()
	}
}

// Protocol bounds (Kotlin ProtocolValidation / SessionServiceImpl).
const (
	MaxEnvelopeBytes   = 8 * 1024 * 1024
	MaxFirstFrameBytes = 4096
	MaxAckFrameBytes   = 128 * 1024
	MaxAcksPerFrame    = 256
	ReplayPageSize     = 64
	// replayOverhead is reserved per frame for the envelope (Kotlin starts each
	// chunk at 1024 bytes).
	replayOverhead = 1024
	// perEventOverhead is Kotlin's per-event framing allowance.
	perEventOverhead = 16
)

// DecodeEntry decodes an inbox row's payload (an encoded common.v1.Event).
func DecodeEntry(e store.InboxEntry) (*commonv1.Event, error) {
	ev := &commonv1.Event{}
	if err := unmarshal(e.Payload, ev); err != nil {
		return nil, err
	}
	return ev, nil
}
