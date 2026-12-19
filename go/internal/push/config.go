package push

import (
	"errors"
	"time"

	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/store"
)

// Config tunes the dispatcher. Zero values take the Kotlin defaults
// (PushRetryPolicy / PushDispatchConfig / PushRetentionPolicy).
type Config struct {
	// MaxAttempts is the total number of delivery attempts before a push is
	// dead-lettered (default 5). BaseDelay doubles per attempt up to MaxDelay
	// (default 1s .. 60s); the exponent is capped at 6 like Kotlin.
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
	// SendConcurrencyPerBackend caps concurrent provider calls per backend
	// (default 32, max 256).
	SendConcurrencyPerBackend int
	// SendTimeout bounds one provider call (default 30s).
	SendTimeout time.Duration
	// WorkerDisabled makes this node enqueue-only (API replica).
	WorkerDisabled bool
	// RetryWindow is how long automatic retry may continue (default 30d);
	// CompletedRetention keeps identity-deduplicated completions (default 31d).
	RetryWindow        time.Duration
	CompletedRetention time.Duration
	// MaxPendingPerSession caps undelivered pushes per session (default 1024).
	MaxPendingPerSession int
	// Providers are the backends this node can send to. A backend without a
	// configured provider is not advertised by GetPushConfig and is not drained
	// by this node.
	Providers []Provider
	// WorkerID identifies this node's leases (default random).
	WorkerID string
	// Clock drives the push scheduler (sched.Worker timers) and due times.
	Clock   sched.Clock
	Metrics Metrics
	// Fence (cluster) makes push partitions ownership-assigned: Start
	// assigns nothing, the cluster Assigns/Releases each push partition on
	// its single owner (Partitions lists them), and every claim carries the
	// partition's fence so a deposed owner never claims a push. OnOwnerLost
	// is told when a fenced claim was refused.
	Fence       func(partition string) (store.Fence, bool)
	OnOwnerLost func(partition string)
	// Authorizer verifies session proofs on RegisterSession/UnregisterSession.
	// The default verifies against the store's session keys.
	Authorizer ProofAuthorizer
}

const (
	maxBackoffShift = 6
	leaseDuration   = 30 * time.Second
	heartbeat       = 10 * time.Second
)

func (c *Config) setDefaults() error {
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 5
	}
	if c.BaseDelay <= 0 {
		c.BaseDelay = time.Second
	}
	if c.MaxDelay <= 0 {
		c.MaxDelay = 60 * time.Second
	}
	if c.SendConcurrencyPerBackend <= 0 {
		c.SendConcurrencyPerBackend = 32
	}
	if c.SendConcurrencyPerBackend > 256 {
		return errors.New("push: SendConcurrencyPerBackend must be <= 256")
	}
	if c.SendTimeout <= 0 {
		c.SendTimeout = 30 * time.Second
	}
	if c.RetryWindow <= 0 {
		c.RetryWindow = 30 * 24 * time.Hour
	}
	if c.CompletedRetention <= 0 {
		c.CompletedRetention = 31 * 24 * time.Hour
	}
	if c.CompletedRetention <= c.RetryWindow {
		return errors.New("push: CompletedRetention must exceed RetryWindow")
	}
	if c.MaxPendingPerSession <= 0 {
		c.MaxPendingPerSession = 1024
	}
	if c.Metrics == nil {
		c.Metrics = noopMetrics{}
	}
	if c.Clock == nil {
		return errors.New("push: Clock is required")
	}
	return nil
}

// backoff is Kotlin's min(baseDelay * 2^min(attempt, 6), maxDelay) where
// attempt is the zero-based number of failed attempts before this one.
func (c *Config) backoff(attempt int) time.Duration {
	shift := attempt
	if shift < 0 {
		shift = 0
	}
	if shift > maxBackoffShift {
		shift = maxBackoffShift
	}
	d := c.BaseDelay * time.Duration(1<<shift)
	if d > c.MaxDelay {
		d = c.MaxDelay
	}
	return d
}
