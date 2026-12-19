package push

import (
	"context"
	"hash/fnv"
	"strconv"
	"strings"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
)

// Backend is a push.v1.PushBackend value (1..3).
type Backend int32

const (
	BackendAPNS    Backend = 1
	BackendFCM     Backend = 2
	BackendWebPush Backend = 3
)

// Backends lists every valid backend.
var Backends = []Backend{BackendAPNS, BackendFCM, BackendWebPush}

func (b Backend) valid() bool { return b >= BackendAPNS && b <= BackendWebPush }

// Tag is the lower-case metrics label.
func (b Backend) Tag() string {
	switch b {
	case BackendAPNS:
		return "apns"
	case BackendFCM:
		return "fcm"
	case BackendWebPush:
		return "web_push"
	}
	return "unknown"
}

// Proto returns the wire enum.
func (b Backend) Proto() pushv1.PushBackend { return pushv1.PushBackend(b) }

// Partition is the scheduler / store partition for one shard of this backend.
// A backend's work spreads over Config.SendConcurrencyPerBackend shards by
// session; each shard drains one send at a time, so the shard count is the
// per-backend send concurrency.
func (b Backend) Partition(shard int) string {
	return partitionPrefix + b.Tag() + "/" + strconv.Itoa(shard)
}

// PartitionPrefix matches every shard partition of the backend.
func (b Backend) PartitionPrefix() string { return partitionPrefix + b.Tag() + "/" }

const partitionPrefix = "push/"

// backendOfPartition parses "push/<tag>/<shard>".
func backendOfPartition(p string) Backend {
	rest, ok := strings.CutPrefix(p, partitionPrefix)
	if !ok {
		return 0
	}
	tag, _, _ := strings.Cut(rest, "/")
	for _, b := range Backends {
		if b.Tag() == tag {
			return b
		}
	}
	return 0
}

// shardOf spreads sessions over n shards.
func shardOf(session []byte, n int) int {
	h := fnv.New32a()
	h.Write(session)
	return int(h.Sum32() % uint32(n))
}

// BackendOf returns the backend a registration carries, or 0 if its oneof is unset.
func BackendOf(r *pushv1.PushRegistration) Backend {
	switch r.GetBackend().(type) {
	case *pushv1.PushRegistration_Apns:
		return BackendAPNS
	case *pushv1.PushRegistration_Fcm:
		return BackendFCM
	case *pushv1.PushRegistration_WebPush:
		return BackendWebPush
	}
	return 0
}

// ResultKind classifies one delivery attempt.
type ResultKind int8

const (
	// Accepted: delivered; the queue row is completed.
	Accepted ResultKind = iota + 1
	// Rejected: permanently refused. TokenInvalid drops the credential and the
	// row; otherwise the row is dead-lettered.
	Rejected
	// Retryable: transient (network, 5xx, throttling); retried with backoff.
	Retryable
)

// Result is the outcome of Provider.Send. Reason is a short non-secret label
// (a vendor error code); it is stored with the dead letter and never carries
// tokens or message text.
type Result struct {
	Kind         ResultKind
	Reason       string
	TokenInvalid bool
}

// Provider delivers pushes to one backend. Providers hold their own HTTP
// clients and are safe for concurrent use.
type Provider interface {
	Backend() Backend
	// Configured reports whether the provider can send. An unconfigured
	// provider is skipped entirely: its backend is not advertised and its
	// partition is never claimed.
	Configured() bool
	// Send delivers push to the device in reg. It must honour ctx.
	Send(ctx context.Context, reg *pushv1.PushRegistration, push *commonv1.Push) Result
	// VapidPublicKey is the web-push application server key (nil otherwise).
	VapidPublicKey() []byte
	Close() error
}

// Metrics is the host metrics sink. Never put session ids in labels.
type Metrics interface {
	Inc(name string, labels ...string)
	Observe(name string, value float64, labels ...string)
}

type noopMetrics struct{}

func (noopMetrics) Inc(string, ...string)              {}
func (noopMetrics) Observe(string, float64, ...string) {}
