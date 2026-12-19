package push

import (
	"context"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
)

// SinkAttempt is one recorded delivery attempt.
type SinkAttempt struct {
	At           time.Time
	Backend      Backend
	Registration *pushv1.PushRegistration
	Push         *commonv1.Push
	Result       Result
}

// Sink is the development provider: it delivers nothing, records every attempt
// in memory (never logs it) and answers from a scripted Results function. It is
// the default when no real provider is configured, so a local server accepts
// registrations for every backend.
type Sink struct {
	backend Backend
	// Script, when set, chooses each attempt's result (nil = Accepted). It is
	// called with the 1-based attempt number for that registration.
	Script func(attempt SinkAttempt, n int) Result

	mu       sync.Mutex
	attempts []SinkAttempt
}

// NewSink returns a sink for backend.
func NewSink(backend Backend) *Sink { return &Sink{backend: backend} }

func (s *Sink) Backend() Backend       { return s.backend }
func (s *Sink) Configured() bool       { return true }
func (s *Sink) VapidPublicKey() []byte { return nil }
func (s *Sink) Close() error           { return nil }
func (s *Sink) String() string         { return "sink(" + s.backend.Tag() + ")" }
func (s *Sink) now() time.Time         { return time.Now() }
func (s *Sink) count(reg []byte) (n int) { // attempts so far for this registration
	for _, a := range s.attempts {
		if b, err := proto.Marshal(a.Registration); err == nil && string(b) == string(reg) {
			n++
		}
	}
	return n
}

// Send implements Provider.
func (s *Sink) Send(_ context.Context, reg *pushv1.PushRegistration, p *commonv1.Push) Result {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := SinkAttempt{At: s.now(), Backend: s.backend, Registration: proto.Clone(reg).(*pushv1.PushRegistration),
		Push: proto.Clone(p).(*commonv1.Push), Result: Result{Kind: Accepted}}
	if s.Script != nil {
		raw, _ := proto.Marshal(reg)
		a.Result = s.Script(a, s.count(raw)+1)
	}
	s.attempts = append(s.attempts, a)
	return a.Result
}

// Attempts returns a copy of the recorded attempts.
func (s *Sink) Attempts() []SinkAttempt {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]SinkAttempt(nil), s.attempts...)
}

// Reset forgets recorded attempts.
func (s *Sink) Reset() {
	s.mu.Lock()
	s.attempts = nil
	s.mu.Unlock()
}
