// Package lockerstest starts in-process Lockers hosts for consumer tests.
package lockerstest

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/lockers"
)

// Server is a running test host.
type Server struct {
	// URL is the public base URL; PrivilegedURL serves admin and peer services.
	URL, PrivilegedURL string
	Host               *lockers.Host
	// Clock is the fake clock the host runs on.
	Clock *FakeClock
	// AdminToken and PeerToken authenticate against PrivilegedURL.
	AdminToken, PeerToken string
}

// Option customises Start.
type Option func(*lockers.Config, *[]lockers.Extension)

// WithConfig edits the host config.
func WithConfig(f func(*lockers.Config)) Option {
	return func(c *lockers.Config, _ *[]lockers.Extension) { f(c) }
}

// WithExtension registers an extension before Open.
func WithExtension(e lockers.Extension) Option {
	return func(_ *lockers.Config, x *[]lockers.Extension) { *x = append(*x, e) }
}

// Start boots an in-memory host on a fake clock and shuts it down at test end.
func Start(t testing.TB, opts ...Option) *Server {
	t.Helper()
	clock := NewFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	cfg := lockers.Config{Storage: lockers.StorageMemory, Clock: clock, AdminToken: "test-admin", PeerToken: "test-peer"}
	var exts []lockers.Extension
	for _, o := range opts {
		o(&cfg, &exts)
	}
	host, err := lockers.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range exts {
		if err := host.Register(e); err != nil {
			t.Fatal(err)
		}
	}
	if err := host.Open(context.Background()); err != nil {
		t.Fatal(err)
	}
	pub := httptest.NewServer(host.Handler())
	priv := httptest.NewServer(host.PrivilegedHandler())
	t.Cleanup(func() {
		pub.Close()
		priv.Close()
		if err := host.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	})
	return &Server{URL: pub.URL, PrivilegedURL: priv.URL, Host: host, Clock: clock, AdminToken: cfg.AdminToken, PeerToken: cfg.PeerToken}
}

// FakeClock is a manually advanced lockers.Clock. It wraps the scheduler's
// deterministic fake (internal/sched.FakeClock): timers fire only inside
// Advance, in due order, on the calling goroutine.
type FakeClock struct{ c *sched.FakeClock }

func NewFakeClock(start time.Time) *FakeClock { return &FakeClock{c: sched.NewFakeClock(start)} }

func (c *FakeClock) Now() time.Time { return c.c.Now() }

func (c *FakeClock) AfterFunc(d time.Duration, f func()) lockers.Timer { return c.c.AfterFunc(d, f) }

// AfterFuncAt arms a timer at an absolute fake time; a time already reached
// fires at once on its own goroutine.
func (c *FakeClock) AfterFuncAt(due time.Time, f func()) lockers.Timer {
	return c.c.AfterFuncAt(due, f)
}

// Pending reports armed, unfired timers (idle-silence assertions).
func (c *FakeClock) Pending() int { return c.c.Pending() }

// Advance moves time forward, firing due timers in order on the calling goroutine.
func (c *FakeClock) Advance(d time.Duration) { c.c.Advance(d) }

// AdvanceTo moves time to t (never backwards), firing due timers.
func (c *FakeClock) AdvanceTo(t time.Time) { c.c.AdvanceTo(t) }

// NextDeadline is the earliest pending timer's due time.
func (c *FakeClock) NextDeadline() (time.Time, bool) { return c.c.NextDeadline() }

// Fired counts timers that have fired.
func (c *FakeClock) Fired() int { return c.c.Fired() }
