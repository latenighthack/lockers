// Package lockerstest starts in-process Lockers hosts for consumer tests.
package lockerstest

import (
	"context"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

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

// FakeClock is a manually advanced lockers.Clock.
type FakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
}

type fakeTimer struct {
	c       *FakeClock
	due     time.Time
	f       func()
	stopped bool
	fired   bool
}

func NewFakeClock(start time.Time) *FakeClock { return &FakeClock{now: start} }

func (c *FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *FakeClock) AfterFunc(d time.Duration, f func()) lockers.Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTimer{c: c, due: c.now.Add(d), f: f}
	c.timers = append(c.timers, t)
	return t
}

// Pending reports armed, unfired timers (idle-silence assertions).
func (c *FakeClock) Pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, t := range c.timers {
		if !t.stopped && !t.fired {
			n++
		}
	}
	return n
}

// Advance moves time forward, firing due timers in order on the calling goroutine.
func (c *FakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	target := c.now.Add(d)
	c.mu.Unlock()
	for {
		c.mu.Lock()
		var next *fakeTimer
		for _, t := range c.timers {
			if !t.stopped && !t.fired && !t.due.After(target) && (next == nil || t.due.Before(next.due)) {
				next = t
			}
		}
		if next == nil {
			c.now = target
			c.mu.Unlock()
			return
		}
		next.fired = true
		if next.due.After(c.now) {
			c.now = next.due
		}
		c.mu.Unlock()
		next.f()
	}
}

func (t *fakeTimer) Stop() bool {
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	was := !t.stopped && !t.fired
	t.stopped = true
	return was
}
