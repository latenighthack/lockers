package postgres

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/latenighthack/lockers/go/internal/sched"
)

// ListenerConfig configures a Listener.
type ListenerConfig struct {
	// DSN is a pgx connection string; the listener holds one dedicated
	// connection outside the store pool.
	DSN string
	// Channel is the NOTIFY channel (default DefaultChannel).
	Channel string
	// Sink receives wakes: WakeHint per notification, RecoverAll after every
	// (re)subscription and after an overflow.
	Sink sched.WakeSink
	// QueueSize bounds undelivered notifications (default 1024). When full,
	// further notifications are dropped and the sink gets RecoverAll.
	QueueSize int
	// MinBackoff/MaxBackoff bound reconnect delays (defaults 50ms / 5s).
	MinBackoff, MaxBackoff time.Duration
	// OnError observes connection failures (never contains payloads).
	OnError func(error)
}

// ListenerStats are cumulative counters.
type ListenerStats struct {
	Subscriptions, Notifications, Overflows, Recoveries uint64
}

// Listener is the PostgreSQL wake transport. It LISTENs on a dedicated
// connection and drives a sched.WakeSink:
//
//   - Start returns a channel closed once the first LISTEN has been executed
//     (LISTEN outside a transaction takes effect immediately), so a caller
//     that waits for it before reading pending work cannot miss a
//     notification for work committed after that read.
//   - Every successful (re)subscription calls Sink.RecoverAll: notifications
//     sent while the connection was down are lost, so every assigned
//     partition is drained once.
//   - Notifications that do not fit the queue are dropped and replaced by
//     one RecoverAll.
//
// The listener sends no statements while idle: it blocks in
// WaitForNotification and relies on TCP keepalive to detect a dead peer.
type Listener struct {
	cfg ListenerConfig

	queue   chan string
	recover chan struct{}

	mu      sync.Mutex
	cancel  context.CancelFunc
	done    chan struct{}
	conn    *pgx.Conn
	started bool

	subs, notes, overflows, recoveries atomic.Uint64
}

// NewListener builds a stopped listener.
func NewListener(cfg ListenerConfig) *Listener {
	if cfg.Channel == "" {
		cfg.Channel = DefaultChannel
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 1024
	}
	if cfg.MinBackoff <= 0 {
		cfg.MinBackoff = 50 * time.Millisecond
	}
	if cfg.MaxBackoff < cfg.MinBackoff {
		cfg.MaxBackoff = 5 * time.Second
	}
	return &Listener{cfg: cfg, queue: make(chan string, cfg.QueueSize), recover: make(chan struct{}, 1)}
}

// Start connects and subscribes in the background. ready is closed after
// the first LISTEN is in effect.
func (l *Listener) Start(ctx context.Context) (ready <-chan struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	r := make(chan struct{})
	if l.started {
		close(r)
		return r
	}
	l.started = true
	ctx, l.cancel = context.WithCancel(ctx)
	l.done = make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); l.dispatch(ctx) }()
	go func() { defer wg.Done(); l.run(ctx, r) }()
	go func() { wg.Wait(); close(l.done) }()
	return r
}

// Stop closes the connection and waits for the goroutines.
func (l *Listener) Stop() {
	l.mu.Lock()
	cancel, done := l.cancel, l.done
	l.mu.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	<-done
}

// Stats returns cumulative counters.
func (l *Listener) Stats() ListenerStats {
	return ListenerStats{Subscriptions: l.subs.Load(), Notifications: l.notes.Load(), Overflows: l.overflows.Load(), Recoveries: l.recoveries.Load()}
}

// BackendPID returns the server process of the current connection (0 when
// disconnected); tests use it to sever the connection.
func (l *Listener) BackendPID() uint32 {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conn == nil {
		return 0
	}
	return l.conn.PgConn().PID()
}

func (l *Listener) signalRecover() {
	select {
	case l.recover <- struct{}{}:
	default:
	}
}

func (l *Listener) run(ctx context.Context, ready chan struct{}) {
	backoff := l.cfg.MinBackoff
	first := true
	for ctx.Err() == nil {
		err := l.session(ctx, func() {
			if first {
				first = false
				close(ready)
			}
			backoff = l.cfg.MinBackoff
		})
		if ctx.Err() != nil {
			return
		}
		if err != nil && l.cfg.OnError != nil {
			l.cfg.OnError(err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, l.cfg.MaxBackoff)
	}
}

// session holds one connection until it fails.
func (l *Listener) session(ctx context.Context, subscribed func()) error {
	pc, err := pgx.ParseConfig(l.cfg.DSN)
	if err != nil {
		return err
	}
	if pc.RuntimeParams == nil {
		pc.RuntimeParams = map[string]string{}
	}
	pc.RuntimeParams["application_name"] = "lockers-listener"
	conn, err := pgx.ConnectConfig(ctx, pc)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{l.cfg.Channel}.Sanitize()); err != nil {
		return err
	}
	l.mu.Lock()
	l.conn = conn
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		l.conn = nil
		l.mu.Unlock()
	}()
	l.subs.Add(1)
	subscribed()
	l.signalRecover() // ready / reconnect: anything sent while unsubscribed is lost
	for {
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}
		l.notes.Add(1)
		select {
		case l.queue <- n.Payload:
		default:
			l.overflows.Add(1)
			l.signalRecover()
		}
	}
}

func (l *Listener) dispatch(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-l.recover:
			// Queued hints are subsumed by the recovery.
			for drained := false; !drained; {
				select {
				case <-l.queue:
				default:
					drained = true
				}
			}
			l.recoveries.Add(1)
			l.cfg.Sink.RecoverAll()
		case h := <-l.queue:
			l.cfg.Sink.WakeHint(h)
		}
	}
}
