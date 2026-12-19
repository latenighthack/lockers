package postgres_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/latenighthack/lockers/go/internal/pgtest"
	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/postgres"
	"github.com/latenighthack/lockers/go/internal/store/sqlstore"
)

type sink struct {
	mu       sync.Mutex
	hints    []string
	recovers int
	changed  chan struct{}
	block    chan struct{} // when non-nil, WakeHint waits for it to close
}

func newSink() *sink { return &sink{changed: make(chan struct{}, 1024)} }

func (s *sink) WakeHint(h string) {
	s.mu.Lock()
	b := s.block
	s.mu.Unlock()
	if b != nil {
		<-b
	}
	s.mu.Lock()
	s.hints = append(s.hints, h)
	s.mu.Unlock()
	s.changed <- struct{}{}
}

func (s *sink) RecoverAll() {
	s.mu.Lock()
	s.recovers++
	s.mu.Unlock()
	s.changed <- struct{}{}
}

func (s *sink) snapshot() ([]string, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.hints...), s.recovers
}

// waitFor polls cond on every sink event (bounded by a timeout).
func (s *sink) waitFor(t *testing.T, what string, cond func(hints []string, recovers int) bool) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		if h, r := s.snapshot(); cond(h, r) {
			return
		}
		select {
		case <-s.changed:
		case <-deadline:
			h, r := s.snapshot()
			t.Fatalf("timed out waiting for %s (hints=%v recovers=%d)", what, h, r)
		}
	}
}

func contains(hs []string, h string) bool {
	for _, x := range hs {
		if x == h {
			return true
		}
	}
	return false
}

func startListener(t *testing.T, dsn string, s *sink, mod func(*postgres.ListenerConfig)) *postgres.Listener {
	t.Helper()
	cfg := postgres.ListenerConfig{DSN: dsn, Sink: s, MinBackoff: 10 * time.Millisecond, MaxBackoff: 100 * time.Millisecond}
	if mod != nil {
		mod(&cfg)
	}
	l := postgres.NewListener(cfg)
	ready := l.Start(context.Background())
	t.Cleanup(l.Stop)
	select {
	case <-ready:
	case <-time.After(10 * time.Second):
		t.Fatal("listener never became ready")
	}
	return l
}

func openDSN(t *testing.T, dsn string) *sqlstore.Store {
	t.Helper()
	s, err := postgres.Open(t.Context(), postgres.Config{DSN: dsn}, store.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestNotifyInSameTransaction(t *testing.T) {
	dsn := pgtest.DSN(t)
	st := openDSN(t, dsn)
	s := newSink()
	startListener(t, dsn, s, nil)
	s.waitFor(t, "ready recovery", func(_ []string, r int) bool { return r == 1 })

	ctx := context.Background()
	var local []string
	st.SetOnCommit(func(ps []string) { local = append(local, ps...) })
	room := store.RoomID("secret-room-id")
	err := st.InTx(ctx, func(tx store.Tx) error {
		_, err := tx.CommitBatch(store.CommitBatch{Room: room, Partition: "part-7", Events: []store.EventSpec{{ID: store.EventID("e1"), Payload: []byte("p")}}, Now: 1})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(local) != "[part-7]" {
		t.Fatalf("after-commit hook: %v", local)
	}
	want := sched.Hint("part-7")
	s.waitFor(t, "hint", func(h []string, _ int) bool { return contains(h, want) })
	h, _ := s.snapshot()
	for _, x := range h {
		if len(x) != 16 || strings.Contains(x, "part") || strings.Contains(x, "secret") {
			t.Fatalf("payload not opaque: %q", x)
		}
	}

	// A rolled-back enqueue sends nothing; a later committed one arrives
	// after it, so seeing only the later hint proves the first never came.
	boom := errors.New("boom")
	err = st.InTx(ctx, func(tx store.Tx) error {
		if _, err := tx.EnqueueWork(store.WorkSpec{Kind: "ext", ID: store.WorkID("x"), Partition: "rolled-back", Payload: []byte("x")}, 1); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatal(err)
	}
	st.InjectCommitFault(false)
	err = st.InTx(ctx, func(tx store.Tx) error {
		_, err := tx.EnqueueWork(store.WorkSpec{Kind: "ext", ID: store.WorkID("y"), Partition: "uncertain", Payload: []byte("x")}, 1)
		return err
	})
	if !errors.Is(err, store.ErrCommitUncertain) {
		t.Fatal(err)
	}
	err = st.InTx(ctx, func(tx store.Tx) error {
		_, err := tx.EnqueueWork(store.WorkSpec{Kind: "ext", ID: store.WorkID("z"), Partition: "committed", Payload: []byte("x")}, 1)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	s.waitFor(t, "committed hint", func(h []string, _ int) bool { return contains(h, sched.Hint("committed")) })
	h, _ = s.snapshot()
	if contains(h, sched.Hint("rolled-back")) || contains(h, sched.Hint("uncertain")) {
		t.Fatalf("rolled back transaction notified: %v", h)
	}
	if fmt.Sprint(local) != "[part-7 committed]" {
		t.Fatalf("after-commit hook ran for a rolled-back transaction: %v", local)
	}
}

func terminate(t *testing.T, dsn string, pid uint32) {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var ok bool
	if err := db.QueryRow(`SELECT pg_terminate_backend($1)`, int64(pid)).Scan(&ok); err != nil || !ok {
		t.Fatalf("terminate: %v %v", ok, err)
	}
}

func notify(t *testing.T, dsn string, payloads ...string) {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`SELECT pg_notify($1, h) FROM unnest($2::text[]) AS h`, postgres.DefaultChannel, payloads); err != nil {
		t.Fatal(err)
	}
}

func TestListenerReconnectsAndRecovers(t *testing.T) {
	dsn := pgtest.DSN(t)
	s := newSink()
	l := startListener(t, dsn, s, nil)
	s.waitFor(t, "ready recovery", func(_ []string, r int) bool { return r == 1 })
	notify(t, dsn, "aaaaaaaaaaaaaaaa")
	s.waitFor(t, "hint", func(h []string, _ int) bool { return contains(h, "aaaaaaaaaaaaaaaa") })

	for i := range 2 {
		pid := l.BackendPID()
		if pid == 0 {
			t.Fatal("no backend")
		}
		terminate(t, dsn, pid)
		s.waitFor(t, "recovery after reconnect", func(_ []string, r int) bool { return r == 2+i })
		if l.Stats().Subscriptions != uint64(2+i) {
			t.Fatalf("subscriptions %d", l.Stats().Subscriptions)
		}
		p := fmt.Sprintf("%016d", i)
		notify(t, dsn, p)
		s.waitFor(t, "hint after resubscribe", func(h []string, _ int) bool { return contains(h, p) })
	}
}

func TestListenerOverflowRecovers(t *testing.T) {
	dsn := pgtest.DSN(t)
	s := newSink()
	release := make(chan struct{})
	l := startListener(t, dsn, s, func(c *postgres.ListenerConfig) { c.QueueSize = 2 })
	s.waitFor(t, "ready recovery", func(_ []string, r int) bool { return r == 1 })
	s.mu.Lock()
	s.block = release
	s.mu.Unlock()
	var ps []string
	for i := range 50 {
		ps = append(ps, fmt.Sprintf("%016x", i))
	}
	notify(t, dsn, ps...)
	deadline := time.Now().Add(10 * time.Second)
	for l.Stats().Overflows == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("no overflow: %+v", l.Stats())
		}
		time.Sleep(5 * time.Millisecond)
	}
	s.mu.Lock()
	s.block = nil
	s.mu.Unlock()
	close(release)
	s.waitFor(t, "overflow recovery", func(_ []string, r int) bool { return r >= 2 })
	for l.Stats().Notifications != 50 {
		if time.Now().After(deadline) {
			t.Fatalf("stats %+v", l.Stats())
		}
		time.Sleep(5 * time.Millisecond)
	}
}
