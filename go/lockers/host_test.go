package lockers_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/latenighthack/lockers/go/lockers"
	"github.com/latenighthack/lockers/go/lockerstest"
)

type probe struct {
	name   string
	migs   []lockers.Migration
	reg    func(lockers.Registrar) error
	deps   lockers.HostDeps
	starts int
	stops  int
}

func (p *probe) Name() string                    { return p.name }
func (p *probe) Migrations() []lockers.Migration { return p.migs }
func (p *probe) Register(r lockers.Registrar) error {
	if p.reg != nil {
		return p.reg(r)
	}
	return nil
}
func (p *probe) Start(_ context.Context, d lockers.HostDeps) error {
	p.deps = d
	p.starts++
	return nil
}
func (p *probe) Stop(context.Context) error { p.stops++; return nil }

var tableMig = []lockers.Migration{{Version: 1, Name: "t", SQL: map[lockers.Dialect]string{
	lockers.DialectSQLite: `CREATE TABLE probe_t (id INTEGER PRIMARY KEY, v TEXT)`,
}}}

func TestLifecycleAndMigrations(t *testing.T) {
	p := &probe{name: "probe", migs: tableMig}
	s := lockerstest.Start(t, lockerstest.WithExtension(p))
	if !s.Host.Ready() || p.starts != 1 {
		t.Fatalf("ready=%v starts=%d", s.Host.Ready(), p.starts)
	}
	if p.deps.Dialect != lockers.DialectSQLite {
		t.Fatalf("dialect %s", p.deps.Dialect)
	}
	ctx := context.Background()
	err := p.deps.DB.InTx(ctx, func(tx lockers.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO probe_t (v) VALUES ('x')`)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if err := p.deps.DB.Raw().QueryRow(`SELECT COUNT(*) FROM lockers_migrations WHERE extension='probe'`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("migration record: %d %v", n, err)
	}
	if _, err := p.deps.Lockers.CommitBatch(ctx, nil, lockers.CommitBatchRequest{}); err == nil {
		t.Fatal("domain stub should be unimplemented")
	}
}

func TestMemoryHostsAreIsolated(t *testing.T) {
	a := &probe{name: "probe", migs: tableMig}
	b := &probe{name: "probe", migs: tableMig}
	lockerstest.Start(t, lockerstest.WithExtension(a))
	lockerstest.Start(t, lockerstest.WithExtension(b)) // would fail "table exists" if shared
}

func TestRegisterRules(t *testing.T) {
	h, _ := lockers.New(lockers.Config{})
	if err := h.Register(&probe{name: "a"}); err != nil {
		t.Fatal(err)
	}
	if err := h.Register(&probe{name: "a"}); err == nil {
		t.Fatal("duplicate name accepted")
	}
	dup := &probe{name: "b", reg: func(r lockers.Registrar) error {
		r.GRPC(&grpc.ServiceDesc{ServiceName: "com.latenighthack.lockers.room.v1.Room", HandlerType: (*any)(nil)}, struct{}{})
		return nil
	}}
	if err := h.Register(dup); err == nil {
		t.Fatal("duplicate service should error, not panic")
	}
	if err := h.Open(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer h.Shutdown(context.Background())
	if err := h.Register(&probe{name: "late"}); err == nil {
		t.Fatal("Register after Open accepted")
	}
}

func TestMissingDialectSQLFailsOpen(t *testing.T) {
	h, _ := lockers.New(lockers.Config{})
	_ = h.Register(&probe{name: "pg-only", migs: []lockers.Migration{{Version: 1, Name: "x", SQL: map[lockers.Dialect]string{lockers.DialectPostgres: "SELECT 1"}}}})
	if err := h.Open(context.Background()); err == nil {
		t.Fatal("expected error")
	}
	if h.Ready() {
		t.Fatal("must not be ready")
	}
}

func TestSQLiteMigrationsRunOnce(t *testing.T) {
	dsn := filepath.Join(t.TempDir(), "l.db")
	for i := 0; i < 2; i++ { // second open must not re-run the CREATE TABLE
		h, _ := lockers.New(lockers.Config{Storage: lockers.StorageSQLite, DSN: dsn})
		_ = h.Register(&probe{name: "probe", migs: tableMig})
		if err := h.Open(context.Background()); err != nil {
			t.Fatalf("open %d: %v", i, err)
		}
		_ = h.Shutdown(context.Background())
	}
}

func TestSchedulerOneShotAndCoalesce(t *testing.T) {
	p := &probe{name: "p"}
	s := lockerstest.Start(t, lockerstest.WithExtension(p))
	var fired atomic.Int32
	done := make(chan struct{}, 8)
	p.deps.Wake.Subscribe("part", func(context.Context) { fired.Add(1); done <- struct{}{} })

	if s.Clock.Pending() != 0 {
		t.Fatal("idle host must hold no timers")
	}
	p.deps.Wake.Schedule("part", s.Clock.Now().Add(time.Hour))
	p.deps.Wake.Schedule("part", s.Clock.Now().Add(2*time.Hour)) // later one ignored
	if s.Clock.Pending() != 1 {
		t.Fatalf("pending=%d", s.Clock.Pending())
	}
	s.Clock.Advance(59 * time.Minute)
	select {
	case <-done:
		t.Fatal("fired early")
	case <-time.After(50 * time.Millisecond):
	}
	s.Clock.Advance(time.Minute)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("did not fire")
	}
	if s.Clock.Pending() != 0 {
		t.Fatal("one-shot must not re-arm")
	}
	// WakeAfterCommit fires only after commit.
	_ = p.deps.DB.InTx(context.Background(), func(tx lockers.Tx) error {
		p.deps.Wake.WakeAfterCommit(tx, "part")
		select {
		case <-done:
			t.Error("woke before commit")
		case <-time.After(50 * time.Millisecond):
		}
		return nil
	})
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("no wake after commit")
	}
}

func TestExtensionHTTPAndShutdown(t *testing.T) {
	p := &probe{name: "p", reg: func(r lockers.Registrar) error {
		r.HTTP("/p/hello", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("hi")) }))
		return nil
	}}
	h, _ := lockers.New(lockers.Config{})
	if err := h.Register(p); err != nil {
		t.Fatal(err)
	}
	if err := h.Open(context.Background()); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h.Handler())
	defer srv.Close()
	r, err := http.Get(srv.URL + "/p/hello")
	if err != nil || r.StatusCode != 200 {
		t.Fatalf("%v %v", r, err)
	}
	_ = h.Shutdown(context.Background())
	if h.Ready() || p.stops != 1 {
		t.Fatalf("ready=%v stops=%d", h.Ready(), p.stops)
	}
}
