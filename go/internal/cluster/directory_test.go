package cluster

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/memstore"
)

// redisServer runs a throwaway redis-server (or valkey-server) on a free
// port; tests skip when neither is on PATH.
type redisServer struct {
	t    testing.TB
	bin  string
	port int
	cmd  *exec.Cmd
}

func startRedis(t testing.TB) *redisServer {
	t.Helper()
	bin, err := exec.LookPath("redis-server")
	if err != nil {
		if bin, err = exec.LookPath("valkey-server"); err != nil {
			t.Skip("no redis-server or valkey-server on PATH")
		}
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	r := &redisServer{t: t, bin: bin, port: port}
	r.start()
	t.Cleanup(r.stop)
	return r
}

func (r *redisServer) url() string { return fmt.Sprintf("redis://127.0.0.1:%d/0", r.port) }

func (r *redisServer) start() {
	r.t.Helper()
	r.cmd = exec.Command(r.bin, "--port", strconv.Itoa(r.port), "--bind", "127.0.0.1", "--save", "", "--appendonly", "no")
	r.cmd.Stdout, r.cmd.Stderr = nil, os.Stderr
	if err := r.cmd.Start(); err != nil {
		r.t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		c, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", r.port))
		if err == nil {
			c.Close()
			return
		}
		if time.Now().After(deadline) {
			r.t.Fatal("redis did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (r *redisServer) stop() {
	if r.cmd != nil && r.cmd.Process != nil {
		_ = r.cmd.Process.Kill()
		_ = r.cmd.Wait()
		r.cmd = nil
	}
}

func testNode(t *testing.T, st store.Store, name string) *Node {
	t.Helper()
	peers := map[string]string{"a": "10.0.0.1:9000", "b": "10.0.0.2:9000"}
	n, err := New(Config{NodeID: name, Peers: peers, PublicAddr: name + ".example.com:443", PeerToken: "t",
		LeaseTTL: 2 * time.Second, RenewInterval: 200 * time.Millisecond, Logger: quietLogger}, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

type dirFactory func(t *testing.T, st store.Store) (Directory, func())

func directories(t *testing.T) map[string]dirFactory {
	out := map[string]dirFactory{
		"postgres-authority": func(t *testing.T, st store.Store) (Directory, func()) { return StoreDirectory{Store: st}, nil },
	}
	if _, err := exec.LookPath("redis-server"); err == nil {
		out["redis-cache"] = func(t *testing.T, st store.Store) (Directory, func()) {
			r := startRedis(t)
			d, err := NewCachedDirectory(StoreDirectory{Store: st}, RedisConfig{URL: r.url(), Logger: quietLogger})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = d.Close() })
			return d, r.stop
		}
	}
	return out
}

func remote(t *testing.T, r *Registry, sid store.SessionID) bool {
	t.Helper()
	moved, err := r.RemoteSessions(context.Background(), []store.SessionID{sid})
	if err != nil {
		t.Fatal(err)
	}
	return len(moved) == 1
}

func admit(t *testing.T, st store.Store, sid store.SessionID) {
	t.Helper()
	if err := st.InTx(context.Background(), func(tx store.Tx) error {
		_, err := tx.AdmitSession(store.Session{ID: sid, AuthorizedPublicKey: []byte{2, 1}, NextKeyMaterial: []byte{1}})
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// Gateway migration: the session reconnects from A to B; A's delayed release
// and A's renewal must not clobber B's claim, and A rejects stale delivery.
func TestGatewayMigrationDelayedRelease(t *testing.T) {
	for name, mk := range directories(t) {
		t.Run(name, func(t *testing.T) {
			st := memstore.New(store.DefaultConfig())
			dir, _ := mk(t, st)
			a, b := testNode(t, st, "a").NewRegistry(dir), testNode(t, st, "b").NewRegistry(dir)
			ctx := context.Background()
			sid := store.SessionID("s-1")
			admit(t, st, sid)
			if err := a.AttachBeforeSnapshot(ctx, sid); err != nil {
				t.Fatal(err)
			}
			if remote(t, a, sid) || !remote(t, b, sid) {
				t.Fatal("initial routing wrong")
			}
			genA, _ := a.Generation(sid)
			if err := b.AttachBeforeSnapshot(ctx, sid); err != nil {
				t.Fatal(err)
			}
			// A's renewal (its zombie stream still attached) sees B's claim and
			// drops its own view instead of re-claiming.
			if err := a.Renew(ctx); err != nil {
				t.Fatal(err)
			}
			if _, still := a.Generation(sid); still {
				t.Fatal("A kept a replaced attachment")
			}
			// A's delayed release with its old generation is a no-op.
			if err := dir.Release(ctx, sid, a.owner, genA); err != nil {
				t.Fatal(err)
			}
			a.Detach(sid)
			time.Sleep(50 * time.Millisecond)
			e, err := dir.LookupAuthoritative(ctx, []store.SessionID{sid}, a.now())
			if err != nil || e[string(sid)].Owner != b.owner {
				t.Fatalf("claim after delayed release: %+v %v", e, err)
			}
			if c, err := dir.Lookup(ctx, []store.SessionID{sid}, a.now()); err != nil || c[string(sid)].Owner != b.owner {
				t.Fatalf("cached claim after delayed release: %+v %v", c, err)
			}
			// A (no longer the gateway) rejects delivery; B accepts.
			if !remote(t, a, sid) || remote(t, b, sid) {
				t.Fatal("stale delivery accepted at A or rejected at B")
			}
			// B's renewal keeps it.
			if err := b.Renew(ctx); err != nil {
				t.Fatal(err)
			}
			if _, ok := b.Generation(sid); !ok {
				t.Fatal("B lost its attachment")
			}
		})
	}
}

// Batched claims: concurrent attaches commit and are all routable.
func TestConcurrentAttachesBatch(t *testing.T) {
	st := memstore.New(store.DefaultConfig())
	a := testNode(t, st, "a").NewRegistry(StoreDirectory{Store: st})
	ctx := context.Background()
	errs := make(chan error, 64)
	for i := 0; i < 64; i++ {
		sid := store.SessionID(fmt.Sprintf("s-%02d", i))
		admit(t, st, sid)
		go func() { errs <- a.AttachBeforeSnapshot(ctx, sid) }()
	}
	for i := 0; i < 64; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	var ids []store.SessionID
	for i := 0; i < 64; i++ {
		ids = append(ids, store.SessionID(fmt.Sprintf("s-%02d", i)))
	}
	got, err := StoreDirectory{Store: st}.LookupAuthoritative(ctx, ids, a.now())
	if err != nil || len(got) != 64 {
		t.Fatalf("claims %d %v", len(got), err)
	}
}

// Losing Redis leaves the authoritative path working, and the cache is
// repaired once Redis is back.
func TestRedisInterruptionFallsBack(t *testing.T) {
	r := startRedis(t)
	st := memstore.New(store.DefaultConfig())
	dir, err := NewCachedDirectory(StoreDirectory{Store: st}, RedisConfig{URL: r.url(), Logger: quietLogger})
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	a, b := testNode(t, st, "a").NewRegistry(dir), testNode(t, st, "b").NewRegistry(dir)
	ctx := context.Background()
	sid := store.SessionID("s-r")
	admit(t, st, sid)
	if err := a.AttachBeforeSnapshot(ctx, sid); err != nil {
		t.Fatal(err)
	}
	if remote(t, a, sid) {
		t.Fatal("A rejects its own session")
	}
	r.stop() // Redis gone
	if err := b.AttachBeforeSnapshot(ctx, sid); err != nil {
		t.Fatalf("attach without redis: %v", err)
	}
	if !remote(t, a, sid) || remote(t, b, sid) {
		t.Fatal("routing wrong without redis")
	}
	if err := b.Renew(ctx); err != nil {
		t.Fatalf("renew without redis: %v", err)
	}
	if _, _, failures := dir.CacheStats(); failures == 0 {
		t.Fatal("expected cache failures")
	}
	// Redis returns (empty, as after a restart) holding nothing stale; the
	// renewal repairs B's missed cache write.
	r.start()
	eventually(t, 5*time.Second, "cache repaired and served", func() bool {
		if err := b.Renew(ctx); err != nil {
			t.Fatal(err)
		}
		hits, _, _ := dir.CacheStats()
		if remote(t, b, sid) || !remote(t, a, sid) {
			t.Fatal("routing wrong after redis returned")
		}
		h2, _, _ := dir.CacheStats()
		return h2 > hits
	})
}

type quietRedisLog struct{}

func (quietRedisLog) Printf(context.Context, string, ...any) {}

func init() { redis.SetLogger(quietRedisLog{}) }
