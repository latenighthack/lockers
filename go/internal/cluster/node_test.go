package cluster

import (
	"context"
	"io"
	"log/slog"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/memstore"
)

var quietLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

const (
	testTTL   = 400 * time.Millisecond
	testRenew = 60 * time.Millisecond
)

type testCluster struct {
	t     *testing.T
	st    store.Store
	ctl   *MemControl
	peers map[string]string
	nodes map[string]*Node
	hooks map[string]*hookLog
}

type hookLog struct {
	mu       sync.Mutex
	assigned map[string]int
	released map[string]int
}

func (h *hookLog) hooks() Hooks {
	return Hooks{
		Assign: func(ps ...string) {
			h.mu.Lock()
			for _, p := range ps {
				h.assigned[p]++
			}
			h.mu.Unlock()
		},
		Release: func(ps ...string) {
			h.mu.Lock()
			for _, p := range ps {
				h.released[p]++
			}
			h.mu.Unlock()
		},
	}
}

func newTestCluster(t *testing.T, st store.Store, names ...string) *testCluster {
	c := &testCluster{t: t, st: st, ctl: NewMemControl(), peers: map[string]string{}, nodes: map[string]*Node{}, hooks: map[string]*hookLog{}}
	for i, n := range names {
		c.peers[n] = fmt.Sprintf("10.0.0.%d:9000", i+1)
	}
	for _, n := range names {
		c.start(n)
	}
	return c
}

func (c *testCluster) config(name string) Config {
	return Config{NodeID: name, Peers: c.peers, PublicAddr: "https://" + name + ".example.com", PeerToken: "peer",
		RoomShards: 8, SessionShards: 8, LeaseTTL: testTTL, RenewInterval: testRenew, QuiesceTimeout: 100 * time.Millisecond,
		Logger: quietLogger}
}

func (c *testCluster) start(name string) *Node {
	c.t.Helper()
	n, err := New(c.config(name), c.st, c.ctl)
	if err != nil {
		c.t.Fatal(err)
	}
	h := &hookLog{assigned: map[string]int{}, released: map[string]int{}}
	n.SetHooks(h.hooks())
	if err := n.Start(context.Background()); err != nil {
		c.t.Fatal(err)
	}
	c.nodes[name], c.hooks[name] = n, h
	c.t.Cleanup(func() { n.Stop(context.Background()) })
	return n
}

func eventually(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// settled: every partition held by exactly one live node, all ready.
func (c *testCluster) settled(names ...string) bool {
	owners := map[string]string{}
	for _, name := range names {
		n := c.nodes[name]
		if n.Ready() != nil || !n.Settled() {
			return false
		}
		for _, p := range n.Held() {
			if _, dup := owners[p]; dup {
				return false
			}
			owners[p] = name
		}
	}
	return len(owners) == 8
}

func (c *testCluster) ownerRow(p string) store.Owner {
	var o *store.Owner
	_ = c.st.View(context.Background(), func(tx store.ReadTx) error {
		var err error
		o, err = tx.LookupPartition(p)
		return err
	})
	if o == nil {
		return store.Owner{}
	}
	return *o
}

func TestThreeNodesPartitionOwnership(t *testing.T) {
	c := newTestCluster(t, memstore.New(store.Config{Limits: store.DefaultLimits()}), "a", "b", "c")
	eventually(t, 3*time.Second, "settled", func() bool { return c.settled("a", "b", "c") })
	// Each node routes every room to exactly one owner; local placements are fenced.
	for i := 0; i < 50; i++ {
		room := []byte(fmt.Sprintf("room-%d", i))
		locals := 0
		for _, name := range []string{"a", "b", "c"} {
			p, err := c.nodes[name].RoomOwnership().Resolve(context.Background(), 3, room)
			if err != nil {
				t.Fatalf("%s resolve: %v", name, err)
			}
			if p.Local {
				locals++
				if p.Fence.Epoch == 0 || p.Fence.Node != c.nodes[name].OwnerID() {
					t.Fatalf("unfenced local placement %+v", p)
				}
			} else if p.Addr == "" {
				t.Fatal("empty redirect")
			}
		}
		if locals != 1 {
			t.Fatalf("room %d has %d local owners", i, locals)
		}
	}
	// Session ring: exactly one owner, redirects carry the public address.
	sid := store.SessionID("session-1")
	locals := 0
	for _, name := range []string{"a", "b", "c"} {
		o, err := c.nodes[name].SessionOwnership().Resolve(context.Background(), sid)
		if err != nil {
			t.Fatal(err)
		}
		if o.Local {
			locals++
		} else if o.Address == "" || o.Address[:8] != "https://" {
			t.Fatalf("session redirect %q is not a public address", o.Address)
		}
	}
	if locals != 1 {
		t.Fatalf("session owners %d", locals)
	}
}

func TestPeerLossTakeoverWithinDeadline(t *testing.T) {
	c := newTestCluster(t, memstore.New(store.Config{Limits: store.DefaultLimits()}), "a", "b", "c")
	eventually(t, 3*time.Second, "settled", func() bool { return c.settled("a", "b", "c") })
	lost := c.nodes["c"].Held()
	if len(lost) == 0 {
		t.Skip("c owns nothing with this ring")
	}
	epochs := map[string]store.Epoch{}
	for _, p := range lost {
		epochs[p] = c.ownerRow(p).Epoch
	}
	crashed := time.Now()
	c.nodes["c"].Crash()
	deadline := c.nodes["a"].Config().TakeoverDeadline
	eventually(t, deadline+time.Second, "takeover", func() bool { return c.settled("a", "b") })
	if took := time.Since(crashed); took > deadline+100*time.Millisecond {
		t.Fatalf("takeover took %v, deadline %v", took, deadline)
	}
	for _, p := range lost {
		if o := c.ownerRow(p); o.Epoch <= epochs[p] || NodeOf(o.Node) == "c" {
			t.Fatalf("%s: owner %+v after takeover (epoch was %d)", p, o, epochs[p])
		}
	}
}

func TestStaleEpochWriteRejected(t *testing.T) {
	st := memstore.New(store.Config{Limits: store.DefaultLimits()})
	c := newTestCluster(t, st, "a", "b")
	eventually(t, 3*time.Second, "settled", func() bool { return c.settled("a", "b") })
	var room []byte
	var old store.Fence
	for i := 0; ; i++ {
		room = []byte(fmt.Sprintf("r%d", i))
		p, err := c.nodes["a"].RoomOwnership().Resolve(context.Background(), 0, room)
		if err != nil {
			t.Fatal(err)
		}
		if p.Local {
			old = p.Fence
			break
		}
	}
	commit := func(f store.Fence) error {
		return st.InTx(context.Background(), func(tx store.Tx) error {
			_, err := tx.CommitBatch(store.CommitBatch{Room: room, Partition: f.Partition, Fence: f, Actor: store.SystemActor,
				Writes: []store.LockerWrite{{Key: store.LockerKey{ID: []byte("x")}, ExpectedVersion: 0, Value: []byte("v")}},
				Now: store.UnixMillis(time.Now().UnixMilli())})
			return err
		})
	}
	// a leaves gracefully: b claims the partition at a higher epoch.
	c.nodes["a"].Stop(context.Background())
	eventually(t, 3*time.Second, "b owns all", func() bool { return c.settled("b") })
	if err := commit(old); !errors.Is(err, store.ErrEpochStale) && !errors.Is(err, store.ErrNotOwner) {
		t.Fatalf("stale fence commit: %v", err)
	}
	p, err := c.nodes["b"].RoomOwnership().Resolve(context.Background(), 0, room)
	if err != nil || !p.Local || p.Fence.Epoch <= old.Epoch {
		t.Fatalf("new placement %+v %v (old epoch %d)", p, err, old.Epoch)
	}
	if err := commit(p.Fence); err != nil {
		t.Fatalf("current fence commit: %v", err)
	}
}

func TestReshardMovesShardsWithHandoff(t *testing.T) {
	c := newTestCluster(t, memstore.New(store.Config{Limits: store.DefaultLimits()}), "a", "b", "c")
	eventually(t, 3*time.Second, "settled", func() bool { return c.settled("a", "b", "c") })
	spec := c.nodes["a"].RoomMap()
	spec.Version++
	spec.Overrides = map[string]string{}
	for s := 0; s < 8; s++ {
		spec.Overrides[OverrideKey(0, s)] = "b"
	}
	if err := c.ctl.PublishMap(context.Background(), RoomRing, spec); err != nil {
		t.Fatal(err)
	}
	eventually(t, 3*time.Second, "all on b", func() bool {
		return len(c.nodes["b"].Held()) == 8 && len(c.nodes["a"].Held()) == 0 && len(c.nodes["c"].Held()) == 0
	})
	for _, name := range []string{"a", "c"} {
		h := c.hooks[name]
		h.mu.Lock()
		for p, n := range h.assigned {
			if h.released[p] < n {
				t.Errorf("%s: %s assigned %d released %d", name, p, n, h.released[p])
			}
		}
		h.mu.Unlock()
	}
	// Counts are fixed for the room ring.
	bad := c.nodes["a"].RoomMap()
	bad.Version++
	bad.Default = 16
	if err := c.ctl.PublishMap(context.Background(), RoomRing, bad); err == nil {
		t.Fatal("room shard count change accepted")
	}
}

func TestControlLossWithholdsRoutesThenRecovers(t *testing.T) {
	c := newTestCluster(t, memstore.New(store.Config{Limits: store.DefaultLimits()}), "a", "b")
	eventually(t, 3*time.Second, "settled", func() bool { return c.settled("a", "b") })
	a := c.nodes["a"]
	c.ctl.Disconnect(a.Sink())
	if a.Ready() == nil {
		t.Fatal("ready while the control channel is down")
	}
	// Remote routes are withheld; owned rooms still resolve locally (fenced).
	sawRemote := false
	for i := 0; i < 40; i++ {
		p, err := a.RoomOwnership().Resolve(context.Background(), 0, []byte(fmt.Sprintf("r%d", i)))
		if err != nil {
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("resolve: %v", err)
			}
			sawRemote = true
			continue
		}
		if !p.Local {
			t.Fatalf("served a route during uncertainty: %+v", p)
		}
	}
	if !sawRemote {
		t.Fatal("expected some remote rooms")
	}
	// Beyond the grace a's leases lapse and b takes everything over.
	eventually(t, 3*time.Second, "b takeover", func() bool { return c.settled("b") })
	c.ctl.Reconnect(a.Sink())
	eventually(t, 3*time.Second, "rejoined", func() bool { return c.settled("a", "b") && len(a.Held()) > 0 })
}

func TestConfigValidation(t *testing.T) {
	base := Config{NodeID: "a", Peers: map[string]string{"a": "h:1"}, PublicAddr: "h:2", PeerToken: "t"}
	for name, mut := range map[string]func(*Config){
		"no token":     func(c *Config) { c.PeerToken = "" },
		"not in peers": func(c *Config) { c.NodeID = "z" },
		"renew":        func(c *Config) { c.LeaseTTL, c.RenewInterval = time.Second, 600*time.Millisecond },
		"takeover":     func(c *Config) { c.LeaseTTL, c.RenewInterval, c.TakeoverDeadline = time.Second, 100*time.Millisecond, time.Second },
		"public":       func(c *Config) { c.PublicAddr = "http://u:p@h" },
		"peer":         func(c *Config) { c.Peers = map[string]string{"a": "http://h:1"} },
	} {
		cfg := base
		mut(&cfg)
		if _, err := New(cfg, nil, nil); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := New(base, nil, nil); err != nil {
		t.Fatal(err)
	}
}
