package ring

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"
)

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func rb(prefix string, i int) []byte { return []byte(fmt.Sprintf("%s-%d", prefix, i)) }

func newRouter(t *testing.T, sim *SimCluster, self NodeID) (*ShardRouter, context.Context) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	r, err := sim.RouterFor(ctx, self)
	if err != nil {
		t.Fatal(err)
	}
	return r, ctx
}

func TestRoomAndSessionRingsUseSeparatePools(t *testing.T) {
	roomNodes, gw := numbered("room", 2), numbered("gw", 3)
	sc := MustShardCounts(128, nil)
	sim := NewSimCluster(roomNodes, MustShardCounts(64, nil), gw, &sc, 0)
	router, ctx := newRouter(t, sim, "room-0")

	roomOwners, sessOwners := map[NodeID]bool{}, map[NodeID]bool{}
	for i := 0; i < 400; i++ {
		r, err := router.RouteRoom(ctx, 1, rb("room", i))
		if err != nil {
			t.Fatal(err)
		}
		roomOwners[r.Node] = true
		s, err := router.RouteSession(ctx, rb("sess", i))
		if err != nil {
			t.Fatal(err)
		}
		sessOwners[s.Node] = true
		if s.IsLocal {
			t.Fatal("room node must not host sessions")
		}
		if s.Address == nil || s.Address.Host != string(s.Node) {
			t.Fatalf("session route missing address: %+v", s)
		}
	}
	if len(roomOwners) != 2 || len(sessOwners) != 3 {
		t.Fatalf("owners: room=%v session=%v", roomOwners, sessOwners)
	}
}

func TestScalingGatewayTierDoesNotMoveRooms(t *testing.T) {
	sim := NewSimCluster(numbered("room", 2), MustShardCounts(64, nil), numbered("gw", 3), nil, 0)
	router, ctx := newRouter(t, sim, "room-0")
	before := map[int]NodeID{}
	for i := 0; i < 400; i++ {
		r, _ := router.RouteRoom(ctx, 1, rb("room", i))
		before[i] = r.Node
	}
	roomEpoch := router.RoomEpoch()
	sessEpoch := router.SessionEpoch()

	sim.AddSessionNode("gw-3")
	eventually(t, "session epoch bump", func() bool { return router.SessionEpoch() > sessEpoch })

	if router.RoomEpoch() != roomEpoch {
		t.Error("room epoch changed when only the session ring scaled")
	}
	for i := 0; i < 400; i++ {
		if r, _ := router.RouteRoom(ctx, 1, rb("room", i)); r.Node != before[i] {
			t.Fatalf("room %d moved", i)
		}
	}
}

func TestEveryNodeResolvesSameOwner(t *testing.T) {
	sim := NewSimCluster(numbered("n", 3), MustShardCounts(128, nil), nil, nil, 0)
	r0, ctx := newRouter(t, sim, "n-0")
	r1, _ := newRouter(t, sim, "n-1")
	for i := 0; i < 500; i++ {
		a, _ := r0.RouteRoom(ctx, 1, rb("room", i))
		b, _ := r1.RouteRoom(ctx, 1, rb("room", i))
		if a.Node != b.Node || a.Epoch != b.Epoch {
			t.Fatalf("room %d: %v vs %v", i, a, b)
		}
		if a.IsLocal != (a.Node == "n-0") || b.IsLocal != (b.Node == "n-1") {
			t.Fatalf("IsLocal wrong at room %d", i)
		}
	}
}

func TestEpochMonotonicAcrossMembershipAndCounts(t *testing.T) {
	sim := NewSimCluster(numbered("n", 2), MustShardCounts(64, nil), nil, nil, 0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src, err := sim.RoomSourceFor(ctx, "n-0")
	if err != nil {
		t.Fatal(err)
	}
	cur := func() Epoch { m, _ := src.Current(ctx); return m.Epoch() }
	if cur() != 0 {
		t.Fatalf("initial epoch %v, want 0", cur())
	}
	step := func(name string, f func()) {
		prev := cur()
		f()
		eventually(t, name, func() bool { return cur() > prev })
		if cur() != prev+1 {
			t.Fatalf("%s: epoch jumped %v -> %v", name, prev, cur())
		}
	}
	step("add n-2", func() { sim.AddRoomNode("n-2") })
	step("remove n-1", func() { sim.RemoveRoomNode("n-1") })
	step("counts", func() { sim.SetRoomCounts(MustShardCounts(64, map[Keyspace]int{1: 96})) })

	// A redundant counts change must not perturb the epoch.
	before := cur()
	sim.SetRoomCounts(MustShardCounts(64, map[Keyspace]int{1: 96}))
	time.Sleep(50 * time.Millisecond)
	if cur() != before {
		t.Error("redundant counts change bumped the epoch")
	}
	// Empty membership is ignored.
	for _, n := range sim.RoomNodes() {
		if len(sim.RoomNodes()) > 1 {
			sim.RemoveRoomNode(n)
		}
	}
}

func TestEveryNodeSeesRepartition(t *testing.T) {
	sim := NewSimCluster(numbered("n", 3), MustShardCounts(128, nil), nil, nil, 0)
	r0, _ := newRouter(t, sim, "n-0")
	r1, _ := newRouter(t, sim, "n-1")
	sim.SetRoomCounts(MustShardCounts(128, map[Keyspace]int{1: 256}))
	eventually(t, "both routers repartitioned", func() bool {
		return r0.RoomMap().Counts().ForKeyspace(1) == 256 && r1.RoomMap().Counts().ForKeyspace(1) == 256
	})
	if r0.RoomEpoch() != r1.RoomEpoch() {
		t.Error("nodes disagree on epoch")
	}
	for i := 0; i < 500; i++ {
		if r0.RoomMap().Owner(1, rb("room", i)) != r1.RoomMap().Owner(1, rb("room", i)) {
			t.Fatal("nodes disagree on owner after repartition")
		}
	}
}

func TestMonolithRoutesEverythingLocally(t *testing.T) {
	sim := NewSimCluster([]NodeID{"local"}, MustShardCounts(256, nil), nil, nil, 0)
	router, ctx := newRouter(t, sim, "local")
	for i := 0; i < 300; i++ {
		r, _ := router.RouteRoom(ctx, 1, rb("room", i))
		s, _ := router.RouteSession(ctx, rb("sess", i))
		if !r.IsLocal || r.Node != "local" || r.Address != nil || !s.IsLocal {
			t.Fatalf("not local: %+v %+v", r, s)
		}
	}
}

func TestCoLocatedRouterSharesEpoch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sim := NewSimCluster([]NodeID{"local"}, MustShardCounts(256, nil), nil, nil, 0)
	m := sim.RoomMembershipFor("local")
	src, err := NewInMemoryShardMapSource(m, MustShardCounts(256, nil), 0, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	src.Bind(ctx)
	router, err := NewCoLocatedShardRouter(ctx, m, src, sim.PeerLocator())
	if err != nil {
		t.Fatal(err)
	}
	if r, _ := router.RouteRoom(ctx, 30, []byte("any-room")); !r.IsLocal {
		t.Error("room not local")
	}
	if s, _ := router.RouteSession(ctx, []byte("any-session")); !s.IsLocal {
		t.Error("session not local")
	}
	if router.RoomEpoch() != router.SessionEpoch() {
		t.Error("co-located rings must share an epoch")
	}
}

func TestTopology(t *testing.T) {
	sim := NewSimCluster(numbered("n", 3), MustShardCounts(8, map[Keyspace]int{SessionKeyspace: 16}), nil, nil, 0)
	router, ctx := newRouter(t, sim, "n-0")
	topo, err := router.Topology(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(topo.Room.Nodes) != 3 || topo.Session.Counts.ForKeyspace(SessionKeyspace) != 16 {
		t.Fatalf("%+v", topo)
	}
	if !slices.IsSortedFunc(topo.Room.Nodes, func(a, b NodeAddress) int { return compareNodeIDs(a.Node, b.Node) }) {
		t.Error("topology nodes not sorted")
	}
	if topo.Room.Nodes[1].Address == nil || topo.Room.Nodes[1].Address.HostPort() != "n-1:0" {
		t.Errorf("address: %+v", topo.Room.Nodes[1])
	}
}

func TestOwnershipCoordinator(t *testing.T) {
	ctx := context.Background()
	coord := NewInMemoryOwnershipCoordinator()
	a, b := coord.CoordinatorFor("a"), coord.CoordinatorFor("b")

	la, _ := a.Acquire(ctx, 1, 7, 0)
	lb, _ := b.Acquire(ctx, 1, 7, 0)
	if la == nil || lb != nil || !la.IsValid() {
		t.Fatalf("exclusivity: %v %v", la, lb)
	}
	if again, _ := a.Acquire(ctx, 1, 7, 0); again != la {
		t.Error("re-entrant acquire must return the held lease")
	}
	if _, ok := la.FencingKey(); ok {
		t.Error("in-memory lease has no fencing key")
	}

	// Higher epoch preempts and fences out the older lease.
	lb, _ = b.Acquire(ctx, 1, 7, 1)
	if lb == nil || la.IsValid() || lb.FencingToken() <= la.FencingToken() {
		t.Fatalf("preemption failed: la.valid=%v", la.IsValid())
	}
	// Releasing the preempted lease must not evict the new holder.
	_ = la.Release(ctx)
	if c, _ := coord.CoordinatorFor("c").Acquire(ctx, 1, 7, 1); c != nil {
		t.Error("stale release evicted the current holder")
	}

	// Release frees the shard.
	_ = lb.Release(ctx)
	if lb.IsValid() {
		t.Error("released lease still valid")
	}
	if again, _ := a.Acquire(ctx, 1, 7, 0); again == nil {
		t.Error("shard not free after release")
	}
}

func TestStateCellConflatesAndCloses(t *testing.T) {
	c := NewStateCell(0)
	ctx, cancel := context.WithCancel(context.Background())
	w := c.Watch(ctx)
	if v := <-w; v != 0 {
		t.Fatalf("first emission %d", v)
	}
	for i := 1; i <= 10; i++ {
		c.Set(i)
	}
	if v := <-w; v != 10 {
		t.Fatalf("conflated emission %d, want 10", v)
	}
	cancel()
	eventually(t, "close", func() bool { _, ok := <-w; return !ok })
}

func TestParseClusterTopology(t *testing.T) {
	topo, err := ParseClusterTopology("lockers-0=a.internal:8080, lockers-1=b.internal:8080,c.internal:9", "lockers-1", "b.internal:8080")
	if err != nil {
		t.Fatal(err)
	}
	if topo.Self() != "lockers-1" || len(topo.Nodes()) != 3 {
		t.Fatalf("%v %v", topo.Self(), topo.Nodes())
	}
	if a, _ := topo.AddressOf("c.internal"); a.Port != 9 {
		t.Errorf("bare host:port entry: %+v", a)
	}
	if nil2, err := ParseClusterTopology("  ", "", ""); nil2 != nil || err != nil {
		t.Errorf("blank peers must mean monolith, got %v %v", nil2, err)
	}
	for name, args := range map[string][3]string{
		"no self id":     {"a=h:1", "", ""},
		"self missing":   {"a=h:1", "b", ""},
		"dup":            {"a=h:1,a=h:2", "a", ""},
		"bad port":       {"a=h:0", "a", ""},
		"no port":        {"a=h", "a", ""},
		"advertise diff": {"a=h:1", "a", "h:2"},
		"empty id":       {"=h:1", "a", ""},
	} {
		if _, err := ParseClusterTopology(args[0], args[1], args[2]); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// advertise supplies self's address when absent from peers' own entry.
	topo, err = ParseClusterTopology("a=h:1,b=h:2", "a", "h:1")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := NewStaticMembership(topo)
	if got := <-m.Changes(ctx); len(got) != 2 {
		t.Errorf("static membership: %v", got)
	}
	if a, _ := NewTopologyLocator(topo).AddressOf(ctx, "zzz"); a != nil {
		t.Error("unknown node must resolve to nil")
	}
}
