package lockers

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
	"github.com/latenighthack/lockers/go/internal/push"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/testkit"
)

// hardCrash kills a node mid-flight: its peer listener closes and its
// ownership runtime halts without releasing anything, but in-flight work
// (stalled by the test) is left running, as in a frozen process. The host is
// shut down at cleanup.
func (c *clHarness) hardCrash(name string) *clNode {
	n := c.nodes[name]
	delete(c.nodes, name)
	_ = n.srv.Close()
	n.h.cluster.crashed.Store(true)
	n.node().Crash()
	c.t.Cleanup(func() { _ = n.h.Shutdown(context.Background()) })
	return n
}

// Crash takeover latency: an event claimed by the owner that dies mid-delivery
// is delivered by the new owner within the takeover deadline plus a small
// bound (the dead owner's 30s work lease is voided by the new fence), exactly
// once, and the deposed owner's late settle cannot clobber it.
func TestClusterCrashMidDeliveryTakeover(t *testing.T) {
	c := newClHarnessWith(t, &clHarness{workLease: 30 * time.Second}, "a", "b", "c")
	room := c.roomOwnedBy("c")
	var s *clSession
	for i := 0; i < 32; i++ {
		s = c.newSession(fmt.Sprintf("cm%d", i))
		if s.on != "c" {
			break
		}
		s.disconnect()
	}
	if s.on == "c" {
		t.Fatal("no session gateway off c")
	}
	c.subscribe(s, room)
	if err := c.write(func() *clNode { return c.nodes["a"] }, room, "w0"); err != nil {
		t.Fatal(err)
	}
	c.expect(s, room, 1)

	// Stall c's next delivery after it claimed the event.
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var once sync.Once
	unstall := func() { once.Do(func() { close(release) }) }
	gate := func(ctx context.Context) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		return errors.New("deposed owner resumed")
	}
	cn := c.nodes["c"]
	cn.h.cluster.remoteGate.Store(&gate)
	if err := c.write(func() *clNode { return c.nodes["a"] }, room, "w1"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("c never started delivering")
	}
	crashed := time.Now()
	c.hardCrash("c")
	t.Cleanup(unstall)            // runs before the crashed host's shutdown
	deadline := clTTL + 2*clRenew // takeover deadline
	bound := 1500 * time.Millisecond
	testkit.Eventually(t, "event delivered after takeover", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.order[string(room)]) >= 2
	})
	if took := time.Since(crashed); took > deadline+bound {
		t.Fatalf("delivery after crash took %v, want <= takeover deadline %v + %v (work lease 30s)", took, deadline, bound)
	} else {
		t.Logf("delivered %v after the crash (takeover deadline %v)", took, deadline)
	}
	// The deposed owner wakes up: its settle must fail on the voided lease
	// and it must not deliver again.
	unstall()
	c.expect(s, room, 2)
	if err := c.write(func() *clNode { return c.nodes["b"] }, room, "w2"); err != nil {
		t.Fatal(err)
	}
	c.expect(s, room, 3)
}

// Push partitions have exactly one active worker cluster-wide: no push is
// ever sent by two nodes at once, each is sent once, and pushes keep flowing
// after a peer is lost.
func TestClusterPushSingleWorker(t *testing.T) {
	c := newClHarness(t, "", "a", "b", "c")
	var (
		mu         sync.Mutex
		inflight   = map[string]string{}
		sends      = map[string][]string{}
		violations []string
	)
	for _, name := range c.order {
		node := name
		for _, sk := range c.nodes[name].h.pushSinks {
			sk.Script = func(a push.SinkAttempt, _ int) push.Result {
				k := a.Push.GetTitle()
				mu.Lock()
				if o, ok := inflight[k]; ok {
					violations = append(violations, fmt.Sprintf("%s sent by %s while %s was sending", k, node, o))
				}
				inflight[k] = node
				sends[k] = append(sends[k], node)
				mu.Unlock()
				time.Sleep(15 * time.Millisecond)
				mu.Lock()
				delete(inflight, k)
				mu.Unlock()
				return push.Result{Kind: push.Accepted}
			}
		}
	}
	// Held push partitions are disjoint and complete (waitSettled), and each
	// node's push worker runs exactly the partitions it holds.
	for _, name := range c.order {
		n := c.nodes[name]
		var held []string
		for _, p := range n.node().Held() {
			if push.IsPartition(p) {
				held = append(held, p)
			}
		}
		testkit.Eventually(t, "push worker matches ownership", func() bool {
			got := n.h.pushSvc.Assigned()
			sort.Strings(got)
			return slices.Equal(got, held)
		})
	}
	ctx := context.Background()
	var sessions [][]byte
	st := c.any().h.domainStore()
	for i := 0; i < 16; i++ {
		id := []byte(fmt.Sprintf("push-session-%02d", i))
		sessions = append(sessions, id)
		if err := st.InTx(ctx, func(tx store.Tx) error {
			if _, err := tx.AdmitSession(store.Session{ID: id, NextKeyMaterial: make([]byte, 32)}); err != nil {
				return err
			}
			reg, _ := proto.Marshal(&pushv1.PushRegistration{Backend: &pushv1.PushRegistration_Fcm{Fcm: &pushv1.FcmRegistration{RegistrationToken: fmt.Sprintf("tok-%d", i)}}})
			_, err := tx.ApplyPushCredential(id, 2, reg, 1)
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	send := func(prefix string, via []string, n int) []string {
		var titles []string
		for i := 0; i < n; i++ {
			title := fmt.Sprintf("%s-%02d", prefix, i)
			titles = append(titles, title)
			node := c.nodes[via[i%len(via)]]
			r, err := node.h.pushBridge.SendPush(ctx, &pushv1.SendPushRequest{SessionId: &commonv1.SessionId{RawValue: sessions[i%len(sessions)]},
				Push: &commonv1.Push{Title: title}})
			if err != nil || r.Result != pushv1.SendPushResponse_OK {
				t.Fatalf("send push: %v %v", r, err)
			}
		}
		return titles
	}
	waitSent := func(titles []string) {
		testkit.Eventually(t, "pushes sent", func() bool {
			mu.Lock()
			defer mu.Unlock()
			for _, k := range titles {
				if len(sends[k]) == 0 {
					return false
				}
			}
			return true
		})
	}
	first := send("p1", c.order, 48)
	waitSent(first)
	time.Sleep(3 * clRenew)
	mu.Lock()
	for _, k := range first {
		if len(sends[k]) != 1 {
			t.Errorf("%s sent %d times (%v)", k, len(sends[k]), sends[k])
		}
	}
	mu.Unlock()

	c.crash("c")
	second := send("p2", []string{"a", "b"}, 48)
	waitSent(second)
	time.Sleep(3 * clRenew)
	mu.Lock()
	defer mu.Unlock()
	for _, k := range second {
		if len(sends[k]) != 1 || sends[k][0] == "c" {
			t.Errorf("%s after peer loss: sends %v", k, sends[k])
		}
	}
	if len(violations) > 0 {
		t.Fatalf("concurrent sends: %v", violations)
	}
}

// The retention-expiry partition has a single owner; non-owners forward due
// expiries to it with one hint; it moves on takeover.
func TestClusterExpirySingleOwner(t *testing.T) {
	c := newClHarness(t, "", "a", "b", "c")
	owner := func() []string {
		var out []string
		for _, name := range c.order {
			if n := c.nodes[name]; n != nil && n.h.expiry.isOwner() {
				out = append(out, name)
			}
		}
		return out
	}
	testkit.Eventually(t, "one expiry owner", func() bool { return len(owner()) == 1 })
	o := owner()[0]
	var other string
	for _, name := range c.order {
		if name != o {
			other = name
			break
		}
	}
	ownerDrains := c.nodes[o].h.expiry.w.Stats().Drains
	otherDrains := c.nodes[other].h.expiry.w.Stats().Drains
	// A non-owner's commit reports an expiry that is already due: its
	// forward timer fires and one hint wakes the owner's drain.
	c.nodes[other].h.expiry.schedule(store.UnixMillis(time.Now().Add(-2 * time.Minute).UnixMilli()))
	testkit.Eventually(t, "owner drained on the forwarded hint", func() bool {
		return c.nodes[o].h.expiry.w.Stats().Drains > ownerDrains
	})
	if got := c.nodes[other].h.expiry.w.Stats().Drains; got != otherDrains {
		t.Fatalf("non-owner drained expiry (%d -> %d)", otherDrains, got)
	}
	c.crash(o)
	testkit.Eventually(t, "expiry owner after takeover", func() bool {
		got := owner()
		return len(got) == 1 && got[0] != o
	})
}

// ---- HostDeps.Owned ----

type deadlineRec struct {
	mu    sync.Mutex
	runs  map[string]map[string]int // name → node → runs
	fired map[string][]string       // deadline id → nodes
}

func (r *deadlineRec) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.runs, r.fired = map[string]map[string]int{}, map[string][]string{}
}

type deadlineExt struct {
	node  string
	names []string
	rec   *deadlineRec
	deps  HostDeps
}

func (e *deadlineExt) Name() string { return "deadlines" }
func (e *deadlineExt) Migrations() []Migration {
	return []Migration{{Version: 1, Name: "deadlines", SQL: map[Dialect]string{
		DialectPostgres: `CREATE TABLE ext_deadlines (id TEXT PRIMARY KEY, name TEXT NOT NULL, due BIGINT NOT NULL)`}}}
}
func (e *deadlineExt) Register(Registrar) error   { return nil }
func (e *deadlineExt) Stop(context.Context) error { return nil }

func (e *deadlineExt) Start(_ context.Context, deps HostDeps) error {
	e.deps = deps
	for _, name := range e.names {
		deps.Owned.Subscribe(name, func(ctx context.Context) { e.run(ctx, name) })
	}
	return nil
}

// run is the extension's fn: fire what is due (from durable state), then
// re-arm the next deadline.
func (e *deadlineExt) run(ctx context.Context, name string) {
	e.rec.mu.Lock()
	if e.rec.runs[name] == nil {
		e.rec.runs[name] = map[string]int{}
	}
	e.rec.runs[name][e.node]++
	e.rec.mu.Unlock()
	now := time.Now().UnixMilli()
	var due []string
	var next int64
	err := e.deps.DB.InTx(ctx, func(tx Tx) error {
		due, next = nil, 0
		rows, err := tx.QueryContext(ctx, `SELECT id FROM ext_deadlines WHERE name = $1 AND due <= $2`, name, now)
		if err != nil {
			return err
		}
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			due = append(due, id)
		}
		rows.Close()
		if _, err := tx.ExecContext(ctx, `DELETE FROM ext_deadlines WHERE name = $1 AND due <= $2`, name, now); err != nil {
			return err
		}
		var n *int64
		if err := tx.QueryRowContext(ctx, `SELECT min(due) FROM ext_deadlines WHERE name = $1`, name).Scan(&n); err != nil {
			return err
		}
		if n != nil {
			next = *n
		}
		return nil
	})
	if err != nil {
		return
	}
	e.rec.mu.Lock()
	for _, id := range due {
		e.rec.fired[id] = append(e.rec.fired[id], e.node)
	}
	e.rec.mu.Unlock()
	if next > 0 {
		e.deps.Owned.Schedule(name, time.UnixMilli(next))
	}
}

// An extension's owned partitions run on exactly one node; deadlines fire
// once; after the owner is killed the new owner's recovery run re-arms and
// fires them.
func TestClusterOwnedScheduler(t *testing.T) {
	rec := &deadlineRec{}
	rec.reset()
	var names []string
	for i := 0; i < 12; i++ {
		names = append(names, fmt.Sprintf("deadlines/%d", i))
	}
	c := newClHarnessWith(t, &clHarness{exts: func(node string) []Extension {
		return []Extension{&deadlineExt{node: node, names: names, rec: rec}}
	}}, "a", "b", "c")
	ownerOf := func(name string) string {
		for _, n := range c.order {
			if c.nodes[n] != nil && c.nodes[n].node().Owns(extShardOf(name)) {
				return n
			}
		}
		return ""
	}
	ctx := context.Background()
	insert := func(via string, id, name string, due time.Time) {
		h := c.nodes[via].h
		if err := h.db.InTx(ctx, func(tx Tx) error {
			_, err := tx.ExecContext(ctx, `INSERT INTO ext_deadlines (id, name, due) VALUES ($1, $2, $3)`, id, name, due.UnixMilli())
			if err == nil {
				// Owner or not: the hint commits with the row.
				h.owned.WakeAfterCommit(tx, name)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	rec.reset()
	start := time.Now()
	var ids []string
	for i, name := range names {
		via := c.order[i%3]
		for j, d := range []time.Duration{300 * time.Millisecond, 700 * time.Millisecond} {
			id := fmt.Sprintf("p1-%d-%d", i, j)
			ids = append(ids, id)
			insert(via, id, name, start.Add(d))
		}
		// Schedule from a node that is (usually) not the owner: a hint.
		c.nodes[c.order[(i+1)%3]].h.owned.Schedule(name, start.Add(300*time.Millisecond))
	}
	testkit.Eventually(t, "deadlines fired", func() bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		for _, id := range ids {
			if len(rec.fired[id]) == 0 {
				return false
			}
		}
		return true
	})
	time.Sleep(3 * clRenew)
	rec.mu.Lock()
	for _, id := range ids {
		if len(rec.fired[id]) != 1 {
			t.Errorf("%s fired %v", id, rec.fired[id])
		}
	}
	byOwner := map[string][]string{}
	for _, name := range names {
		o := ownerOf(name)
		byOwner[o] = append(byOwner[o], name)
		for node := range rec.runs[name] {
			if node != o {
				t.Errorf("%s ran on %s; owner is %s (%v)", name, node, o, rec.runs[name])
			}
		}
	}
	rec.mu.Unlock()
	if t.Failed() {
		t.FailNow()
	}
	// Kill an owner with armed, durable deadlines.
	victim := "c"
	if len(byOwner[victim]) == 0 {
		for n, ns := range byOwner {
			if len(ns) > 0 {
				victim = n
			}
		}
	}
	rec.reset()
	due := time.Now().Add(2500 * time.Millisecond)
	var later []string
	for i, name := range byOwner[victim] {
		id := fmt.Sprintf("p2-%d", i)
		later = append(later, id)
		insert(victim, id, name, due)
	}
	testkit.Eventually(t, "owner armed", func() bool {
		armed := c.nodes[victim].h.owned.s.w.Armed()
		for _, name := range byOwner[victim] {
			if _, ok := armed[name]; !ok {
				return false
			}
		}
		return true
	})
	c.crash(victim)
	testkit.Eventually(t, "deadlines fired by the new owner", func() bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		for _, id := range later {
			if len(rec.fired[id]) == 0 {
				return false
			}
		}
		return true
	})
	if time.Now().Before(due) {
		t.Fatal("fired before due")
	}
	time.Sleep(3 * clRenew)
	rec.mu.Lock()
	defer rec.mu.Unlock()
	for _, id := range later {
		if len(rec.fired[id]) != 1 || rec.fired[id][0] == victim {
			t.Errorf("%s fired %v (victim %s)", id, rec.fired[id], victim)
		}
	}
	for _, name := range byOwner[victim] {
		o := ownerOf(name)
		for node := range rec.runs[name] {
			if node != o && node != victim {
				t.Errorf("%s ran on %s after takeover; owner %s", name, node, o)
			}
		}
	}
}
