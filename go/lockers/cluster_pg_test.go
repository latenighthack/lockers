package lockers

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
	"github.com/latenighthack/lockers/go/internal/cluster"
	"github.com/latenighthack/lockers/go/internal/pgtest"
	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/testkit"
)

// ---- harness: in-process hosts on separate listeners sharing one PG ----

const (
	clTTL   = 1200 * time.Millisecond
	clRenew = 150 * time.Millisecond
)

type clNode struct {
	name string
	h    *Host
	srv  *http.Server
	ln   net.Listener
}

func (n *clNode) node() *cluster.Node { return n.h.cluster.node.Load() }

type clHarness struct {
	// workLease overrides the delivery work lease (default 2s); exts adds
	// extensions to every host (both set before the hosts start).
	workLease time.Duration
	exts      func(node string) []Extension

	t     *testing.T
	dsn   string
	redis string
	addrs map[string]string
	nodes map[string]*clNode
	order []string
	// access is every node's Config.AccessPolicy.
	access func([]byte, int32) Access
}

func newClHarness(t *testing.T, redisURL string, names ...string) *clHarness {
	t.Helper()
	return newClHarnessWith(t, &clHarness{redis: redisURL}, names...)
}

// newClHarnessWith starts the hosts of c (its options pre-set).
func newClHarnessWith(t *testing.T, c *clHarness, names ...string) *clHarness {
	t.Helper()
	c.t, c.dsn, c.addrs, c.nodes, c.order = t, pgtest.DSN(t), map[string]string{}, map[string]*clNode{}, names
	if c.workLease == 0 {
		c.workLease = 2 * time.Second
	}
	lns := map[string]net.Listener{}
	for _, n := range names {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns[n] = ln
		c.addrs[n] = ln.Addr().String()
	}
	for _, n := range names {
		c.start(n, lns[n])
	}
	c.waitSettled(names...)
	return c
}

func (c *clHarness) peers() string {
	var parts []string
	for _, n := range c.order {
		parts = append(parts, n+"="+c.addrs[n])
	}
	return strings.Join(parts, ",")
}

func (c *clHarness) start(name string, ln net.Listener) *clNode {
	c.t.Helper()
	if ln == nil {
		var err error
		if ln, err = net.Listen("tcp", c.addrs[name]); err != nil {
			c.t.Fatal(err)
		}
	}
	h, err := New(Config{Storage: StoragePostgres, DSN: c.dsn, PeerToken: "peer-secret", AdminToken: "admin", AccessPolicy: c.access,
		Cluster: &ClusterConfig{NodeID: name, Peers: c.peers(), PublicAddr: name + ".public.test:443",
			LeaseTTL: clTTL, RenewInterval: clRenew, WorkLease: c.workLease, RoomShards: 8, SessionShards: 8, Redis: c.redis}})
	if err != nil {
		c.t.Fatal(err)
	}
	if c.exts != nil {
		for _, e := range c.exts(name) {
			if err := h.Register(e); err != nil {
				c.t.Fatal(err)
			}
		}
	}
	if err := h.Open(context.Background()); err != nil {
		c.t.Fatal(err)
	}
	n := &clNode{name: name, h: h, ln: ln, srv: &http.Server{Handler: h.PrivilegedHandler()}}
	go func() { _ = n.srv.Serve(ln) }()
	c.nodes[name] = n
	c.t.Cleanup(func() { c.stop(name) })
	return n
}

// stop shuts a node down gracefully (hands off its partitions).
func (c *clHarness) stop(name string) {
	n := c.nodes[name]
	if n == nil {
		return
	}
	delete(c.nodes, name)
	_ = n.h.Shutdown(context.Background())
	_ = n.srv.Close()
}

// crash kills a node: its peer listener closes and nothing is released.
func (c *clHarness) crash(name string) {
	n := c.nodes[name]
	delete(c.nodes, name)
	_ = n.srv.Close()
	n.h.cluster.crashed.Store(true)
	_ = n.h.Shutdown(context.Background())
}

func (c *clHarness) waitSettled(names ...string) {
	c.t.Helper()
	testkit.Eventually(c.t, "cluster settled", func() bool {
		owned := map[string]bool{}
		for _, name := range names {
			n := c.nodes[name].node()
			if c.nodes[name].h.readiness() != nil || !n.Settled() || len(n.Live()) != len(names) {
				return false
			}
			for _, p := range n.Held() {
				if owned[p] {
					return false
				}
				owned[p] = true
			}
		}
		return len(owned) == c.partitionCount()
	})
}

// partitionCount is every owned partition: 8 room shards, the push shards,
// the expiry partition and the extension shards.
func (c *clHarness) partitionCount() int {
	n := 8 + 1 + extShards
	if p := c.any().h.pushSvc; p != nil {
		n += len(p.Partitions())
	}
	return n
}

// any returns a running node.
func (c *clHarness) any() *clNode {
	for _, n := range c.order {
		if c.nodes[n] != nil {
			return c.nodes[n]
		}
	}
	c.t.Fatal("no running node")
	return nil
}

// ---- client helpers (in-process public calls) ----

type clSession struct {
	id     []byte
	key    testkit.Key
	next   []byte
	stream *testkit.Stream
	done   chan error
	on     string
	rev    int64

	mu     sync.Mutex
	events map[string]int // event id -> times received
	order  map[string][]int64
}

func (s *clSession) sid() *commonv1.SessionId { return &commonv1.SessionId{RawValue: s.id} }

// sessionOwner finds the node whose session ring owns id.
func (c *clHarness) sessionOwner(id []byte) *clNode {
	c.t.Helper()
	var owner *clNode
	testkit.Eventually(c.t, "session owner", func() bool {
		for _, name := range c.order {
			n := c.nodes[name]
			if n == nil {
				continue
			}
			if o, err := n.node().SessionOwnership().Resolve(context.Background(), id); err == nil && o.Local {
				owner = n
				return true
			}
		}
		return false
	})
	return owner
}

func (c *clHarness) newSession(prefix string) *clSession {
	c.t.Helper()
	s := &clSession{id: []byte(prefix + "-" + strconv.FormatInt(time.Now().UnixNano(), 36)), key: testkit.NewKey(c.t),
		events: map[string]int{}, order: map[string][]int64{}}
	n := c.sessionOwner(s.id)
	create := &sessionv1.WatchSessionRequest{Request: &sessionv1.WatchSessionRequest_Create_{Create: &sessionv1.WatchSessionRequest_Create{
		SessionId: s.sid(), PublicKey: &commonv1.Secp256R1Key_PublicKey{RawValue: s.key.Public()}}}}
	c.watch(s, n, create)
	return s
}

func (c *clHarness) watch(s *clSession, n *clNode, first *sessionv1.WatchSessionRequest) sessionv1.WatchSessionResponse_Open_Result {
	c.t.Helper()
	st := testkit.NewStream(c.t)
	st.Push(first)
	done := make(chan error, 1)
	go func() { done <- n.h.session.session.WatchSession(st) }()
	o := st.Next(c.t).GetOpen()
	if o == nil {
		c.t.Fatal("no open frame")
	}
	if o.Result != sessionv1.WatchSessionResponse_Open_OK {
		return o.Result
	}
	s.next, s.stream, s.done, s.on = o.NextSequenceKey, st, done, n.name
	s.record(st, o.GetQueuedEvents())
	go s.pump(st)
	return o.Result
}

// pump records and acknowledges events.
func (s *clSession) pump(st *testkit.Stream) {
	for {
		select {
		case m := <-st.Out:
			s.record(st, m.GetEvents().GetEvent())
		case <-st.Context().Done():
			return
		}
	}
}

// record counts events (queued on Open, replayed or live) and acks them.
func (s *clSession) record(st *testkit.Stream, evs []*commonv1.Event) {
	if len(evs) == 0 {
		return
	}
	var acks []*sessionv1.EventAck
	s.mu.Lock()
	for _, e := range evs {
		s.events[string(e.GetEventId().GetRawValue())]++
		r := string(e.GetRoomId().GetRawValue())
		s.order[r] = append(s.order[r], e.GetRoomSequence())
		acks = append(acks, &sessionv1.EventAck{RoomId: e.RoomId, EventId: e.EventId})
	}
	s.mu.Unlock()
	st.Push(&sessionv1.WatchSessionRequest{Request: &sessionv1.WatchSessionRequest_Ack_{Ack: &sessionv1.WatchSessionRequest_Ack{Acks: acks}}})
}

// disconnect ends the session's stream.
func (s *clSession) disconnect() {
	if s.stream != nil {
		s.stream.Disconnect()
		select {
		case <-s.done:
		case <-time.After(5 * time.Second):
		}
		s.stream = nil
	}
}

// reopen opens the session on its current session owner.
func (c *clHarness) reopen(s *clSession) {
	c.t.Helper()
	testkit.Eventually(c.t, "reopen", func() bool {
		n := c.sessionOwner(s.id)
		open := &sessionv1.WatchSessionRequest{Request: &sessionv1.WatchSessionRequest_Open_{Open: &sessionv1.WatchSessionRequest_Open{
			SessionId: s.sid(), SequenceKeySignature: &commonv1.Signature{Signature: s.key.SignChallenge(s.id, s.next)}}}}
		return c.watch(s, n, open) == sessionv1.WatchSessionResponse_Open_OK
	})
}

func (c *clHarness) subscribe(s *clSession, room []byte) {
	c.t.Helper()
	s.rev++
	req := &roomv1.SubscriptionRequest{SessionId: s.sid(), RoomId: &commonv1.RoomId{RawValue: room}, IntentRevision: s.rev,
		Kind: &roomv1.SubscriptionRequest_Subscribe_{Subscribe: &roomv1.SubscriptionRequest_Subscribe{}}}
	req.Proof = s.key.Proof(c.t, signing.OpSubscription, req, time.Now().UnixMilli())
	r, err := c.any().h.room.Subscription(context.Background(), req)
	if err != nil || r.Result != roomv1.SubscriptionResponse_OK {
		c.t.Fatalf("subscribe: %v %v", r, err)
	}
}

// write commits locker id in room (parent 0) through node n, retrying
// through redirects and handoffs. It returns true once the locker exists.
func (c *clHarness) write(n func() *clNode, room []byte, id string) error {
	req := &roomv1.PostLockerChangeRequest{RoomId: &commonv1.RoomId{RawValue: room}, LockerId: &commonv1.LockerId{RawValue: []byte(id)},
		ParentVersion: 0, Locker: &commonv1.Locker{Open: &commonv1.Locker_OpenLocker{EncodedPayload: []byte(id)}}}
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		target := n()
		if target == nil {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		r, err := target.h.room.PostLockerChange(ctx, req)
		cancel()
		switch {
		case err == nil && r.Result == roomv1.PostLockerChangeResponse_OK:
			return nil
		case err == nil && r.Result == roomv1.PostLockerChangeResponse_UPDATE_LOCAL_VERSION && r.Version >= 1:
			return nil // an earlier ambiguous attempt committed
		case err == nil && r.Result == roomv1.PostLockerChangeResponse_NOT_OWNER:
		case status.Code(err) == codes.Unavailable, status.Code(err) == codes.DeadlineExceeded, status.Code(err) == codes.Canceled:
		default:
			return fmt.Errorf("write %s: %v %v", id, r, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	return errors.New("write " + id + " never committed")
}

// committedEvents returns the delivery event ids committed for room.
func (c *clHarness) eventIDs(room []byte, lockers []string) map[string]bool {
	c.t.Helper()
	out := map[string]bool{}
	st := c.any().h.domainStore()
	_ = st.View(context.Background(), func(tx store.ReadTx) error {
		var keys []store.LockerKey
		for _, l := range lockers {
			keys = append(keys, store.LockerKey{ID: []byte(l)})
		}
		ls, err := tx.GetLockers(store.SystemActor, room, keys)
		if err != nil {
			return err
		}
		if len(ls) != len(lockers) {
			c.t.Fatalf("lockers committed %d want %d", len(ls), len(lockers))
		}
		return nil
	})
	return out
}

// received waits until s received exactly the lockers' events of room.
func (c *clHarness) expect(s *clSession, room []byte, n int) {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		s.mu.Lock()
		got := len(s.order[string(room)])
		seqs := append([]int64(nil), s.order[string(room)]...)
		s.mu.Unlock()
		if got >= n {
			break
		}
		if time.Now().After(deadline) {
			var inbox int
			_ = c.any().h.domainStore().View(context.Background(), func(tx store.ReadTx) error {
				p, err := tx.ReplayInbox(s.id, nil, nil, 64, 8<<20)
				inbox = len(p.Entries)
				return err
			})
			c.t.Fatalf("%s on %s: got %v, want %d events; inbox holds %d", s.id, s.on, seqs, n, inbox)
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(3 * clRenew) // anything extra would show up now
	s.mu.Lock()
	defer s.mu.Unlock()
	seqs := s.order[string(room)]
	seen := map[int64]bool{}
	for _, q := range seqs {
		if seen[q] {
			c.t.Fatalf("%s: room sequence %d delivered twice (%v)", s.id, q, seqs)
		}
		seen[q] = true
	}
	if len(seen) != n {
		c.t.Fatalf("%s: got %d distinct events, want %d (%v)", s.id, len(seen), n, seqs)
	}
	for q := int64(1); q <= int64(n); q++ {
		if !seen[q] {
			c.t.Fatalf("%s: event %d lost (%v)", s.id, q, seqs)
		}
	}
}

// roomOwnedBy finds a room whose authority partition node holds.
func (c *clHarness) roomOwnedBy(name string) []byte {
	c.t.Helper()
	n := c.nodes[name].node()
	for i := 0; i < 10000; i++ {
		room := []byte(fmt.Sprintf("room-%s-%d", name, i))
		p, err := n.RoomOwnership().Resolve(context.Background(), 0, room)
		if err == nil && p.Local {
			return room
		}
	}
	c.t.Fatalf("%s owns no room", name)
	return nil
}

func (c *clHarness) terminateBackend(pid uint32) {
	c.t.Helper()
	if _, err := c.any().h.db.store().Writer().ExecContext(context.Background(), `SELECT pg_terminate_backend($1)`, int64(pid)); err != nil {
		c.t.Fatal(err)
	}
}

func clRedis(t *testing.T) (url string, stop func(), start func()) {
	bin, err := exec.LookPath("redis-server")
	if err != nil {
		if bin, err = exec.LookPath("valkey-server"); err != nil {
			t.Skip("no redis-server or valkey-server on PATH")
		}
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	var (
		mu     sync.Mutex
		cmd    *exec.Cmd
		closed bool
	)
	// start may run from a timer after an interruption; it never fails the
	// test from there (a redis that stays down is itself a tested path).
	start = func() {
		mu.Lock()
		defer mu.Unlock()
		if closed || cmd != nil {
			return
		}
		c := exec.Command(bin, "--port", strconv.Itoa(port), "--bind", "127.0.0.1", "--save", "", "--appendonly", "no")
		if err := c.Start(); err != nil {
			return
		}
		cmd = c
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			if conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port)); err == nil {
				conn.Close()
				return
			}
		}
	}
	stop = func() {
		mu.Lock()
		defer mu.Unlock()
		if cmd != nil && cmd.Process != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
		cmd = nil
	}
	start()
	t.Cleanup(func() {
		mu.Lock()
		closed = true
		mu.Unlock()
		stop()
	})
	return fmt.Sprintf("redis://127.0.0.1:%d/0", port), stop, start
}

// ---- scenarios ----

// withVariants runs a scenario without Redis and with the Redis directory
// cache (interrupting Redis mid-scenario where the scenario allows).
func withVariants(t *testing.T, run func(t *testing.T, c *clHarness, interruptRedis func())) {
	t.Run("postgres", func(t *testing.T) {
		c := newClHarness(t, "", "a", "b", "c")
		run(t, c, func() {})
	})
	t.Run("redis", func(t *testing.T) {
		url, stop, start := clRedis(t)
		c := newClHarness(t, url, "a", "b", "c")
		run(t, c, func() {
			stop()
			time.AfterFunc(4*clRenew, start)
		})
	})
}

func TestClusterCrossNodeDelivery(t *testing.T) {
	withVariants(t, func(t *testing.T, c *clHarness, interrupt func()) {
		room := c.roomOwnedBy("a")
		subs := []*clSession{c.newSession("s1"), c.newSession("s2"), c.newSession("s3")}
		for _, s := range subs {
			c.subscribe(s, room)
		}
		var lockers []string
		for i := 0; i < 30; i++ {
			if i == 10 {
				interrupt()
			}
			id := fmt.Sprintf("w%02d", i)
			via := c.order[i%3] // writes through every node: non-owners forward
			if err := c.write(func() *clNode { return c.nodes[via] }, room, id); err != nil {
				t.Fatal(err)
			}
			lockers = append(lockers, id)
		}
		c.eventIDs(room, lockers)
		for _, s := range subs {
			c.expect(s, room, len(lockers))
		}
	})
}

func TestClusterPeerLossTakeover(t *testing.T) {
	withVariants(t, func(t *testing.T, c *clHarness, interrupt func()) {
		room := c.roomOwnedBy("c")
		s := c.newSession("pl")
		c.subscribe(s, room)
		for i := 0; i < 5; i++ {
			if err := c.write(func() *clNode { return c.nodes["a"] }, room, fmt.Sprintf("pre%d", i)); err != nil {
				t.Fatal(err)
			}
		}
		owned := c.nodes["c"].node().Held()
		onC := s.on == "c"
		crashed := time.Now()
		interrupt()
		c.crash("c")
		deadline := clTTL + 2*clRenew
		testkit.Eventually(t, "takeover", func() bool {
			for _, p := range owned {
				if !c.nodes["a"].node().Owns(p) && !c.nodes["b"].node().Owns(p) {
					return false
				}
			}
			return true
		})
		if took := time.Since(crashed); took > deadline+500*time.Millisecond {
			t.Fatalf("takeover took %v (deadline %v)", took, deadline)
		}
		if onC {
			c.reopen(s) // the session ring moved too
		}
		for i := 0; i < 5; i++ {
			if err := c.write(func() *clNode { return c.nodes["b"] }, room, fmt.Sprintf("post%d", i)); err != nil {
				t.Fatal(err)
			}
		}
		c.expect(s, room, 10)
	})
}

func TestClusterStaleEpochRejected(t *testing.T) {
	c := newClHarness(t, "", "a", "b", "c")
	room := c.roomOwnedBy("a")
	p, err := c.nodes["a"].node().RoomOwnership().Resolve(context.Background(), 0, room)
	if err != nil || !p.Local {
		t.Fatal(p, err)
	}
	c.stop("a")
	c.waitSettled("b", "c")
	st := c.any().h.domainStore()
	err = st.InTx(context.Background(), func(tx store.Tx) error {
		_, err := tx.CommitBatch(store.CommitBatch{Room: room, Partition: p.Partition, Fence: p.Fence, Actor: store.SystemActor,
			Writes: []store.LockerWrite{{Key: store.LockerKey{ID: []byte("stale")}, Value: []byte("x")}},
			Now:    store.UnixMillis(time.Now().UnixMilli())})
		return err
	})
	if !errors.Is(err, store.ErrEpochStale) && !errors.Is(err, store.ErrNotOwner) {
		t.Fatalf("stale fence commit: %v", err)
	}
	// Unfenced commits are refused in cluster mode.
	err = st.InTx(context.Background(), func(tx store.Tx) error {
		_, err := tx.CommitBatch(store.CommitBatch{Room: room, Partition: p.Partition, Fence: store.Fence{Partition: p.Partition},
			Actor: store.SystemActor, Writes: []store.LockerWrite{{Key: store.LockerKey{ID: []byte("unfenced")}, Value: []byte("x")}},
			Now: store.UnixMillis(time.Now().UnixMilli())})
		return err
	})
	if !errors.Is(err, store.ErrEpochStale) {
		t.Fatalf("unfenced commit: %v", err)
	}
	if err := c.write(func() *clNode { return c.nodes["b"] }, room, "fresh"); err != nil {
		t.Fatal(err)
	}
}

// Gateway migration: the session's ring shard moves A→B; it reconnects on B
// while A's stream lingers; A's delayed release must not clobber B, and
// delivery follows B.
func TestClusterGatewayMigration(t *testing.T) {
	withVariants(t, func(t *testing.T, c *clHarness, interrupt func()) {
		s := c.newSession("gm")
		from := s.on
		to := "a"
		if from == "a" {
			to = "b"
		}
		room := c.roomOwnedBy("c")
		c.subscribe(s, room)
		if err := c.write(func() *clNode { return c.nodes["c"] }, room, "m0"); err != nil {
			t.Fatal(err)
		}
		c.expect(s, room, 1)
		// Move the session's shard to `to`.
		n := c.nodes[from].node()
		spec, err := n.Control().LoadMap(context.Background(), cluster.SessionRing)
		if err != nil {
			t.Fatal(err)
		}
		spec.Version++
		spec.Overrides = map[string]string{}
		for sh := 0; sh < spec.Default; sh++ {
			spec.Overrides[cluster.OverrideKey(-1, sh)] = to
		}
		if err := n.Control().PublishMap(context.Background(), cluster.SessionRing, spec); err != nil {
			t.Fatal(err)
		}
		old := s.stream
		oldDone := s.done
		interrupt()
		testkit.Eventually(t, "session moved", func() bool { return c.sessionOwner(s.id).name == to })
		c.reopen(s) // new stream on `to`; the old one on `from` is still open
		if s.on != to {
			t.Fatalf("reopened on %s", s.on)
		}
		genOld, _ := c.nodes[from].h.cluster.reg.Load().Generation(s.id)
		// The old stream ends late: its release must not clobber the new claim.
		old.Disconnect()
		<-oldDone
		_ = genOld
		time.Sleep(3 * clRenew)
		e, err := c.nodes[to].h.cluster.reg.Load().RemoteSessions(context.Background(), []store.SessionID{s.id})
		if err != nil || len(e) != 0 {
			t.Fatalf("new gateway treats the session as remote: %v %v", e, err)
		}
		if moved, _ := c.nodes[from].h.cluster.reg.Load().RemoteSessions(context.Background(), []store.SessionID{s.id}); len(moved) != 1 {
			t.Fatal("old gateway accepts stale delivery")
		}
		for i := 1; i < 6; i++ {
			if err := c.write(func() *clNode { return c.nodes["c"] }, room, fmt.Sprintf("m%d", i)); err != nil {
				t.Fatal(err)
			}
		}
		c.expect(s, room, 6)
	})
}

func TestClusterOfflineDelivery(t *testing.T) {
	withVariants(t, func(t *testing.T, c *clHarness, interrupt func()) {
		room := c.roomOwnedBy("b")
		s := c.newSession("off")
		c.subscribe(s, room)
		s.disconnect()
		interrupt()
		for i := 0; i < 8; i++ {
			if err := c.write(func() *clNode { return c.nodes[c.order[i%3]] }, room, fmt.Sprintf("o%d", i)); err != nil {
				t.Fatal(err)
			}
		}
		c.reopen(s)
		c.expect(s, room, 8)
	})
}

// Reshard during writes: shards move between nodes (map publishes) while a
// writer commits through every node; every event is delivered exactly once.
func TestClusterReshardDuringWrites(t *testing.T) {
	withVariants(t, func(t *testing.T, c *clHarness, interrupt func()) {
		rooms := [][]byte{c.roomOwnedBy("a"), c.roomOwnedBy("b"), c.roomOwnedBy("c")}
		s := c.newSession("rs")
		for _, r := range rooms {
			c.subscribe(s, r)
		}
		const perRoom = 24
		var wg sync.WaitGroup
		errs := make(chan error, len(rooms))
		for ri, r := range rooms {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < perRoom; i++ {
					via := c.order[(i+ri)%3]
					if err := c.write(func() *clNode { return c.nodes[via] }, r, fmt.Sprintf("x%02d", i)); err != nil {
						errs <- err
						return
					}
				}
			}()
		}
		ctl := c.nodes["a"].node().Control()
		for step, target := range []string{"b", "c", "a", ""} {
			time.Sleep(4 * clRenew)
			if step == 1 {
				interrupt()
			}
			spec, err := ctl.LoadMap(context.Background(), cluster.RoomRing)
			if err != nil {
				t.Fatal(err)
			}
			spec.Version++
			spec.Overrides = map[string]string{}
			if target != "" {
				for sh := 0; sh < 8; sh += 2 { // move half the shards
					spec.Overrides[cluster.OverrideKey(0, sh)] = target
				}
			}
			if err := ctl.PublishMap(context.Background(), cluster.RoomRing, spec); err != nil {
				t.Fatal(err)
			}
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
		for _, r := range rooms {
			c.expect(s, r, perRoom)
		}
		c.waitSettled("a", "b", "c")
	})
}

// Listener disconnect and recovery: the control and work LISTEN connections
// are severed; the node withholds routes, re-subscribes, reloads and
// recovers, and writes and deliveries continue.
func TestClusterListenerDisconnectRecovery(t *testing.T) {
	withVariants(t, func(t *testing.T, c *clHarness, interrupt func()) {
		room := c.roomOwnedBy("a")
		s := c.newSession("ld")
		c.subscribe(s, room)
		a := c.nodes["a"]
		pid := a.h.cluster.ctl.Listener().BackendPID()
		wpid := a.h.listener.BackendPID()
		if pid == 0 || wpid == 0 {
			t.Fatal("listeners not connected")
		}
		recov := a.h.listener.Stats().Recoveries
		interrupt()
		c.terminateBackend(pid)
		c.terminateBackend(wpid)
		testkit.Eventually(t, "control resubscribed", func() bool {
			p := a.h.cluster.ctl.Listener().BackendPID()
			return p != 0 && p != pid
		})
		testkit.Eventually(t, "work listener recovered", func() bool { return a.h.listener.Stats().Recoveries > recov })
		c.waitSettled("a", "b", "c")
		for i := 0; i < 6; i++ {
			if err := c.write(func() *clNode { return c.nodes[c.order[i%3]] }, room, fmt.Sprintf("l%d", i)); err != nil {
				t.Fatal(err)
			}
		}
		c.expect(s, room, 6)
	})
}
