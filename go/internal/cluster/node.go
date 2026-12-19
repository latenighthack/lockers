package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/latenighthack/lockers/go/internal/ring"
	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/store"
)

// Hooks connect the node to the host's workers. All are optional.
type Hooks struct {
	// Assign is called after a partition was acquired (fenced). The host
	// assigns it to its delivery and agent workers, which recovers its
	// durable work once.
	Assign func(partitions ...string)
	// Release is called when a partition is being handed off or was lost:
	// workers stop claiming it.
	Release func(partitions ...string)
	// Quiesce waits (bounded by ctx) until in-flight work of partition
	// finished after Release.
	Quiesce func(ctx context.Context, partition string)
	// Tick runs on the liveness cadence after lease renewal (session
	// directory claim renewal). It must not search for work.
	Tick func(ctx context.Context, now time.Time)
}

type member struct {
	owner   string // owner identity holding the member lease
	peer    string // roster peer address
	public  string // validated public address ("" when invalid)
	expires store.UnixMillis
}

// Stats are cumulative counters (observability and tests).
type Stats struct {
	Acquired, Released, Lost, Renewals, RenewFailures, Reconciles uint64
}

// Node is one cluster member's ownership runtime.
type Node struct {
	cfg   Config
	owner string
	st    store.Store
	ctl   Control
	hooks Hooks

	recMu sync.Mutex // serialises reconcile, acquisition and handoff

	mu            sync.RWMutex
	roomSpec      MapSpec
	sessSpec      MapSpec
	roomMap       *ring.ShardMap
	sessMap       *ring.ShardMap
	live          map[string]member
	held          map[string]store.Epoch
	draining      map[string]bool
	routes        map[string]store.Owner // remote owner rows by partition
	blocked       map[string]store.UnixMillis
	acquireFailed map[string]bool
	verify        map[string]bool
	connected     bool // control subscription in effect
	certain       bool // connected and state reloaded since
	controlLostAt time.Time
	lastRenewOK   time.Time
	joined        bool     // member lease held as of the last renewal
	extra         []string // owned non-room partitions (push, expiry, ext)
	started       bool
	stopped       bool

	kick         chan struct{}
	needReload   atomic.Bool
	needRenew    atomic.Bool
	renewTimer   sched.Timer
	blockTimer   sched.Timer
	blockTimerAt store.UnixMillis
	unsubscribe  func()
	cancel       context.CancelFunc
	done         chan struct{}

	acquired, released, lost, renewals, renewFailures, reconciles atomic.Uint64
}

// New builds a stopped node over the shared store and control.
func New(cfg Config, st store.Store, ctl Control) (*Node, error) {
	c, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	return &Node{cfg: c, owner: newOwnerID(c.NodeID), st: st, ctl: ctl,
		live: map[string]member{}, held: map[string]store.Epoch{}, draining: map[string]bool{},
		routes: map[string]store.Owner{}, blocked: map[string]store.UnixMillis{}, acquireFailed: map[string]bool{},
		verify: map[string]bool{}, kick: make(chan struct{}, 1), done: make(chan struct{})}, nil
}

// SetHooks installs worker hooks. Call before Start.
func (n *Node) SetHooks(h Hooks) { n.hooks = h }

// AddPartitions registers owned partitions beyond the room authority
// partitions (push shards, the retention-expiry partition, extension
// partitions). Each has one owner cluster-wide: the owner of the room-ring
// shard its name hashes to, so it moves with that shard through the same
// release-then-acquire handoff, gets its own fence epoch, and is recovered
// on takeover. Every node must register the same set. Call before Start.
func (n *Node) AddPartitions(partitions ...string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, p := range partitions {
		if !slices.Contains(n.extra, p) {
			n.extra = append(n.extra, p)
		}
	}
}

// Fence returns the ownership fence of partition while this node holds it
// (not draining, authority valid). Work claims carry it.
func (n *Node) Fence(partition string) (store.Fence, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	e, ok := n.held[partition]
	if !ok || n.draining[partition] || !n.authorityLocked(n.now()) {
		return store.Fence{}, false
	}
	return store.Fence{Partition: partition, Node: n.owner, Epoch: e}, true
}

// Verify re-reads partition's claim on the ownership loop (a fenced commit
// or claim was refused: the fence may have moved).
func (n *Node) Verify(partition string) {
	n.mu.Lock()
	if _, ok := n.held[partition]; ok {
		n.verify[partition] = true
	}
	n.mu.Unlock()
	n.signal()
}

// Config returns the effective configuration.
func (n *Node) Config() Config { return n.cfg }

// OwnerID is this process's owner identity ("<node>#<incarnation>"): the
// fence node, the gateway directory node and the delivery worker node.
func (n *Node) OwnerID() string { return n.owner }

// PeerAddr is this node's roster peer address.
func (n *Node) PeerAddr() string { return n.cfg.Peers[n.cfg.NodeID] }

// Stats returns counters.
func (n *Node) Stats() Stats {
	return Stats{Acquired: n.acquired.Load(), Released: n.released.Load(), Lost: n.lost.Load(),
		Renewals: n.renewals.Load(), RenewFailures: n.renewFailures.Load(), Reconciles: n.reconciles.Load()}
}

func (n *Node) now() time.Time { return n.cfg.Clock.Now() }

func millis(t time.Time) store.UnixMillis { return store.UnixMillis(t.UnixMilli()) }

func (n *Node) signal() {
	select {
	case n.kick <- struct{}{}:
	default:
	}
}

// ---- control sink ----

type sink struct{ n *Node }

func (s sink) Changed() { s.n.needReload.Store(true); s.n.signal() }

func (s sink) Connected() {
	s.n.mu.Lock()
	s.n.connected = true
	s.n.mu.Unlock()
	s.n.needReload.Store(true)
	s.n.signal()
}

func (s sink) Disconnected() {
	n := s.n
	n.mu.Lock()
	if n.connected {
		n.connected, n.certain = false, false
		n.controlLostAt = n.now()
		clear(n.routes) // never serve a cached route we can no longer invalidate
	}
	n.mu.Unlock()
	n.cfg.Logger.Warn("cluster control channel lost; withholding redirects", "node", n.cfg.NodeID)
	n.signal()
}

// Sink is the node's control sink (tests drive MemControl.Disconnect with it).
func (n *Node) Sink() ControlSink { return sink{n} }

// ---- lifecycle ----

// Start subscribes to the control channel, seeds the shard maps if none is
// published, joins (member lease) and starts the ownership loop. It does
// not wait for ownership; Ready reports when routes and authority are usable.
func (n *Node) Start(ctx context.Context) error {
	n.mu.Lock()
	if n.started {
		n.mu.Unlock()
		return errors.New("cluster: node already started")
	}
	n.started = true
	n.mu.Unlock()
	if err := n.seedMaps(ctx); err != nil {
		return err
	}
	runCtx, cancel := context.WithCancel(context.Background())
	n.cancel = cancel
	n.unsubscribe = n.ctl.Subscribe(sink{n})
	n.needRenew.Store(true)
	go n.loop(runCtx)
	n.signal()
	return nil
}

func (n *Node) seedMaps(ctx context.Context) error {
	seeds := map[Ring]MapSpec{
		RoomRing:    {Version: 1, Default: n.cfg.RoomShards, Keyspaces: n.cfg.RoomKeyspaceShards, Vnodes: n.cfg.Vnodes},
		SessionRing: {Version: 1, Default: n.cfg.SessionShards, Vnodes: n.cfg.Vnodes},
	}
	for r, seed := range seeds {
		cur, err := n.ctl.LoadMap(ctx, r)
		if err != nil {
			return fmt.Errorf("cluster: load %s map: %w", r, err)
		}
		if cur.Version == 0 {
			if err := n.ctl.PublishMap(ctx, r, seed); err != nil && !errors.Is(err, ErrMapConflict) {
				return fmt.Errorf("cluster: seed %s map: %w", r, err)
			}
		}
	}
	return nil
}

// Stop leaves gracefully: hands off every held partition (release, so peers
// claim without waiting for expiry), releases the member lease and notifies.
func (n *Node) Stop(ctx context.Context) {
	n.halt()
	n.recMu.Lock()
	defer n.recMu.Unlock()
	n.mu.RLock()
	parts := keys(n.held)
	n.mu.RUnlock()
	for _, p := range parts {
		n.handoffOut(ctx, p)
	}
	_ = n.st.InTx(ctx, func(tx store.Tx) error { return tx.ReleasePartition(memberPartition(n.cfg.NodeID), n.owner) })
	n.mu.Lock()
	n.joined = false
	n.mu.Unlock()
	_ = n.ctl.Notify(ctx)
}

// Crash stops the node without releasing anything (tests: peer loss).
func (n *Node) Crash() {
	n.halt()
	n.mu.Lock()
	parts := keys(n.held)
	clear(n.held)
	n.joined = false
	n.mu.Unlock()
	if n.hooks.Release != nil && len(parts) > 0 {
		n.hooks.Release(parts...)
	}
}

func (n *Node) halt() {
	n.mu.Lock()
	if n.stopped || !n.started {
		n.stopped = true
		n.mu.Unlock()
		return
	}
	n.stopped = true
	if n.renewTimer != nil {
		n.renewTimer.Stop()
	}
	if n.blockTimer != nil {
		n.blockTimer.Stop()
	}
	n.mu.Unlock()
	if n.unsubscribe != nil {
		n.unsubscribe()
	}
	n.cancel()
	<-n.done
}

func (n *Node) loop(ctx context.Context) {
	defer close(n.done)
	for {
		select {
		case <-ctx.Done():
			return
		case <-n.kick:
		}
		reloaded := false
		if n.needReload.Swap(false) {
			if err := n.reload(ctx); err != nil {
				n.cfg.Logger.Warn("cluster map reload failed", "error", err)
				n.needReload.Store(true)
				n.armRenew() // retried on the liveness cadence
			} else {
				reloaded = true
			}
		}
		if n.needRenew.Swap(false) {
			n.renew(ctx)
			n.armRenew()
		} else if reloaded {
			n.renew(ctx) // membership may have changed with the notification
		}
		n.verifyHeld(ctx)
		n.reconcile(ctx)
	}
}

func (n *Node) armRenew() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	if n.renewTimer != nil {
		n.renewTimer.Stop()
	}
	n.renewTimer = n.cfg.Clock.AfterFunc(n.cfg.RenewInterval, func() { n.needRenew.Store(true); n.signal() })
}

// reload reads both map specs. A successful reload after (re)connection
// makes the node certain again.
func (n *Node) reload(ctx context.Context) error {
	room, err := n.ctl.LoadMap(ctx, RoomRing)
	if err != nil {
		return err
	}
	sess, err := n.ctl.LoadMap(ctx, SessionRing)
	if err != nil {
		return err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.roomSpec, n.sessSpec = room, sess
	n.rebuildLocked()
	clear(n.routes)
	if n.connected {
		n.certain = true
	}
	return nil
}

// ---- liveness ----

// renew is the liveness step: one transaction renews every lease this owner
// holds (room partitions and the member row), re-joins if needed, and reads
// the roster's member rows. It never claims or inspects work.
func (n *Node) renew(ctx context.Context) {
	start := n.now()
	now := millis(start)
	ttl := n.cfg.LeaseTTL.Milliseconds()
	n.mu.RLock()
	isolated := !n.connected && start.Sub(n.controlLostAt) >= n.cfg.ControlGrace
	n.mu.RUnlock()
	if isolated {
		// Without the control channel we cannot learn of moves: let every
		// lease lapse so peers take over, and stop claiming authority.
		n.demoteAll("control channel lost beyond grace")
		return
	}
	n.renewals.Add(1)
	var owned []string
	rows := map[string]*store.Owner{}
	self := memberPartition(n.cfg.NodeID)
	err := n.st.InTx(ctx, func(tx store.Tx) error {
		var err error
		if owned, err = tx.RenewPartitions(n.owner, now, ttl); err != nil {
			return err
		}
		if !slices.Contains(owned, self) {
			o, err := tx.ClaimPartition(self, n.owner, encodeMember(n.PeerAddr(), n.cfg.PublicAddr), now, ttl)
			if err != nil {
				return err
			}
			if o.Node == n.owner {
				owned = append(owned, self)
			}
		}
		for node := range n.cfg.Peers {
			o, err := tx.LookupPartition(memberPartition(node))
			if err != nil {
				return err
			}
			rows[node] = o
		}
		return nil
	})
	if err != nil {
		n.renewFailures.Add(1)
		n.mu.RLock()
		last := n.lastRenewOK
		n.mu.RUnlock()
		n.cfg.Logger.Warn("cluster lease renewal failed", "error", err)
		if start.Sub(last) >= n.cfg.LeaseTTL-n.cfg.RenewInterval {
			n.demoteAll("lease renewal failing")
		}
		return
	}
	live := map[string]member{}
	for node, o := range rows {
		if o == nil || o.ExpiresAt <= now || NodeOf(o.Node) != node {
			continue
		}
		_, public := decodeMember(o.Addr)
		if _, err := ValidatePublicAddr(public); err != nil {
			public = ""
		}
		live[node] = member{owner: o.Node, peer: n.cfg.Peers[node], public: public, expires: o.ExpiresAt}
	}
	joined := slices.Contains(owned, self)
	var lost []string
	n.mu.Lock()
	n.lastRenewOK = start
	n.joined = joined
	for p := range n.held {
		if !joined || !slices.Contains(owned, p) {
			lost = append(lost, p)
			delete(n.held, p)
		}
	}
	changed := !sameMembers(n.live, live)
	n.live = live
	if changed {
		n.rebuildLocked()
		clear(n.routes)
	}
	n.mu.Unlock()
	if len(lost) > 0 {
		n.lost.Add(uint64(len(lost)))
		n.cfg.Logger.Warn("cluster ownership lost at renewal", "node", n.cfg.NodeID, "partitions", len(lost))
		if n.hooks.Release != nil {
			n.hooks.Release(lost...)
		}
	}
	if n.hooks.Tick != nil {
		n.hooks.Tick(ctx, start)
	}
}

func sameMembers(a, b map[string]member) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		w, ok := b[k]
		if !ok || w.owner != v.owner || w.public != v.public {
			return false
		}
	}
	return true
}

// demoteAll drops every authority claim locally (the store fence rejects
// anything still in flight once the leases expire).
func (n *Node) demoteAll(reason string) {
	n.mu.Lock()
	parts := keys(n.held)
	clear(n.held)
	n.joined = false
	n.certain = false
	clear(n.routes)
	n.mu.Unlock()
	if len(parts) > 0 {
		n.lost.Add(uint64(len(parts)))
		n.cfg.Logger.Warn("cluster authority demoted", "node", n.cfg.NodeID, "reason", reason, "partitions", len(parts))
		if n.hooks.Release != nil {
			n.hooks.Release(parts...)
		}
	}
}

// ---- maps ----

type overrideAssignment struct {
	base  ring.Assignment
	pins  map[string]ring.NodeID
	nodes []ring.NodeID
}

func (a overrideAssignment) Nodes() []ring.NodeID { return a.nodes }
func (a overrideAssignment) Owner(ks ring.Keyspace, s ring.ShardID) ring.NodeID {
	if n, ok := a.pins[OverrideKey(int64(ks), int(s))]; ok {
		return n
	}
	return a.base.Owner(ks, s)
}

func buildMap(spec MapSpec, live map[string]member) *ring.ShardMap {
	if spec.Version == 0 {
		return nil
	}
	var nodes []ring.NodeID
	for node := range live {
		if !slices.Contains(spec.Drained, node) {
			nodes = append(nodes, ring.NodeID(node))
		}
	}
	if len(nodes) == 0 {
		return nil
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i] < nodes[j] })
	base, err := ring.NewRingAssignment(nodes, spec.Vnodes)
	if err != nil {
		return nil
	}
	pins := map[string]ring.NodeID{}
	for k, node := range spec.Overrides {
		if slices.Contains(nodes, ring.NodeID(node)) {
			pins[k] = ring.NodeID(node)
		}
	}
	counts, err := spec.Counts()
	if err != nil {
		return nil
	}
	return ring.NewShardMap(ring.Epoch(spec.Version), counts, overrideAssignment{base: base, pins: pins, nodes: nodes}, nil)
}

func (n *Node) rebuildLocked() {
	n.roomMap = buildMap(n.roomSpec, n.live)
	n.sessMap = buildMap(n.sessSpec, n.live)
}

// desired returns every room partition and its desired owner node, plus
// every extra partition, owned with the room shard its name hashes to.
func desired(m *ring.ShardMap, extra []string) map[string]string {
	out := map[string]string{}
	if m == nil {
		return out
	}
	for s := 0; s < m.Counts().ForKeyspace(0); s++ {
		out[RoomPartition(0, s)] = string(m.Assignment().Owner(0, ring.ShardID(s)))
	}
	for _, p := range extra {
		out[p] = string(m.Owner(0, []byte(p)))
	}
	return out
}

func (n *Node) desiredLocked() map[string]string { return desired(n.roomMap, n.extra) }

// ---- reconcile / handoff ----

func (n *Node) reconcile(ctx context.Context) {
	n.recMu.Lock()
	defer n.recMu.Unlock()
	n.reconciles.Add(1)
	n.mu.RLock()
	want := n.desiredLocked()
	var out, in []string
	for p := range n.held {
		if want[p] != n.cfg.NodeID {
			out = append(out, p)
		}
	}
	acquire := n.certain && n.joined && n.authorityLocked(n.now())
	if acquire {
		for p, node := range want {
			if _, ok := n.held[p]; !ok && node == n.cfg.NodeID {
				in = append(in, p)
			}
		}
	}
	n.mu.RUnlock()
	sort.Strings(out)
	sort.Strings(in)
	for _, p := range out {
		n.handoffOut(ctx, p)
	}
	if len(out) > 0 {
		_ = n.ctl.Notify(ctx) // the new owners claim now instead of at expiry
	}
	n.mu.Lock()
	for p := range n.acquireFailed {
		if want[p] != n.cfg.NodeID {
			delete(n.acquireFailed, p)
		}
	}
	for p := range n.blocked {
		if want[p] != n.cfg.NodeID {
			delete(n.blocked, p)
		}
	}
	n.mu.Unlock()
	for _, p := range in {
		n.acquireLocked(ctx, p)
	}
	n.armBlocked()
}

// handoffOut quiesces and revokes a held partition: no new local
// placements, workers released and drained (bounded), then the lease is
// released in the store (expires_at = 0, epoch kept), which fails any
// commit still carrying the old fence.
func (n *Node) handoffOut(ctx context.Context, p string) {
	n.mu.Lock()
	n.draining[p] = true
	n.mu.Unlock()
	if n.hooks.Release != nil {
		n.hooks.Release(p)
	}
	if n.hooks.Quiesce != nil {
		qctx, cancel := context.WithTimeout(ctx, n.cfg.QuiesceTimeout)
		n.hooks.Quiesce(qctx, p)
		cancel()
	}
	if err := n.st.InTx(ctx, func(tx store.Tx) error { return tx.ReleasePartition(p, n.owner) }); err != nil {
		n.cfg.Logger.Warn("cluster partition release failed; it expires by TTL", "partition", p, "error", err)
	}
	n.mu.Lock()
	delete(n.held, p)
	delete(n.draining, p)
	n.mu.Unlock()
	n.released.Add(1)
	n.cfg.Logger.Info("cluster partition released", "node", n.cfg.NodeID, "partition", p)
}

// acquireLocked claims p (recMu held). On success the routing cache for p is
// dropped and the workers recover it from durable state.
func (n *Node) acquireLocked(ctx context.Context, p string) bool {
	now := n.now()
	var o store.Owner
	err := n.st.InTx(ctx, func(tx store.Tx) error {
		var err error
		o, err = tx.ClaimPartition(p, n.owner, n.PeerAddr(), millis(now), n.cfg.LeaseTTL.Milliseconds())
		return err
	})
	n.mu.Lock()
	if err != nil {
		n.acquireFailed[p] = true
		n.mu.Unlock()
		n.cfg.Logger.Warn("cluster partition claim failed", "partition", p, "error", err)
		return false
	}
	delete(n.acquireFailed, p)
	if o.Node != n.owner {
		n.blocked[p] = o.ExpiresAt
		n.routes[p] = o
		n.mu.Unlock()
		return false
	}
	n.held[p] = o.Epoch
	delete(n.blocked, p)
	delete(n.routes, p)
	n.mu.Unlock()
	n.acquired.Add(1)
	n.cfg.Logger.Info("cluster partition acquired", "node", n.cfg.NodeID, "partition", p, "epoch", o.Epoch)
	if n.hooks.Assign != nil {
		n.hooks.Assign(p)
	}
	return true
}

// armBlocked arms one takeover timer at the earliest expiry of a lease that
// blocks a desired acquisition (a due time, not a poll).
func (n *Node) armBlocked() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	var first store.UnixMillis
	for _, at := range n.blocked {
		if first == 0 || at < first {
			first = at
		}
	}
	if first == 0 || (n.blockTimer != nil && n.blockTimerAt == first) {
		return
	}
	if n.blockTimer != nil {
		n.blockTimer.Stop()
	}
	n.blockTimerAt = first
	d := time.Duration(int64(first)-n.now().UnixMilli())*time.Millisecond + time.Millisecond
	n.blockTimer = n.cfg.Clock.AfterFunc(max(d, time.Millisecond), func() {
		n.mu.Lock()
		n.blockTimerAt = 0
		n.mu.Unlock()
		n.signal()
	})
}

// verifyHeld re-reads partitions whose commits were refused.
func (n *Node) verifyHeld(ctx context.Context) {
	n.mu.Lock()
	parts := keys(n.verify)
	clear(n.verify)
	n.mu.Unlock()
	for _, p := range parts {
		var o *store.Owner
		if err := n.st.View(ctx, func(tx store.ReadTx) error {
			var err error
			o, err = tx.LookupPartition(p)
			return err
		}); err != nil {
			continue
		}
		n.mu.Lock()
		e, ok := n.held[p]
		gone := ok && (o == nil || o.Node != n.owner || o.Epoch != e || o.ExpiresAt <= millis(n.now()))
		if gone {
			delete(n.held, p)
		}
		n.mu.Unlock()
		if gone {
			n.lost.Add(1)
			if n.hooks.Release != nil {
				n.hooks.Release(p)
			}
		}
	}
}

// ---- queries ----

// authorityLocked reports whether this node's leases are still valid by its
// own clock (renewed within LeaseTTL - RenewInterval).
func (n *Node) authorityLocked(now time.Time) bool {
	return n.joined && now.Sub(n.lastRenewOK) < n.cfg.LeaseTTL-n.cfg.RenewInterval
}

// Owns reports whether this node currently holds partition (and is not
// handing it off). The host drops wakes for partitions it does not own.
func (n *Node) Owns(partition string) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	_, ok := n.held[partition]
	return ok && !n.draining[partition] && n.authorityLocked(n.now())
}

// Held lists the held partitions.
func (n *Node) Held() []string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return keys(n.held)
}

// Live lists the live roster nodes.
func (n *Node) Live() []string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return keys(n.live)
}

// RoomMap returns the room ring's current spec.
func (n *Node) RoomMap() MapSpec {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.roomSpec.Clone()
}

// Ready reports why the node cannot serve yet (nil = ready): it needs a
// reloaded control view, a valid member lease and, for every partition the
// map gives it, either the fenced claim or a known owner it is taking over
// from (so every route is usable).
func (n *Node) Ready() error {
	n.mu.RLock()
	defer n.mu.RUnlock()
	switch {
	case !n.started || n.stopped:
		return errors.New("cluster node not running")
	case !n.certain:
		return errors.New("cluster control view not current")
	case !n.authorityLocked(n.now()):
		// Authority is judged by this host's clock against lease expiries
		// other hosts wrote: clocks must agree within the renew interval.
		return fmt.Errorf("cluster member lease not held (no renewal confirmed within lease TTL - renew interval; check database reachability and that host clocks agree within the renew interval %v)", n.cfg.ClockSkewBudget())
	case n.roomMap == nil || n.sessMap == nil:
		return errors.New("cluster shard maps not loaded")
	}
	for p, node := range n.desiredLocked() {
		if node != n.cfg.NodeID {
			continue
		}
		if _, ok := n.held[p]; ok {
			continue
		}
		if _, ok := n.blocked[p]; !ok || n.acquireFailed[p] {
			return fmt.Errorf("cluster partition %s not yet owned", p)
		}
	}
	return nil
}

// errUnavailable is returned while the route is uncertain.
var errUnavailable = status.Error(codes.Unavailable, "Room owner temporarily unavailable")

func keys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// RingTopology describes one ring for Cluster.GetTopology.
type RingTopology struct {
	Epoch     int64
	Default   int
	Keyspaces map[int64]int
	Nodes     []TopologyNode
}

// TopologyNode is a live ring member and its peer address.
type TopologyNode struct{ Node, Addr string }

// Topology is both rings.
type Topology struct{ Room, Session RingTopology }

// Topology returns the current rings over the live members.
func (n *Node) Topology() Topology {
	n.mu.RLock()
	defer n.mu.RUnlock()
	conv := func(spec MapSpec, m *ring.ShardMap) RingTopology {
		out := RingTopology{Epoch: spec.Version, Default: spec.Default, Keyspaces: spec.Keyspaces}
		if m != nil {
			for _, node := range m.Nodes() {
				out.Nodes = append(out.Nodes, TopologyNode{Node: string(node), Addr: n.cfg.Peers[string(node)]})
			}
		}
		return out
	}
	return Topology{Room: conv(n.roomSpec, n.roomMap), Session: conv(n.sessSpec, n.sessMap)}
}

// Settled reports whether this node holds exactly the partitions the
// current map gives it (tests and operational checks).
func (n *Node) Settled() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	want := 0
	for p, node := range n.desiredLocked() {
		if node != n.cfg.NodeID {
			if _, ok := n.held[p]; ok {
				return false
			}
			continue
		}
		want++
		if _, ok := n.held[p]; !ok {
			return false
		}
	}
	return n.certain && want == len(n.held)
}

// Control returns the node's control (map publishing for operators/tests).
func (n *Node) Control() Control { return n.ctl }
