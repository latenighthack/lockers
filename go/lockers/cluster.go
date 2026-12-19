package lockers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	clusterv1 "github.com/latenighthack/lockers/go/gen/cluster/v1"
	"github.com/latenighthack/lockers/go/internal/cluster"
	"github.com/latenighthack/lockers/go/internal/gateway"
	"github.com/latenighthack/lockers/go/internal/push"
	"github.com/latenighthack/lockers/go/internal/room"
	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/session"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/sqlstore"
)

// ClusterConfig runs the host as one node of a cluster sharing one
// PostgreSQL database (Storage must be postgres). See docs/go/CLUSTER.md.
type ClusterConfig struct {
	// NodeID is this node's id (--node-id); it must appear in Peers.
	NodeID string
	// Peers is the static roster (--peers): node=host:port,... where
	// host:port is each node's privileged (peer) listener.
	Peers string
	// PublicAddr is this node's public session endpoint (--public-addr),
	// the only address handed to clients in session redirects.
	PublicAddr string

	// LeaseTTL is the failure-detection deadline (default 10s).
	LeaseTTL time.Duration
	// RenewInterval is the liveness cadence (default min(3s, LeaseTTL/4)).
	RenewInterval time.Duration
	// TakeoverDeadline bounds a dead peer's unowned window (default
	// LeaseTTL + 2*RenewInterval).
	TakeoverDeadline time.Duration
	// DirectoryTTL is the session gateway claim expiry (default LeaseTTL).
	DirectoryTTL time.Duration
	// WorkLease is the delivery work lease (default and maximum 30s). A new
	// owner voids a prior owner's leases when it takes the partition (new
	// fence epoch), so after a crash delivery resumes at takeover; the lease
	// still bounds a claim that no takeover voids. Peer calls are bounded by
	// WorkLease/3.
	WorkLease time.Duration
	// AgentWorkLease is the agent journal work lease (default 30s, within
	// [300ms, 30s]). Running agent executions renew it every lease/3, and a
	// takeover voids it like WorkLease.
	AgentWorkLease time.Duration

	// RoomShards / SessionShards seed the first published shard maps
	// (defaults 64 / 64).
	RoomShards    int
	SessionShards int

	// Redis enables the optional Redis/Valkey session directory cache
	// (redis:// URL). Empty (default) = PostgreSQL only.
	Redis string
	// RedisMaxStaleness caps cache entry lifetime (default 5s, at most
	// DirectoryTTL): the bound on how long a cached route can outlive its
	// last confirmation (--redis-max-staleness).
	RedisMaxStaleness time.Duration
}

// clusterLayer holds the cluster runtime; the services see it through lazy
// delegates because it exists only once storage is open.
type clusterLayer struct {
	cfg        cluster.Config
	redis      cluster.RedisConfig
	workLease  time.Duration
	agentLease time.Duration

	node  atomic.Pointer[cluster.Node]
	reg   atomic.Pointer[cluster.Registry]
	pool  atomic.Pointer[cluster.PeerPool]
	ctl   *cluster.PGControl
	cache *cluster.CachedDirectory

	// crashed (tests) makes stop release nothing, as a killed process.
	crashed atomic.Bool
	// remoteGate (tests) runs before every outbound gateway connection of
	// delivery: a test stalls a node mid-delivery with it.
	remoteGate atomic.Pointer[func(context.Context) error]
}

func newClusterLayer(cfg Config) (*clusterLayer, error) {
	c := cfg.Cluster
	if cfg.Storage != StoragePostgres {
		return nil, errors.New("lockers: cluster mode requires postgres storage")
	}
	peers, err := cluster.ParsePeers(c.Peers, c.NodeID, "")
	if err != nil {
		return nil, fmt.Errorf("lockers: %w", err)
	}
	l := &clusterLayer{cfg: cluster.Config{NodeID: c.NodeID, Peers: peers, PublicAddr: c.PublicAddr, PeerToken: cfg.PeerToken,
		RoomShards: c.RoomShards, SessionShards: c.SessionShards, LeaseTTL: c.LeaseTTL, RenewInterval: c.RenewInterval,
		TakeoverDeadline: c.TakeoverDeadline, DirectoryTTL: c.DirectoryTTL, Clock: schedClock{cfg.Clock}}}
	switch {
	case c.WorkLease == 0:
		l.workLease = 30 * time.Second
	case c.WorkLease < 300*time.Millisecond || c.WorkLease > 30*time.Second:
		return nil, errors.New("lockers: cluster work lease must be within [300ms, 30s]")
	default:
		l.workLease = c.WorkLease
	}
	switch {
	case c.AgentWorkLease == 0:
		l.agentLease = 30 * time.Second
	case c.AgentWorkLease < 300*time.Millisecond || c.AgentWorkLease > 30*time.Second:
		return nil, errors.New("lockers: cluster agent work lease must be within [300ms, 30s]")
	default:
		l.agentLease = c.AgentWorkLease
	}
	// Validate now (boot-fail on a bad roster, token or deadlines).
	n, err := cluster.New(l.cfg, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("lockers: %w", err)
	}
	eff := n.Config()
	if c.RedisMaxStaleness < 0 || c.RedisMaxStaleness > eff.DirectoryTTL {
		return nil, fmt.Errorf("lockers: redis max staleness %v must be within (0, directory TTL %v]", c.RedisMaxStaleness, eff.DirectoryTTL)
	}
	if c.Redis != "" {
		staleness := c.RedisMaxStaleness
		if staleness == 0 {
			staleness = min(5*time.Second, eff.DirectoryTTL)
		}
		l.redis = cluster.RedisConfig{URL: c.Redis, MaxTTL: staleness}
	}
	for _, w := range eff.Warnings() {
		slog.Default().Warn("cluster configuration", "warning", w)
	}
	return l, nil
}

// open builds the node, directory and peer pool over the opened store.
func (l *clusterLayer) open(ctx context.Context, st *sqlstore.Store, dsn string) error {
	ctl, err := cluster.OpenPGControl(ctx, st, dsn)
	if err != nil {
		return err
	}
	l.ctl = ctl
	node, err := cluster.New(l.cfg, st, ctl)
	if err != nil {
		return err
	}
	var dir cluster.Directory = cluster.StoreDirectory{Store: st}
	if l.redis.URL != "" {
		cache, err := cluster.NewCachedDirectory(dir, l.redis)
		if err != nil {
			return err
		}
		l.cache, dir = cache, cache
	}
	l.node.Store(node)
	l.reg.Store(node.NewRegistry(dir))
	l.pool.Store(node.NewPeerPool())
	return nil
}

// start registers the owned non-room partitions, installs the worker hooks
// and joins.
func (l *clusterLayer) start(ctx context.Context, h *Host) error {
	node := l.node.Load()
	reg := l.reg.Load()
	// One owner each, cluster-wide: push shards, retention expiry and the
	// extension (HostDeps.Owned) shards.
	if h.pushSvc != nil {
		node.AddPartitions(h.pushSvc.Partitions()...)
	}
	node.AddPartitions(sched.ExpiryPartition)
	node.AddPartitions(extPartitions()...)
	node.SetHooks(cluster.Hooks{
		Assign:  func(ps ...string) { l.route(h, ps, true) },
		Release: func(ps ...string) { l.route(h, ps, false) },
		Quiesce: func(ctx context.Context, p string) {
			// Event-driven: each wait is a channel closed when the last
			// in-flight drain, lane or send of p returns, bounded by ctx.
			switch {
			case push.IsPartition(p):
				if h.pushSvc != nil {
					_ = h.pushSvc.Quiesce(ctx, p)
				}
			case p == sched.ExpiryPartition:
				if h.expiry != nil {
					_ = h.expiry.w.Quiesce(ctx, p)
				}
			case isExtPartition(p):
				if h.owned != nil {
					h.owned.quiesce(ctx, p)
				}
			default:
				if w := h.session.worker; w != nil {
					_ = w.Quiesce(ctx, p)
				}
				h.room.QuiesceAgentPartition(ctx, p)
			}
		},
		Tick: func(ctx context.Context, _ time.Time) {
			if err := reg.Renew(ctx); err != nil {
				slog.Default().Warn("session directory renewal failed", "error", err)
			}
		},
	})
	return node.Start(ctx)
}

// route hands acquired (assign) or lost partitions to the worker that runs
// them: room authority partitions to delivery and agents, push shards to the
// push worker, the expiry partition to the expiry runner, ext shards to the
// owned extension scheduler.
func (l *clusterLayer) route(h *Host, ps []string, assign bool) {
	var rooms, pushes, exts []string
	expiry := false
	for _, p := range ps {
		switch {
		case push.IsPartition(p):
			pushes = append(pushes, p)
		case p == sched.ExpiryPartition:
			expiry = true
		case isExtPartition(p):
			exts = append(exts, p)
		default:
			rooms = append(rooms, p)
		}
	}
	if len(rooms) > 0 {
		if w := h.session.worker; w != nil {
			if assign {
				w.Sched().Assign(rooms...)
			} else {
				w.Sched().Release(rooms...)
			}
		}
		if assign {
			h.room.AssignAgentPartitions(rooms...)
		} else {
			h.room.ReleaseAgentPartitions(rooms...)
		}
	}
	if len(pushes) > 0 && h.pushSvc != nil {
		if assign {
			h.pushSvc.Assign(pushes...)
		} else {
			h.pushSvc.Release(pushes...)
		}
	}
	if expiry && h.expiry != nil {
		if assign {
			h.expiry.assign()
		} else {
			h.expiry.release()
		}
	}
	if len(exts) > 0 && h.owned != nil {
		if assign {
			h.owned.assign(exts...)
		} else {
			h.owned.release(exts...)
		}
	}
}

// fence is the ownership fence of a partition this node holds (work claims
// carry it); ok=false when it does not hold it.
func (l *clusterLayer) fence(p string) (store.Fence, bool) {
	n := l.node.Load()
	if n == nil {
		return store.Fence{}, false
	}
	return n.Fence(p)
}

// verify re-checks a partition whose fenced claim the store refused.
func (l *clusterLayer) verify(p string) {
	if n := l.node.Load(); n != nil {
		n.Verify(p)
	}
}

func (l *clusterLayer) stop(ctx context.Context) {
	if l.crashed.Load() {
		if n := l.node.Load(); n != nil {
			n.Crash()
		}
	} else {
		if n := l.node.Load(); n != nil {
			n.Stop(ctx)
		}
		if r := l.reg.Load(); r != nil {
			r.ReleaseAll(ctx)
		}
	}
	if l.ctl != nil {
		l.ctl.Close()
	}
	if p := l.pool.Load(); p != nil {
		p.Close()
	}
	if l.cache != nil {
		_ = l.cache.Close()
	}
}

// owns filters in-process wakes: only partitions this node owns run here.
func (l *clusterLayer) owns(p string) bool {
	n := l.node.Load()
	return n != nil && n.Owns(p)
}

func (l *clusterLayer) ready() error {
	n := l.node.Load()
	if n == nil {
		return errors.New("cluster not started")
	}
	return n.Ready()
}

var errClusterNotOpen = status.Error(codes.Unavailable, "cluster node is not open")

// ---- lazy delegates ----

type lazyRoomOwnership struct{ l *clusterLayer }

func (o lazyRoomOwnership) Resolve(ctx context.Context, ks int64, r []byte) (room.Placement, error) {
	n := o.l.node.Load()
	if n == nil {
		return room.Placement{}, errClusterNotOpen
	}
	return n.RoomOwnership().Resolve(ctx, ks, r)
}

func (o lazyRoomOwnership) Invalidate(r []byte) {
	if n := o.l.node.Load(); n != nil {
		n.RoomOwnership().Invalidate(r)
	}
}

type lazyForwarder struct{ l *clusterLayer }

func (f lazyForwarder) Forward(ctx context.Context, addr, method string, req, resp proto.Message) error {
	p := f.l.pool.Load()
	if p == nil {
		return errClusterNotOpen
	}
	return p.Forwarder().Forward(ctx, addr, method, req, resp)
}

type lazySessionOwnership struct{ l *clusterLayer }

func (o lazySessionOwnership) Resolve(ctx context.Context, sid store.SessionID) (session.Owner, error) {
	n := o.l.node.Load()
	if n == nil {
		return session.Owner{}, errClusterNotOpen
	}
	return n.SessionOwnership().Resolve(ctx, sid)
}

type lazyRegistry struct{ l *clusterLayer }

func (r lazyRegistry) AttachBeforeSnapshot(ctx context.Context, sid store.SessionID) error {
	reg := r.l.reg.Load()
	if reg == nil {
		return errClusterNotOpen
	}
	return reg.AttachBeforeSnapshot(ctx, sid)
}

func (r lazyRegistry) Detach(sid store.SessionID) {
	if reg := r.l.reg.Load(); reg != nil {
		reg.Detach(sid)
	}
}

func (r lazyRegistry) RemoteSessions(ctx context.Context, ids []store.SessionID) ([]store.SessionID, error) {
	reg := r.l.reg.Load()
	if reg == nil {
		return nil, errClusterNotOpen
	}
	return reg.RemoteSessions(ctx, ids)
}

type lazyRemote struct{ l *clusterLayer }

func (r lazyRemote) Connect(ctx context.Context, node, addr string) (gateway.Client, error) {
	if g := r.l.remoteGate.Load(); g != nil {
		if err := (*g)(ctx); err != nil {
			return nil, err
		}
	}
	p := r.l.pool.Load()
	if p == nil {
		return nil, errClusterNotOpen
	}
	return p.Connect(ctx, node, addr)
}

// ---- Cluster.GetTopology ----

func (s clusterService) GetTopology(context.Context, *clusterv1.GetTopologyRequest) (*clusterv1.GetTopologyResponse, error) {
	if s.l == nil {
		return nil, status.Error(codes.FailedPrecondition, "Not a clustered host")
	}
	n := s.l.node.Load()
	if n == nil {
		return nil, errClusterNotOpen
	}
	t := n.Topology()
	conv := func(r cluster.RingTopology) *clusterv1.GetTopologyResponse_Ring {
		out := &clusterv1.GetTopologyResponse_Ring{Epoch: r.Epoch, DefaultShardCount: int32(r.Default)}
		for ks, c := range r.Keyspaces {
			out.KeyspaceShardCounts = append(out.KeyspaceShardCounts, &clusterv1.GetTopologyResponse_KeyspaceShardCount{Keyspace: ks, ShardCount: int32(c)})
		}
		for _, m := range r.Nodes {
			out.Nodes = append(out.Nodes, &clusterv1.GetTopologyResponse_Node{NodeId: m.Node, Address: m.Addr})
		}
		return out
	}
	return &clusterv1.GetTopologyResponse{Room: conv(t.Room), Session: conv(t.Session)}, nil
}
