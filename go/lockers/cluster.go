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
	"github.com/latenighthack/lockers/go/internal/room"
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
	// WorkLease is the delivery work lease (default and maximum 30s): an
	// event claimed by a node that dies is redelivered by the partition's
	// next owner once its lease expires, so a crash delays the rooms that
	// were mid-delivery by up to WorkLease after takeover. Peer calls are
	// bounded by WorkLease/3.
	WorkLease time.Duration

	// RoomShards / SessionShards seed the first published shard maps
	// (defaults 64 / 64).
	RoomShards    int
	SessionShards int

	// Redis enables the optional Redis/Valkey session directory cache
	// (redis:// URL). Empty (default) = PostgreSQL only.
	Redis string
	// RedisMaxStaleness caps cache entry lifetime (default 5s).
	RedisMaxStaleness time.Duration
}

// clusterLayer holds the cluster runtime; the services see it through lazy
// delegates because it exists only once storage is open.
type clusterLayer struct {
	cfg       cluster.Config
	redis     cluster.RedisConfig
	workLease time.Duration

	node  atomic.Pointer[cluster.Node]
	reg   atomic.Pointer[cluster.Registry]
	pool  atomic.Pointer[cluster.PeerPool]
	ctl   *cluster.PGControl
	cache *cluster.CachedDirectory

	// crashed (tests) makes stop release nothing, as a killed process.
	crashed atomic.Bool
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
	if c.Redis != "" {
		l.redis = cluster.RedisConfig{URL: c.Redis, MaxTTL: c.RedisMaxStaleness}
	}
	// Validate now (boot-fail on a bad roster, token or deadlines).
	if _, err := cluster.New(l.cfg, nil, nil); err != nil {
		return nil, fmt.Errorf("lockers: %w", err)
	}
	return l, nil
}

// open builds the node, directory and peer pool over the opened store.
func (l *clusterLayer) open(ctx context.Context, st *sqlstore.Store, dsn string) error {
	ctl, err := cluster.OpenPGControl(ctx, st.Writer(), dsn)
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

// start installs the worker hooks and joins.
func (l *clusterLayer) start(ctx context.Context, h *Host) error {
	node := l.node.Load()
	reg := l.reg.Load()
	node.SetHooks(cluster.Hooks{
		Assign: func(ps ...string) {
			if w := h.session.worker; w != nil {
				w.Sched().Assign(ps...)
			}
			h.room.AssignAgentPartitions(ps...)
		},
		Release: func(ps ...string) {
			if w := h.session.worker; w != nil {
				w.Sched().Release(ps...)
			}
			h.room.ReleaseAgentPartitions(ps...)
		},
		Quiesce: func(ctx context.Context, p string) {
			w := h.session.worker
			for w != nil && w.InFlight(p) > 0 && ctx.Err() == nil {
				select { // bounded handoff wait, not discovery
				case <-ctx.Done():
				case <-time.After(5 * time.Millisecond):
				}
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
