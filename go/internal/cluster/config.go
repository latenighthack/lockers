// Package cluster runs one Lockers node as a member of a statically
// configured cluster that shares one PostgreSQL database.
//
// The moving parts (see docs/go/CLUSTER.md):
//
//   - Two independent rings (room, session) computed from versioned shard
//     map specs stored in the Control (PostgreSQL in production) over the
//     live subset of the static peer roster.
//   - Room authority partitions ("room/<keyspace>/<shard>") are owned through
//     store.ClaimPartition rows (partition_owners): a TTL lease with a
//     monotonic fencing epoch that the store checks inside every room commit.
//   - Handoff: quiesce, release workers, revoke (ReleasePartition), notify;
//     the new owner claims (epoch+1), drops cached routes and recovers the
//     partition's durable work through sched Assign.
//   - Liveness (lease renewal, member rows) is a fixed-cadence renewal that
//     never searches for work; work is found only through commit wakes,
//     NOTIFY hints and the recovery events of internal/sched.
package cluster

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/latenighthack/lockers/go/internal/ring"
	"github.com/latenighthack/lockers/go/internal/sched"
)

// Defaults. LeaseTTL is the failure-detection deadline; TakeoverDeadline is
// the bound within which a surviving node owns a dead peer's partitions.
const (
	DefaultLeaseTTL       = 10 * time.Second
	DefaultRenewInterval  = 3 * time.Second
	DefaultRoomShards     = 64
	DefaultSessionShards  = 64
	DefaultQuiesceTimeout = 5 * time.Second
)

// Config configures a Node.
type Config struct {
	// NodeID is this node's logical id; it must appear in Peers.
	NodeID string
	// Peers is the static roster: node id -> peer (privileged listener)
	// host:port. It includes this node.
	Peers map[string]string
	// PublicAddr is this node's public session endpoint (host:port or
	// http(s)://host[:port]). Session redirects hand out only these.
	PublicAddr string
	// PeerToken authenticates peer RPC (x-lockers-peer-token). Required.
	PeerToken string

	// RoomShards / RoomKeyspaceShards size the room ring (per-keyspace
	// counts). Room authority is taken whole under keyspace 0 (as Kotlin's
	// ClusterContext), so the keyspace-0 count is the number of room
	// partitions. SessionShards sizes the session ring. These seed the first
	// published map only; afterwards the stored map is the authority.
	RoomShards         int
	RoomKeyspaceShards map[int64]int
	SessionShards      int
	Vnodes             int

	// LeaseTTL is the ownership lease and the failure-detection deadline: a
	// peer that has not renewed for LeaseTTL is dead.
	LeaseTTL time.Duration
	// RenewInterval is the liveness cadence (lease renewal and member
	// reads). It must be below LeaseTTL/2.
	RenewInterval time.Duration
	// TakeoverDeadline bounds how long a dead peer's partitions stay
	// unowned. It must be at least LeaseTTL + RenewInterval (detection lag).
	// Default LeaseTTL + 2*RenewInterval.
	TakeoverDeadline time.Duration
	// ControlGrace is how long ownership survives a lost control channel
	// (no map/membership notifications). Default LeaseTTL - RenewInterval.
	ControlGrace time.Duration
	// DirectoryTTL is the session gateway claim expiry (default LeaseTTL).
	DirectoryTTL time.Duration
	// QuiesceTimeout bounds the wait for in-flight work during handoff.
	QuiesceTimeout time.Duration

	Clock  sched.Clock
	Logger *slog.Logger
}

func (c *Config) withDefaults() (Config, error) {
	out := *c
	if out.RoomShards <= 0 {
		out.RoomShards = DefaultRoomShards
	}
	if out.SessionShards <= 0 {
		out.SessionShards = DefaultSessionShards
	}
	if out.Vnodes <= 0 {
		out.Vnodes = ring.DefaultVnodes
	}
	if out.LeaseTTL <= 0 {
		out.LeaseTTL = DefaultLeaseTTL
	}
	if out.RenewInterval <= 0 {
		out.RenewInterval = min(DefaultRenewInterval, out.LeaseTTL/4)
	}
	if out.TakeoverDeadline <= 0 {
		out.TakeoverDeadline = out.LeaseTTL + 2*out.RenewInterval
	}
	if out.ControlGrace <= 0 {
		out.ControlGrace = out.LeaseTTL - out.RenewInterval
	}
	if out.DirectoryTTL <= 0 {
		out.DirectoryTTL = out.LeaseTTL
	}
	if out.QuiesceTimeout <= 0 {
		out.QuiesceTimeout = DefaultQuiesceTimeout
	}
	if out.Clock == nil {
		out.Clock = sched.SystemClock{}
	}
	if out.Logger == nil {
		out.Logger = slog.Default()
	}
	return out, out.validate()
}

func (c *Config) validate() error {
	var errs []error
	if strings.TrimSpace(c.NodeID) == "" || strings.ContainsAny(c.NodeID, "#/ ") {
		errs = append(errs, errors.New("cluster: node id is required and may not contain '#', '/' or spaces"))
	}
	if _, ok := c.Peers[c.NodeID]; !ok {
		errs = append(errs, fmt.Errorf("cluster: node %q is not in the peer roster", c.NodeID))
	}
	for id, addr := range c.Peers {
		if err := ValidatePeerAddr(addr); err != nil || id == "" || strings.ContainsAny(id, "#/ ") {
			errs = append(errs, fmt.Errorf("cluster: invalid peer %q=%q", id, addr))
		}
	}
	if c.PeerToken == "" {
		errs = append(errs, errors.New("cluster: a peer token is required"))
	}
	if _, err := ValidatePublicAddr(c.PublicAddr); err != nil {
		errs = append(errs, fmt.Errorf("cluster: public address: %w", err))
	}
	if c.RenewInterval*2 >= c.LeaseTTL {
		errs = append(errs, fmt.Errorf("cluster: renew interval %v must be below half the lease TTL %v", c.RenewInterval, c.LeaseTTL))
	}
	if c.TakeoverDeadline < c.LeaseTTL+c.RenewInterval {
		errs = append(errs, fmt.Errorf("cluster: takeover deadline %v must be at least lease TTL + renew interval (%v)", c.TakeoverDeadline, c.LeaseTTL+c.RenewInterval))
	}
	if c.ControlGrace+c.RenewInterval > c.LeaseTTL {
		errs = append(errs, errors.New("cluster: control grace + renew interval must not exceed the lease TTL"))
	}
	if c.DirectoryTTL <= 2*c.RenewInterval {
		errs = append(errs, errors.New("cluster: directory TTL must exceed two renew intervals"))
	}
	for ks, n := range c.RoomKeyspaceShards {
		if n <= 0 {
			errs = append(errs, fmt.Errorf("cluster: keyspace %d shard count must be positive", ks))
		}
	}
	return errors.Join(errs...)
}

// ClockSkewBudget is how far host clocks may disagree. Lease expiries are
// written with the renewing host's clock and judged by every other host's
// clock: a node stops using its authority LeaseTTL - RenewInterval after
// its last successful renewal began, while peers take over once their own
// clock passes that renewal + LeaseTTL. The margin between the two is one
// RenewInterval, and it must also absorb the renewal transaction's latency.
func (c Config) ClockSkewBudget() time.Duration { return c.RenewInterval }

// Warnings lists configuration that validates but is fragile. Boot logs
// them. (RenewInterval*2 >= LeaseTTL is rejected outright by validation.)
func (c Config) Warnings() []string {
	var out []string
	if c.RenewInterval*2 >= c.LeaseTTL {
		out = append(out, fmt.Sprintf("renew interval %v x 2 >= lease TTL %v: a single slow renewal loses ownership", c.RenewInterval, c.LeaseTTL))
	}
	if b := c.ClockSkewBudget(); b < time.Second {
		out = append(out, fmt.Sprintf("host clocks must agree within the renew interval (%v); keep NTP skew well below it", b))
	}
	return out
}

// ParsePeers parses "--peers": a comma-separated list of node=host:port (or
// bare host:port, whose host is the node id), as Kotlin LOCKERS_PEERS.
func ParsePeers(spec, self, advertise string) (map[string]string, error) {
	t, err := ring.ParseClusterTopology(spec, self, advertise)
	if err != nil {
		return nil, err
	}
	if t == nil {
		return nil, errors.New("cluster: --peers is empty")
	}
	out := map[string]string{}
	for _, n := range t.Nodes() {
		a, _ := t.AddressOf(n)
		out[string(n)] = a.HostPort()
	}
	return out, nil
}
