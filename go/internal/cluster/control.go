package cluster

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/latenighthack/lockers/go/internal/ring"
)

// Ring names one of the two independent rings.
type Ring string

const (
	RoomRing    Ring = "room"
	SessionRing Ring = "session"
)

// MapSpec is one version of a ring's shard map. The node set is not stored:
// it is the live subset of the static roster minus Drained, so a dead peer's
// shards move without a control plane. Overrides pin a shard to a node
// (used for planned moves); an override to a node that is not live is
// ignored.
type MapSpec struct {
	Version   int64             `json:"version"`
	Default   int               `json:"default"`
	Keyspaces map[int64]int     `json:"keyspaces,omitempty"`
	Vnodes    int               `json:"vnodes"`
	Drained   []string          `json:"drained,omitempty"`
	Overrides map[string]string `json:"overrides,omitempty"` // "<ks>/<shard>" -> node
}

// Clone returns a deep copy.
func (m MapSpec) Clone() MapSpec {
	m.Keyspaces = maps.Clone(m.Keyspaces)
	m.Drained = slices.Clone(m.Drained)
	m.Overrides = maps.Clone(m.Overrides)
	return m
}

// OverrideKey names a shard in MapSpec.Overrides.
func OverrideKey(ks int64, shard int) string {
	return strconv.FormatInt(ks, 10) + "/" + strconv.Itoa(shard)
}

// Counts returns the ring.ShardCounts of the spec.
func (m MapSpec) Counts() (ring.ShardCounts, error) {
	per := map[ring.Keyspace]int{}
	for k, v := range m.Keyspaces {
		per[ring.Keyspace(k)] = v
	}
	return ring.NewShardCounts(m.Default, per)
}

func (m MapSpec) validate(r Ring, prev MapSpec) error {
	if _, err := m.Counts(); err != nil {
		return err
	}
	if m.Vnodes <= 0 {
		return errors.New("cluster: vnodes must be positive")
	}
	for k, node := range m.Overrides {
		ks, shard, ok := strings.Cut(k, "/")
		if _, err := strconv.ParseInt(ks, 10, 64); err != nil || !ok || node == "" {
			return fmt.Errorf("cluster: invalid override %q", k)
		}
		if _, err := strconv.Atoi(shard); err != nil {
			return fmt.Errorf("cluster: invalid override %q", k)
		}
	}
	// Room partitions name durable work (delivery and agent lanes). Changing
	// a room shard count would split a room's lane across partitions, so
	// counts are fixed once published; reshard by moving shards.
	if r == RoomRing && prev.Version > 0 {
		pc, _ := prev.Counts()
		nc, _ := m.Counts()
		if pc.ForKeyspace(0) != nc.ForKeyspace(0) || !pc.Equal(nc) {
			return errors.New("cluster: room shard counts are fixed; move shards with overrides or drains")
		}
	}
	return nil
}

// ErrMapConflict is returned by PublishMap when the expected version is not
// current.
var ErrMapConflict = errors.New("cluster: shard map version conflict")

// ControlSink receives control-channel events. Changed: a map was published
// or a member joined, left or released partitions. Connected: the channel is
// (re)subscribed; state must be reloaded because notifications may have been
// missed. Disconnected: notifications may be missed from now on.
type ControlSink interface {
	Changed()
	Connected()
	Disconnected()
}

// Control stores versioned shard maps and carries cluster change
// notifications. PostgreSQL implements it with a table and LISTEN/NOTIFY.
type Control interface {
	// LoadMap returns the latest spec of r (Version 0: none published).
	LoadMap(ctx context.Context, r Ring) (MapSpec, error)
	// PublishMap stores spec as version spec.Version, which must be the
	// current version + 1, and notifies every node in the same transaction.
	PublishMap(ctx context.Context, r Ring, spec MapSpec) error
	// Notify broadcasts Changed to every subscribed node.
	Notify(ctx context.Context) error
	// Subscribe delivers events to sink until the returned stop is called.
	// Connected is delivered once the subscription is in effect.
	Subscribe(sink ControlSink) (stop func())
}

// MemControl is an in-process Control shared by the nodes of a test cluster.
// Disconnect/Reconnect simulate a lost listener connection per node.
type MemControl struct {
	mu   sync.Mutex
	maps map[Ring][]MapSpec
	subs map[*memSub]struct{}
}

type memSub struct {
	sink      ControlSink
	connected bool
}

// NewMemControl returns an empty control.
func NewMemControl() *MemControl {
	return &MemControl{maps: map[Ring][]MapSpec{}, subs: map[*memSub]struct{}{}}
}

func (c *MemControl) LoadMap(_ context.Context, r Ring) (MapSpec, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	h := c.maps[r]
	if len(h) == 0 {
		return MapSpec{}, nil
	}
	return h[len(h)-1].Clone(), nil
}

func (c *MemControl) PublishMap(_ context.Context, r Ring, spec MapSpec) error {
	c.mu.Lock()
	h := c.maps[r]
	var prev MapSpec
	if len(h) > 0 {
		prev = h[len(h)-1]
	}
	if spec.Version != prev.Version+1 {
		c.mu.Unlock()
		return ErrMapConflict
	}
	if err := spec.validate(r, prev); err != nil {
		c.mu.Unlock()
		return err
	}
	c.maps[r] = append(h, spec.Clone())
	sinks := c.connectedLocked()
	c.mu.Unlock()
	for _, s := range sinks {
		s.Changed()
	}
	return nil
}

func (c *MemControl) Notify(context.Context) error {
	c.mu.Lock()
	sinks := c.connectedLocked()
	c.mu.Unlock()
	for _, s := range sinks {
		s.Changed()
	}
	return nil
}

func (c *MemControl) connectedLocked() []ControlSink {
	var out []ControlSink
	for s := range c.subs {
		if s.connected {
			out = append(out, s.sink)
		}
	}
	return out
}

func (c *MemControl) Subscribe(sink ControlSink) func() {
	s := &memSub{sink: sink, connected: true}
	c.mu.Lock()
	c.subs[s] = struct{}{}
	c.mu.Unlock()
	sink.Connected()
	return func() {
		c.mu.Lock()
		delete(c.subs, s)
		c.mu.Unlock()
	}
}

// Disconnect drops sink's subscription connection (notifications are lost).
func (c *MemControl) Disconnect(sink ControlSink) { c.setConnected(sink, false) }

// Reconnect restores it.
func (c *MemControl) Reconnect(sink ControlSink) { c.setConnected(sink, true) }

func (c *MemControl) setConnected(sink ControlSink, on bool) {
	c.mu.Lock()
	var hit *memSub
	for s := range c.subs {
		if s.sink == sink && s.connected != on {
			s.connected, hit = on, s
		}
	}
	c.mu.Unlock()
	if hit == nil {
		return
	}
	if on {
		sink.Connected()
	} else {
		sink.Disconnected()
	}
}
