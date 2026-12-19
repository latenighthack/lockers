package lockers

import (
	"context"
	"hash/fnv"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/store/sqlstore"
)

// extShards is the number of ownership partitions ("ext/<k>") that extension
// partition names hash onto. Each is an owned cluster partition with its own
// fence, so ownership rows stay bounded however many names extensions use.
const extShards = 16

const extPrefix = "ext/"

// extPartitions lists the extension ownership partitions.
func extPartitions() []string {
	out := make([]string, extShards)
	for i := range out {
		out[i] = extPrefix + strconv.Itoa(i)
	}
	return out
}

// extShardOf is the ownership partition of an extension partition name.
func extShardOf(name string) string {
	h := fnv.New32a()
	_, _ = h.Write([]byte(name))
	return extPrefix + strconv.Itoa(int(h.Sum32()%extShards))
}

func isExtPartition(p string) bool { return strings.HasPrefix(p, extPrefix) }

// ownedScheduler is HostDeps.Owned on a clustered host: a WorkScheduler whose
// partitions run only on the node holding their ownership partition.
//
// Locally it is a scheduler without auto-assign: a name runs only once it is
// assigned, which happens when its ext shard is acquired (or when it is
// subscribed while the shard is held). Assignment drains the name once:
// that is the recovery run. Releasing the shard releases its names, which
// disarms their timers. Calls on a non-owner become NOTIFY hints
// (sched.Hint(name)) through the domain store, so they are transactional on
// PostgreSQL and reach the owner through its listener; the owner's worker
// wakes the name from the hint (WakeHint), and drops hints of names it does
// not run.
type ownedScheduler struct {
	s   *scheduler
	st  *sqlstore.Store
	log *slog.Logger

	mu    sync.Mutex
	held  map[string]bool            // ext shards held
	names map[string]map[string]bool // ext shard → subscribed names
}

var _ WorkScheduler = (*ownedScheduler)(nil)
var _ sched.WakeSink = (*ownedScheduler)(nil)

func newOwnedScheduler(ctx context.Context, clock Clock, m Metrics, st *sqlstore.Store) *ownedScheduler {
	return &ownedScheduler{s: newSchedulerWith(ctx, clock, m, false, "owned"), st: st, log: slog.Default(),
		held: map[string]bool{}, names: map[string]map[string]bool{}}
}

func (o *ownedScheduler) owns(name string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.held[extShardOf(name)]
}

// notify wakes name's owner, wherever it runs (also this node's own worker
// through the after-commit hook, which drops it unless the name runs here).
func (o *ownedScheduler) notify(name string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := o.st.Notify(ctx, name); err != nil {
		o.log.Warn("owned partition wake hint failed", "error", err)
	}
}

func (o *ownedScheduler) Schedule(name string, due time.Time) {
	if o.owns(name) {
		o.s.Schedule(name, due)
		return
	}
	// The owner's fn re-reads durable state (where this deadline lives) and
	// re-arms its own timer.
	o.notify(name)
}

func (o *ownedScheduler) Wake(name string) {
	if o.owns(name) {
		o.s.Wake(name)
		return
	}
	o.notify(name)
}

type partitionWaker interface{ WakePartition(string) }

func (o *ownedScheduler) WakeAfterCommit(tx Tx, name string) {
	if h, ok := tx.(*hostTx); ok {
		if w, ok := h.st.(partitionWaker); ok {
			// In-transaction NOTIFY (PostgreSQL) plus the after-commit hint
			// to this node's own workers: owner or not, the hint wakes it.
			w.WakePartition(name)
			return
		}
	}
	o.Wake(name)
}

func (o *ownedScheduler) Subscribe(name string, fn func(context.Context)) func() {
	cancel := o.s.Subscribe(name, fn)
	shard := extShardOf(name)
	o.mu.Lock()
	m := o.names[shard]
	if m == nil {
		m = map[string]bool{}
		o.names[shard] = m
	}
	m[name] = true
	held := o.held[shard]
	o.mu.Unlock()
	if held {
		o.s.w.Assign(name) // recovery run on the current owner
	}
	return cancel
}

// assign is the ownership hook for acquired ext shards.
func (o *ownedScheduler) assign(shards ...string) {
	var names []string
	o.mu.Lock()
	for _, sh := range shards {
		o.held[sh] = true
		for n := range o.names[sh] {
			names = append(names, n)
		}
	}
	o.mu.Unlock()
	if len(names) > 0 {
		o.s.w.Assign(names...)
	}
}

// release is the ownership hook for lost or handed-off ext shards: timers of
// their names are cancelled here; the next owner recovers from durable state.
func (o *ownedScheduler) release(shards ...string) {
	var names []string
	o.mu.Lock()
	for _, sh := range shards {
		delete(o.held, sh)
		for n := range o.names[sh] {
			names = append(names, n)
		}
	}
	o.mu.Unlock()
	if len(names) == 0 {
		return
	}
	o.s.w.Release(names...)
	o.s.mu.Lock()
	for _, n := range names {
		delete(o.s.due, n)
	}
	o.s.mu.Unlock()
}

// quiesce waits (bounded by ctx) for the shard's running fns.
func (o *ownedScheduler) quiesce(ctx context.Context, shard string) {
	o.mu.Lock()
	var names []string
	for n := range o.names[shard] {
		names = append(names, n)
	}
	o.mu.Unlock()
	for _, n := range names {
		_ = o.s.w.Quiesce(ctx, n)
	}
}

// Running reports the names this node currently runs (tests).
func (o *ownedScheduler) running() []string { return o.s.w.Assigned() }

func (o *ownedScheduler) WakeHint(hint string) { o.s.w.WakeHint(hint) }
func (o *ownedScheduler) RecoverAll()          { o.s.w.RecoverAll() }

func (o *ownedScheduler) close() { o.s.close() }
