package sched

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/memstore"
)

// countingStore counts every transaction (each is at least one query).
type countingStore struct {
	store.Store
	tx, view atomic.Int64
}

func (s *countingStore) InTx(ctx context.Context, fn func(store.Tx) error) error {
	s.tx.Add(1)
	return s.Store.InTx(ctx, fn)
}

func (s *countingStore) View(ctx context.Context, fn func(store.ReadTx) error) error {
	s.view.Add(1)
	return s.Store.View(ctx, fn)
}

func (s *countingStore) calls() int64 { return s.tx.Load() + s.view.Load() }

type handled struct {
	mu   sync.Mutex
	seen []string
}

func (h *handled) add(c store.Claim) {
	h.mu.Lock()
	h.seen = append(h.seen, string(c.Item.ID))
	h.mu.Unlock()
}

func (h *handled) list() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.seen...)
}

type fixture struct {
	c   *FakeClock
	st  *countingStore
	w   *Worker
	h   *handled
	out func(store.Claim) Outcome
}

func newFixture(t *testing.T, budget int, parts ...string) *fixture {
	t.Helper()
	f := &fixture{c: NewFakeClock(t0), st: &countingStore{Store: memstore.New(store.DefaultConfig())}, h: &handled{}}
	f.out = func(store.Claim) Outcome { return Outcome{Action: Complete} }
	work := &WorkDrainer{Store: f.st, Clock: f.c, Kinds: []string{"job"}, Owner: "node-a", LeaseFor: 30 * time.Second,
		Handle: func(_ context.Context, c store.Claim) Outcome { f.h.add(c); return f.out(c) }}
	exp := &ExpiryDrainer{Store: f.st, Clock: f.c}
	f.w = New(Config{Clock: f.c, Budget: budget, Drainer: Router{Routes: map[string]Drainer{ExpiryPartition: exp}, Default: work}})
	f.w.Start(context.Background())
	t.Cleanup(f.w.Stop)
	f.w.Assign(append([]string{ExpiryPartition}, parts...)...) // startup recovery
	f.w.WaitIdle()
	return f
}

func (f *fixture) enqueue(t *testing.T, part, lane, id string, notBefore time.Time, mutate ...func(*store.WorkSpec)) {
	t.Helper()
	spec := store.WorkSpec{Kind: "job", ID: store.WorkID(id), Partition: part, Lane: []byte(lane), Payload: []byte(id),
		Cause: "test", NotBefore: toMillis(notBefore)}
	for _, m := range mutate {
		m(&spec)
	}
	err := f.st.InTx(context.Background(), func(tx store.Tx) error { _, err := tx.EnqueueWork(spec, toMillis(f.c.Now())); return err })
	if err != nil {
		t.Fatal(err)
	}
	// After commit: wake if runnable now, else schedule the concrete due time.
	if notBefore.After(f.c.Now()) {
		f.w.Schedule(part, notBefore)
	} else {
		f.w.Wake(part)
	}
}

// L3 exit criterion: with empty queues, 24h of fake time produce zero
// store calls, zero drains, zero wakes and zero armed timers after the
// startup recovery.
func TestIdle24hZeroDiscovery(t *testing.T) {
	f := newFixture(t, 32, "p0", "p1", "p2")
	startup := f.st.calls()
	if startup != 4 {
		t.Fatalf("startup recovery should be one query per partition, got %d", startup)
	}
	s0 := f.w.Stats()
	fired0 := f.c.Fired()
	for range 24 * 60 {
		f.c.Advance(time.Minute)
		f.w.WaitIdle()
	}
	f.c.Advance(24 * time.Hour)
	f.w.WaitIdle()
	s1 := f.w.Stats()
	if n := f.st.calls() - startup; n != 0 {
		t.Fatalf("%d store calls while idle", n)
	}
	if s1.Drains != s0.Drains || s1.Wakes != s0.Wakes || s1.TimerFires != s0.TimerFires || f.c.Fired() != fired0 {
		t.Fatalf("idle activity: %+v → %+v", s0, s1)
	}
	if f.c.Pending() != 0 || f.c.Armed() != 0 {
		t.Fatalf("timers armed for empty queues: pending=%d armed-ever=%d", f.c.Pending(), f.c.Armed())
	}
}

// After real work (a retry with a persisted due time and a retained
// completion), the system returns to total silence.
func TestSilenceAfterWorkSettles(t *testing.T) {
	f := newFixture(t, 32, "p0")
	attempts := 0
	f.out = func(c store.Claim) Outcome {
		attempts++
		if attempts == 1 {
			return Outcome{Action: Retry, At: f.c.Now().Add(5 * time.Minute), Reason: "gateway down"}
		}
		return Outcome{Action: Complete}
	}
	f.enqueue(t, "p0", "room-1", "w1", t0, func(s *store.WorkSpec) { s.RetainFor = int64(time.Hour / time.Millisecond) })
	f.w.WaitIdle()
	if d := f.w.Armed()["p0"]; !d.Equal(t0.Add(5 * time.Minute)) {
		t.Fatalf("retry due not armed: %v", f.w.Armed())
	}
	f.c.Advance(5 * time.Minute)
	f.w.WaitIdle()
	if attempts != 2 {
		t.Fatalf("attempts %d", attempts)
	}
	// The retained completion expires at +1h: the expiry partition must be
	// armed by a writer hint (production: the writer schedules the expiry).
	f.w.Schedule(ExpiryPartition, f.c.Now().Add(time.Hour))
	f.w.WaitIdle()
	if _, ok := f.w.Armed()[ExpiryPartition]; !ok {
		t.Fatal("expiry not armed for retained row")
	}
	f.c.Advance(time.Hour)
	f.w.WaitIdle()
	var gone bool
	_ = f.st.View(context.Background(), func(tx store.ReadTx) error {
		it, err := tx.GetWork("job", store.WorkID("w1"))
		gone = it == nil && err == nil
		return nil
	})
	if !gone {
		t.Fatal("retained row not pruned at expiry")
	}
	base := f.st.calls()
	f.c.Advance(24 * time.Hour)
	f.w.WaitIdle()
	if f.st.calls() != base || f.c.Pending() != 0 {
		t.Fatalf("not silent after settling: calls +%d pending %d", f.st.calls()-base, f.c.Pending())
	}
}

// Startup with expiring data already present arms exactly one expiry timer,
// at the earliest expiry.
func TestExpiryArmedFromNextExpiryAtStartup(t *testing.T) {
	c := NewFakeClock(t0)
	st := &countingStore{Store: memstore.New(store.DefaultConfig())}
	ctx := context.Background()
	// Seed: complete a retained item at t0 (expires t0+2h).
	_ = st.InTx(ctx, func(tx store.Tx) error {
		_, err := tx.EnqueueWork(store.WorkSpec{Kind: "job", ID: store.WorkID("x"), Partition: "p", Payload: []byte("x"),
			RetainFor: int64(2 * time.Hour / time.Millisecond)}, toMillis(t0))
		if err != nil {
			return err
		}
		cs, err := tx.ClaimDue(store.ClaimRequest{Partition: "p", Owner: "o", Now: toMillis(t0), LeaseFor: 1000, MaxLanes: 1, PerLane: 1})
		if err != nil {
			return err
		}
		return tx.CompleteWork(cs[0], toMillis(t0))
	})
	w := New(Config{Clock: c, Drainer: &ExpiryDrainer{Store: st, Clock: c, Granularity: time.Hour}})
	w.Start(ctx)
	defer w.Stop()
	w.Assign(ExpiryPartition)
	w.WaitIdle()
	if d := w.Armed()[ExpiryPartition]; !d.Equal(t0.Add(2*time.Hour)) || c.Pending() != 1 {
		t.Fatalf("armed %v pending %d", w.Armed(), c.Pending())
	}
	c.Advance(2 * time.Hour)
	w.WaitIdle()
	if c.Pending() != 0 {
		t.Fatal("expiry timer must disarm once nothing expires")
	}
	if _, ok, _ := nextExpiry(st); ok {
		t.Fatal("not pruned")
	}
}

func nextExpiry(st store.Store) (store.UnixMillis, bool, error) {
	var at store.UnixMillis
	var ok bool
	err := st.View(context.Background(), func(tx store.ReadTx) error {
		var err error
		at, ok, err = tx.NextExpiry()
		return err
	})
	return at, ok, err
}

// A claim abandoned by a dead owner becomes visible to a new owner through
// NextDue (the lease expiry): one timer, no scanning.
func TestAbandonedClaimExpiryVisibleToNewOwner(t *testing.T) {
	f := newFixture(t, 32, "p0")
	f.out = func(store.Claim) Outcome { return Outcome{Action: Abandon} } // crash mid-item
	f.enqueue(t, "p0", "room-1", "w1", t0)
	f.w.WaitIdle()
	f.w.Stop() // owner A dies holding the lease

	var ran atomic.Int32
	b := New(Config{Clock: f.c, Drainer: &WorkDrainer{Store: f.st, Clock: f.c, Owner: "node-b",
		Handle: func(context.Context, store.Claim) Outcome { ran.Add(1); return Outcome{Action: Complete} }}})
	b.Start(context.Background())
	defer b.Stop()
	b.Assign("p0") // owner acquisition → recovery
	b.WaitIdle()
	if d := b.Armed()["p0"]; !d.Equal(t0.Add(30*time.Second)) || ran.Load() != 0 {
		t.Fatalf("lease expiry not armed: %v ran=%d", b.Armed(), ran.Load())
	}
	f.c.Advance(30 * time.Second)
	b.WaitIdle()
	if ran.Load() != 1 || f.c.Pending() != 0 {
		t.Fatalf("not reclaimed at lease expiry: ran=%d pending=%d", ran.Load(), f.c.Pending())
	}
}

// Exhausted work parks, arms nothing, and runs again only on explicit replay.
func TestParkAndExplicitReplay(t *testing.T) {
	f := newFixture(t, 32, "p0")
	fail := true
	f.out = func(store.Claim) Outcome {
		if fail {
			return Outcome{Action: Retry, At: f.c.Now().Add(time.Minute), Reason: "nope"}
		}
		return Outcome{Action: Complete}
	}
	f.enqueue(t, "p0", "room-1", "w1", t0, func(s *store.WorkSpec) { s.MaxAttempts = 2 })
	f.w.WaitIdle()
	f.c.Advance(time.Minute) // attempt 2 fails
	f.w.WaitIdle()
	f.c.Advance(time.Minute) // due again: claim parks it inline (attempts exhausted)
	f.w.WaitIdle()
	if n := len(f.h.list()); n != 2 || f.c.Pending() != 0 {
		t.Fatalf("handled %d pending %d", n, f.c.Pending())
	}
	base := f.st.calls()
	f.c.Advance(24 * time.Hour)
	f.w.WaitIdle()
	if f.st.calls() != base {
		t.Fatal("parked work must not be rediscovered")
	}
	fail = false
	if err := ReplayParked(context.Background(), f.st, f.c, f.w, "job", store.WorkID("w1"), time.Time{}); err != nil {
		t.Fatal(err)
	}
	f.w.WaitIdle()
	if n := len(f.h.list()); n != 3 || f.c.Pending() != 0 {
		t.Fatalf("replay: handled %d pending %d", n, f.c.Pending())
	}
}

// Per-room order is preserved and a small room is not starved by a big one
// in the same partition: each bounded batch takes heads across lanes.
func TestPerRoomOrderAndFairness(t *testing.T) {
	f := newFixture(t, 4, "p0")
	gate := make(chan struct{})
	var once sync.Once
	f.out = func(store.Claim) Outcome {
		once.Do(func() { <-gate })
		return Outcome{Action: Complete}
	}
	for i := range 40 {
		f.enqueue(t, "p0", "big", fmt.Sprintf("big-%02d", i), t0)
	}
	for i := range 3 {
		f.enqueue(t, "p0", "small", fmt.Sprintf("small-%d", i), t0)
	}
	close(gate)
	f.w.WaitIdle()
	seen := f.h.list()
	if len(seen) != 43 {
		t.Fatalf("handled %d", len(seen))
	}
	var big, small []string
	lastSmall := -1
	for i, id := range seen {
		if bytes.HasPrefix([]byte(id), []byte("big")) {
			big = append(big, id)
		} else {
			small = append(small, id)
			lastSmall = i
		}
	}
	for i := 1; i < len(big); i++ {
		if big[i] < big[i-1] {
			t.Fatalf("room order broken: %v", big)
		}
	}
	if fmt.Sprint(small) != "[small-0 small-1 small-2]" {
		t.Fatalf("room order broken: %v", small)
	}
	if lastSmall > 12 {
		t.Fatalf("small room starved; finished at position %d of %v", lastSmall, seen)
	}
	if f.c.Pending() != 0 {
		t.Fatal("timer left armed")
	}
}

// WaitLanes (graceful handoff) returns when the partition's last
// asynchronous lane finishes; a fenced drain claims nothing on a partition
// the node does not hold and reports a refused fence as ownership loss.
func TestWaitLanesAndFencedClaims(t *testing.T) {
	ctx := context.Background()
	cfg := store.DefaultConfig()
	st := memstore.New(cfg)
	c := NewFakeClock(t0)
	if err := st.InTx(ctx, func(tx store.Tx) error {
		_, err := tx.ClaimPartition("p", "A", "a:1", toMillis(c.Now()), 60_000)
		if err != nil {
			return err
		}
		_, err = tx.EnqueueWork(store.WorkSpec{Kind: "job", ID: store.WorkID("x"), Partition: "p", Payload: []byte("x"), NotBefore: toMillis(c.Now())}, toMillis(c.Now()))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	var fence atomic.Pointer[store.Fence]
	fence.Store(&store.Fence{Partition: "p", Node: "A", Epoch: 1})
	var lost atomic.Int32
	d := &WorkDrainer{Store: st, Clock: c, Kinds: []string{"job"}, Owner: "A", InFlight: 1, Waker: nopWaker{},
		Fence: func(p string) (store.Fence, bool) {
			f := fence.Load()
			return *f, f.Epoch != 0
		},
		OnOwnerLost: func(string) { lost.Add(1) },
		Handle: func(ctx context.Context, cl store.Claim) Outcome {
			<-release
			return Outcome{Action: Complete}
		}}
	if err := d.WaitLanes(ctx, "p"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := d.Drain(ctx, "p", 8); err != nil {
		t.Fatal(err)
	}
	if d.InFlightLanes("p") != 1 {
		t.Fatal("lane not in flight")
	}
	done := make(chan error, 1)
	go func() { done <- d.WaitLanes(ctx, "p") }()
	select {
	case <-done:
		t.Fatal("WaitLanes returned with a lane in flight")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	d.Wait()
	// Not held: no claim, no query.
	fence.Store(&store.Fence{})
	if more, next, err := d.Drain(ctx, "p", 8); more || next != nil || err != nil {
		t.Fatalf("unheld drain: %v %v %v", more, next, err)
	}
	// A stale fence: refused, reported, not an error (no backoff).
	fence.Store(&store.Fence{Partition: "p", Node: "A", Epoch: 7})
	if _, _, err := d.Drain(ctx, "p", 8); err != nil || lost.Load() != 1 {
		t.Fatalf("stale fence: err %v lost %d", err, lost.Load())
	}
}

type nopWaker struct{}

func (nopWaker) Wake(string) {}
