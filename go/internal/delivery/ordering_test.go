package delivery_test

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
	"github.com/latenighthack/lockers/go/internal/delivery"
	"github.com/latenighthack/lockers/go/internal/gateway"
	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/testkit"
)

// scriptClient is a peer gateway whose behaviour per call is scripted.
// Calls that reach the backing service really accept into the shared store.
type scriptClient struct {
	backing *gateway.Service
	// script decides call n (0-based): an error to return, or nil to accept.
	// lose=true accepts first, then returns the error (a lost reply).
	script func(n int) (err error, result gateway.Result, lose bool)
	// block, when set, holds every call until it is closed or the call's
	// context ends (a slow destination).
	block chan struct{}

	mu      sync.Mutex
	events  [][]byte // first event id of each call
	active  atomic.Int32
	maxSeen atomic.Int32
}

func (c *scriptClient) PostEvents(ctx context.Context, req *sessionv1.PostEventsRequest) (*sessionv1.PostEventsResponse, error) {
	n := c.active.Add(1)
	defer c.active.Add(-1)
	for {
		m := c.maxSeen.Load()
		if n <= m || c.maxSeen.CompareAndSwap(m, n) {
			break
		}
	}
	c.mu.Lock()
	call := len(c.events)
	c.events = append(c.events, append([]byte{}, req.Groups[0].Event.EventId.RawValue...))
	block := c.block
	c.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return nil, status.Error(codes.DeadlineExceeded, "slow gateway")
		}
	}
	var fail error
	result, lose := gateway.ResultOK, false
	if c.script != nil {
		fail, result, lose = c.script(call)
	}
	if fail != nil && !lose {
		return nil, fail
	}
	out := &sessionv1.PostEventsResponse{}
	if result == gateway.ResultOK && c.backing != nil {
		var err error
		if out, err = c.backing.PostEvents(ctx, req); err != nil {
			return nil, err
		}
	} else {
		for range req.Groups {
			out.Results = append(out.Results, &sessionv1.PostEventResponse{Result: result})
		}
	}
	if fail != nil {
		return nil, fail
	}
	return out, nil
}

func (c *scriptClient) PostEvent(context.Context, *sessionv1.PostEventRequest) (*sessionv1.PostEventResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unused")
}

func (c *scriptClient) posted() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([][]byte(nil), c.events...)
}

func (c *scriptClient) unblock() {
	c.mu.Lock()
	if c.block != nil {
		close(c.block)
		c.block = nil
	}
	c.mu.Unlock()
}

func (e *env) peer() *gateway.Service {
	return &gateway.Service{Store: e.st, Acceptor: &gateway.Acceptor{}, Clock: e.clock}
}

func (e *env) state(t *testing.T, id []byte) store.WorkState { return e.work(t, id).State }

// advanceUntil fires due timers until cond holds.
func (e *env) advanceUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	testkit.Eventually(t, what, func() bool {
		if cond() {
			return true
		}
		if due, ok := e.clock.NextDeadline(); ok {
			e.clock.AdvanceTo(due)
		}
		return false
	})
}

func seqs(entries []store.InboxEntry) []store.RoomSeq {
	var out []store.RoomSeq
	for _, en := range entries {
		out = append(out, en.Seq)
	}
	return out
}

func sameSeqs(t *testing.T, what string, got []store.RoomSeq, want ...store.RoomSeq) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: got %v, want %v", what, got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("%s: got %v, want %v", what, got, want)
		}
	}
}

// A retry of a room's head event blocks the room's later events (claimed in
// the same batch) until it delivers, while other rooms proceed. Driven by the
// real worker: wakes, async lanes and the retry timer.
func TestRoomOrderingUnderRetry(t *testing.T) {
	e := newEnv(t, true)
	room, other := []byte{1}, []byte{2}
	a := &scriptClient{backing: e.peer(), script: func(n int) (error, gateway.Result, bool) {
		if n == 0 {
			return status.Error(codes.Unavailable, "down"), gateway.ResultOK, false
		}
		return nil, gateway.ResultOK, false
	}}
	e.remote.add("a", a)
	e.subscribe(t, room, []byte{10})
	e.route(t, "a", []byte{10})
	e.subscribe(t, other, []byte{30})
	for _, id := range []byte{40, 41, 42} {
		e.commit(t, room, []byte{id}, nil)
	}
	e.commit(t, other, []byte{50}, nil)
	e.commit(t, other, []byte{51}, nil)
	e.worker.Start(context.Background())
	e.worker.Wake(part)

	testkit.Eventually(t, "head retried, other room delivered", func() bool {
		return e.work(t, []byte{40}).Attempts == 1 && e.state(t, []byte{40}) == store.WorkPending &&
			len(e.inbox(t, []byte{30})) == 2 && e.worker.InFlight(part) == 0
	})
	if got := a.posted(); len(got) != 1 {
		t.Fatalf("later events of the room went out behind a retried head: %x", got)
	}
	if n := len(e.inbox(t, []byte{10})); n != 0 {
		t.Fatalf("inbox %d", n)
	}
	for _, id := range []byte{41, 42} {
		if w := e.work(t, []byte{id}); w.State != store.WorkPending || w.Attempts != 0 {
			t.Fatalf("follower %d: %v attempts %d", id, w.State, w.Attempts)
		}
	}
	sameSeqs(t, "other room", seqs(e.inbox(t, []byte{30})), 1, 2)

	e.advanceUntil(t, "room drained", func() bool { return e.state(t, []byte{42}) == store.WorkDone })
	got := a.posted()
	want := [][]byte{{40}, {40}, {41}, {42}}
	if len(got) != len(want) {
		t.Fatalf("calls %x", got)
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("delivery order %x, want %x", got, want)
		}
	}
	sameSeqs(t, "room inbox", seqs(e.inbox(t, []byte{10})), 1, 2, 3)
}

// A parked head leaves its lane and the room moves on (Kotlin semantics);
// an explicit replay delivers it later, and the inbox still replays by room
// sequence.
func TestRoomMovesOnAfterPark(t *testing.T) {
	e := newEnv(t, true)
	room := []byte{1}
	a := &scriptClient{backing: e.peer(), script: func(n int) (error, gateway.Result, bool) {
		if n == 0 {
			return nil, gateway.ResultInvalid, false
		}
		return nil, gateway.ResultOK, false
	}}
	e.remote.add("a", a)
	e.subscribe(t, room, []byte{10})
	e.route(t, "a", []byte{10})
	for _, id := range []byte{40, 41, 42} {
		e.commit(t, room, []byte{id}, nil)
	}
	e.worker.Start(context.Background())
	e.worker.Wake(part)
	testkit.Eventually(t, "room moved on", func() bool { return e.state(t, []byte{42}) == store.WorkDone })
	if e.state(t, []byte{40}) != store.WorkParked {
		t.Fatal("head not parked")
	}
	sameSeqs(t, "after park", seqs(e.inbox(t, []byte{10})), 2, 3)

	if err := sched.ReplayParked(context.Background(), e.st, e.clock, e.worker, store.KindDelivery, []byte{40}, time.Time{}); err != nil {
		t.Fatal(err)
	}
	testkit.Eventually(t, "replayed", func() bool { return e.state(t, []byte{40}) == store.WorkDone })
	sameSeqs(t, "inbox replay is in room order", seqs(e.inbox(t, []byte{10})), 1, 2, 3)
}

// A slow destination gateway holds only its own rooms: deliveries to other
// gateways (and the fast recipients of a room shared with the slow one)
// complete within a bound, concurrent calls to the slow gateway stay under
// PerDestination, and the slow calls end at CallTimeout and retry.
func TestSlowGatewayIsolated(t *testing.T) {
	const perDest = 2
	e := newEnv(t, true, func(c *delivery.Config) {
		c.InFlight = 8
		c.PerDestination = perDest
		c.CallTimeout = 2 * time.Second
	})
	slow := &scriptClient{backing: e.peer(), block: make(chan struct{})}
	fast := &scriptClient{backing: e.peer()}
	e.remote.add("slow", slow)
	e.remote.add("fast", fast)

	// Ten rooms with a recipient on the slow gateway commit first, so they
	// are claimed first; then a mixed room, then ten fast rooms.
	var slowEvents, fastSessions [][]byte
	for i := range 10 {
		room, sid, ev := []byte{1, byte(i)}, []byte{10, byte(i)}, []byte{40, byte(i)}
		e.subscribe(t, room, sid)
		e.route(t, "slow", sid)
		e.commit(t, room, ev, nil)
		slowEvents = append(slowEvents, ev)
	}
	mixed := []byte{3}
	e.subscribe(t, mixed, []byte{12, 0}, []byte{12, 1})
	e.route(t, "slow", []byte{12, 0})
	e.route(t, "fast", []byte{12, 1})
	e.commit(t, mixed, []byte{42}, nil)
	slowEvents = append(slowEvents, []byte{42})
	fastSessions = append(fastSessions, []byte{12, 1})
	for i := range 10 {
		room, sid := []byte{2, byte(i)}, []byte{11, byte(i)}
		e.subscribe(t, room, sid)
		e.route(t, "fast", sid)
		e.commit(t, room, []byte{41, byte(i)}, nil)
		fastSessions = append(fastSessions, sid)
	}
	local := []byte{13}
	e.subscribe(t, []byte{4}, local)
	e.commit(t, []byte{4}, []byte{43}, nil)
	fastSessions = append(fastSessions, local)

	start := time.Now()
	e.worker.Start(context.Background())
	e.worker.Wake(part)
	const bound = time.Second // well under the slow gateway's 2s call timeout
	for {
		done := 0
		for _, sid := range fastSessions {
			if len(e.inbox(t, sid)) == 1 {
				done++
			}
		}
		if done == len(fastSessions) {
			break
		}
		if time.Since(start) > bound {
			t.Fatalf("only %d/%d fast deliveries within %v while a gateway is slow", done, len(fastSessions), bound)
		}
		time.Sleep(2 * time.Millisecond)
	}
	if m := slow.maxSeen.Load(); m > perDest {
		t.Fatalf("%d concurrent calls to one destination (limit %d)", m, perDest)
	}
	// The slow calls hit their timeout; nothing is lost: every slow event is
	// pending a retry.
	testkit.Eventually(t, "slow calls time out into retries", func() bool {
		for _, ev := range slowEvents {
			if w := e.work(t, ev); w.State != store.WorkPending || w.Attempts == 0 {
				return false
			}
		}
		return e.worker.InFlight(part) == 0
	})
	if m := slow.maxSeen.Load(); m > perDest {
		t.Fatalf("%d concurrent calls to one destination (limit %d)", m, perDest)
	}
	slow.unblock()
	e.advanceUntil(t, "slow rooms recover", func() bool {
		for _, ev := range slowEvents {
			if e.state(t, ev) != store.WorkDone {
				return false
			}
		}
		return true
	})
	for i := range 10 {
		if n := len(e.inbox(t, []byte{10, byte(i)})); n != 1 {
			t.Fatalf("slow recipient %d: %d rows", i, n)
		}
	}
	if n := len(e.inbox(t, []byte{12, 1})); n != 1 {
		t.Fatalf("mixed room's fast recipient re-accepted: %d rows", n)
	}
}

// A session that moves from gateway A to gateway B while its event is
// waiting to retry receives it exactly once, in room order, whether A failed
// before accepting or accepted and lost the reply.
func TestReconnectMidRetryLandsOnce(t *testing.T) {
	for _, lose := range []bool{false, true} {
		name := "a-failed"
		if lose {
			name = "a-accepted-reply-lost"
		}
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, true)
			room, sid := []byte{1}, []byte{10}
			a := &scriptClient{backing: e.peer(), script: func(int) (error, gateway.Result, bool) {
				return status.Error(codes.Unavailable, "a down"), gateway.ResultOK, lose
			}}
			b := &scriptClient{backing: e.peer()}
			e.remote.add("a", a)
			e.remote.add("b", b)
			e.subscribe(t, room, sid)
			e.route(t, "a", sid)
			e.commit(t, room, []byte{20}, []byte("x"))
			e.commit(t, room, []byte{21}, []byte("y"))
			e.drain(t)
			w := e.work(t, []byte{20})
			if w.State != store.WorkPending || w.Attempts != 1 {
				t.Fatalf("after A failed: %v %d", w.State, w.Attempts)
			}
			wantRows := 0
			if lose {
				wantRows = 1
			}
			if n := len(e.inbox(t, sid)); n != wantRows {
				t.Fatalf("inbox before move %d", n)
			}

			// The session reconnects on B before the retry is due.
			e.tx(t, func(tx store.Tx) error { return tx.DeleteGateway(sid, "a", "a") })
			e.route(t, "b", sid)
			e.clock.AdvanceTo(time.UnixMilli(int64(w.NotBefore)))
			e.drain(t)

			if n := len(a.posted()); n != 1 {
				t.Fatalf("A calls %d", n)
			}
			got := b.posted()
			if len(got) != 2 || !bytes.Equal(got[0], []byte{20}) || !bytes.Equal(got[1], []byte{21}) {
				t.Fatalf("B calls %x", got)
			}
			sameSeqs(t, "inbox", seqs(e.inbox(t, sid)), 1, 2)
			for _, id := range []byte{20, 21} {
				if e.state(t, []byte{id}) != store.WorkDone {
					t.Fatalf("%d not done", id)
				}
			}
		})
	}
}
