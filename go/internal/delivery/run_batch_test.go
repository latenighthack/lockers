package delivery_test

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/latenighthack/lockers/go/internal/delivery"
	"github.com/latenighthack/lockers/go/internal/gateway"
	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/session"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/sqlite"
	"github.com/latenighthack/lockers/go/internal/store/sqlstore"
)

// sqlEnv is env over a SQLite store, whose statement counter shows how much
// SQL a delivery run costs.
func sqlEnv(t *testing.T) (*env, *sqlstore.Store) {
	t.Helper()
	st, err := sqlite.Open(context.Background(), sqlite.Config{Path: filepath.Join(t.TempDir(), "d.db")}, store.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	e := &env{st: st, clock: sched.NewFakeClock(time.Unix(1_800_000_000, 0)), hub: session.NewHub()}
	e.acc = &gateway.Acceptor{Hub: e.hub}
	e.worker = delivery.New(delivery.Config{Store: st, Clock: e.clock, Acceptor: e.acc, Node: "self", Partitions: []string{part}})
	t.Cleanup(e.worker.Close)
	t.Cleanup(e.hub.CloseAll)
	return e, st
}

// TestRoomRunDeliversInBatches: a backlog of events in two rooms reaches
// every subscriber in room order, exactly once, and settles; one room's run
// is accepted and settled in a few transactions instead of two per event,
// so the SQL per event stays far below the per-event path. An undecodable
// event in the middle of a run parks on the per-event path, and the room
// moves on in order.
func TestRoomRunDeliversInBatches(t *testing.T) {
	e, st := sqlEnv(t)
	roomA, roomB := []byte{1}, []byte{2}
	subs := [][]byte{{10}, {11}, {12}}
	e.subscribe(t, roomA, subs...)
	e.subscribe(t, roomB, subs...)
	const n = 40
	for i := range n {
		e.commit(t, roomA, []byte{0xA0, byte(i)}, []byte("a"))
		if i == 20 {
			e.tx(t, func(tx store.Tx) error {
				_, err := tx.CommitBatch(store.CommitBatch{Room: roomB, Partition: part, Fence: store.Fence{Partition: part},
					Actor: store.SystemActor, Events: []store.EventSpec{{ID: []byte{0xBB, 0xFF}, Payload: []byte{0xff, 0xff}}}, Now: e.now()})
				return err
			})
		}
		e.commit(t, roomB, []byte{0xB0, byte(i)}, []byte("b"))
	}
	before := st.Stats().Statements
	e.drain(t)
	used := st.Stats().Statements - before
	events := 2*n + 1
	if per := float64(used) / float64(events); per > 12 {
		t.Fatalf("delivering %d events to 3 sessions took %d statements (%.1f per event); want batched delivery", events, used, per)
	}
	for _, sid := range subs {
		var all []store.InboxEntry
		var after *store.InboxCursor
		for {
			var page store.InboxPage
			_ = st.View(context.Background(), func(tx store.ReadTx) error {
				var err error
				page, err = tx.ReplayInbox(sid, after, nil, 64, 0)
				return err
			})
			all = append(all, page.Entries...)
			if page.Next == nil {
				break
			}
			after = page.Next
		}
		if len(all) != 2*n {
			t.Fatalf("session %x: %d entries, want %d", sid, len(all), 2*n)
		}
		next := map[byte]store.RoomSeq{1: 1, 2: 1}
		for _, en := range all {
			r := en.Room[0]
			if r == 2 && next[r] == 21 {
				next[r]++ // the parked event's sequence
			}
			if en.Seq != next[r] {
				t.Fatalf("session %x room %d: seq %d, want %d", sid, r, en.Seq, next[r])
			}
			next[r]++
		}
	}
	for i := range n {
		for _, id := range [][]byte{{0xA0, byte(i)}, {0xB0, byte(i)}} {
			if w := e.work(t, id); w.State != store.WorkDone {
				t.Fatalf("event %x: state %v", id, w.State)
			}
		}
	}
	if w := e.work(t, []byte{0xBB, 0xFF}); w.State != store.WorkParked {
		t.Fatalf("undecodable event: state %v, want parked", w.State)
	}
	if !bytes.Equal(e.inbox(t, subs[0])[0].Room, roomA) && !bytes.Equal(e.inbox(t, subs[0])[0].Room, roomB) {
		t.Fatal("inbox rows carry their room")
	}
}
