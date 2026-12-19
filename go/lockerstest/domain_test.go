package lockerstest_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"testing"
	"time"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	"github.com/latenighthack/lockers/go/internal/testkit"
	"github.com/latenighthack/lockers/go/lockers"
	"github.com/latenighthack/lockers/go/lockerstest"
)

// notesExt owns a table and writes lockers through the domain surface in
// the same transaction as its own rows.
type notesExt struct{ deps lockers.HostDeps }

func (*notesExt) Name() string { return "notes" }
func (*notesExt) Migrations() []lockers.Migration {
	ddl := `CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL)`
	return []lockers.Migration{{Version: 1, Name: "notes", SQL: map[lockers.Dialect]string{
		lockers.DialectSQLite: ddl, lockers.DialectPostgres: ddl}}}
}
func (*notesExt) Register(lockers.Registrar) error { return nil }
func (n *notesExt) Start(_ context.Context, d lockers.HostDeps) error {
	n.deps = d
	return nil
}
func (*notesExt) Stop(context.Context) error { return nil }

func (n *notesExt) insertNote(ctx context.Context, tx lockers.Tx, id int, body string) error {
	q := `INSERT INTO notes (id, body) VALUES (?, ?)`
	if n.deps.Dialect == lockers.DialectPostgres {
		q = `INSERT INTO notes (id, body) VALUES ($1, $2)`
	}
	_, err := tx.ExecContext(ctx, q, id, body)
	return err
}

func (n *notesExt) noteCount(t *testing.T, id int) int {
	t.Helper()
	q := `SELECT COUNT(*) FROM notes WHERE id = ?`
	if n.deps.Dialect == lockers.DialectPostgres {
		q = `SELECT COUNT(*) FROM notes WHERE id = $1`
	}
	var c int
	if err := n.deps.DB.Raw().QueryRowContext(context.Background(), q, id).Scan(&c); err != nil {
		t.Fatal(err)
	}
	return c
}

func opID() []byte {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return b
}

func writeReq(room, locker []byte, parent int64, payload string) *roomv1.PostLockerChangesRequest {
	return &roomv1.PostLockerChangesRequest{RoomId: &commonv1.RoomId{RawValue: room}, WriteRequestId: opID(),
		Changes: []*roomv1.PostLockerChangeRequest{{LockerId: &commonv1.LockerId{RawValue: locker},
			Locker: testkit.OpenLocker([]byte(payload)), ParentVersion: parent}}}
}

// expectEvent waits for exactly one event carrying locker at version with
// payload, then for silence.
func expectEvent(t *testing.T, w *testkit.Watch, locker []byte, version int64, payload string) {
	t.Helper()
	evs, err := w.Events(10 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 {
		t.Fatalf("want one event, got %d", len(evs))
	}
	l := evs[0].GetLocker()
	if !bytes.Equal(l.GetLockerId().GetRawValue(), locker) || l.GetVersion() != version ||
		string(l.GetLocker().GetOpen().GetEncodedPayload()) != payload {
		t.Fatalf("event %v", evs[0])
	}
	if err := w.Ack(context.Background(), evs...); err != nil {
		t.Fatal(err)
	}
	expectSilence(t, w)
}

func expectSilence(t *testing.T, w *testkit.Watch) {
	t.Helper()
	evs, err := w.Events(300 * time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 0 {
		t.Fatalf("unexpected events: %v", evs)
	}
}

// TestExtensionCommitsLockersInItsTransaction: an extension writes a locker
// (client authority and server authority) in its own InTx together with a
// row of its own table. A rolled-back transaction leaves neither the row nor
// the locker nor any delivery; a committed one stores both and a connected
// client receives each event exactly once. A rejected write applies nothing
// and leaves the transaction usable.
func TestExtensionCommitsLockersInItsTransaction(t *testing.T) {
	for _, name := range []string{"memory", "sqlite", "postgres"} {
		t.Run(name, func(t *testing.T) {
			ext := &notesExt{}
			s := lockerstest.Start(t, lockerstest.WithConfig(storages(t)[name]), lockerstest.WithExtension(ext))
			ctx := context.Background()
			dom := ext.deps.Domain
			if dom == nil || ext.deps.Lockers == nil {
				t.Fatal("HostDeps.Domain / Lockers not set")
			}
			room := []byte("extension-room-1")

			client := testkit.NewWireSession(t)
			w, err := client.Create(ctx, s.URL)
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			if r, err := client.Subscribe(t, ctx, s.URL, room, 1, s.Clock.Now()); err != nil || r.Result != roomv1.SubscriptionResponse_OK {
				t.Fatalf("subscribe %v %v", r, err)
			}

			// 1. Roll back: the note and the locker vanish together.
			abort := errors.New("abort")
			err = ext.deps.DB.InTx(ctx, func(tx lockers.Tx) error {
				if err := ext.insertNote(ctx, tx, 1, "draft"); err != nil {
					return err
				}
				res, err := ext.deps.Lockers.CommitBatch(ctx, tx, lockers.CommitBatchRequest{Request: writeReq(room, []byte("a"), 0, "rolled-back")})
				if err != nil || !res.Committed || res.Response.Result != roomv1.PostLockerChangesResponse_OK {
					t.Fatalf("commit in tx: %v %v", res, err)
				}
				return abort
			})
			if !errors.Is(err, abort) {
				t.Fatalf("InTx = %v", err)
			}
			if ext.noteCount(t, 1) != 0 {
				t.Fatal("note survived rollback")
			}
			if ls, err := dom.GetLockers(ctx, nil, room, []lockers.LockerKey{{ID: []byte("a")}}); err != nil || len(ls) != 0 {
				t.Fatalf("locker survived rollback: %v %v", ls, err)
			}
			if seq, err := dom.RoomSeq(ctx, nil, room); err != nil || seq != 0 {
				t.Fatalf("room seq %d %v", seq, err)
			}
			expectSilence(t, w)

			// 2. Commit: a rejected write first (wrong parent version) applies
			// nothing and leaves the transaction usable; then the real write.
			err = ext.deps.DB.InTx(ctx, func(tx lockers.Tx) error {
				bad, err := dom.CommitBatch(ctx, tx, lockers.CommitBatchRequest{Request: writeReq(room, []byte("a"), 7, "stale")})
				if err != nil || bad.Committed || bad.Response.Result != roomv1.PostLockerChangesResponse_CONFLICT ||
					bad.Response.Changes[0].Result != roomv1.PostLockerChangeResponse_UPDATE_LOCAL_VERSION {
					t.Fatalf("stale write: %v %v", bad, err)
				}
				if err := ext.insertNote(ctx, tx, 2, "published"); err != nil {
					return err
				}
				res, err := dom.CommitBatch(ctx, tx, lockers.CommitBatchRequest{Request: writeReq(room, []byte("a"), 0, "hello")})
				if err != nil || !res.Committed || res.Response.Changes[0].Version != 1 {
					t.Fatalf("commit: %v %v", res, err)
				}
				// Reads in the same transaction see the uncommitted locker.
				ls, err := dom.GetLockers(ctx, tx, room, []lockers.LockerKey{{ID: []byte("a")}})
				if err != nil || len(ls) != 1 || ls[0].Version != 1 {
					t.Fatalf("read in tx: %v %v", ls, err)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if ext.noteCount(t, 2) != 1 {
				t.Fatal("note missing after commit")
			}
			expectEvent(t, w, []byte("a"), 1, "hello")

			// 3. Server authority on a server-owned room, with a note.
			req := lockers.ServerWriteRequest{Room: &commonv1.RoomId{RawValue: room}, WriteRequestID: opID(),
				Writes: []lockers.ServerWrite{{LockerID: []byte("b"), Locker: testkit.OpenLocker([]byte("from-server"))}}}
			var first lockers.CommitBatchResult
			err = ext.deps.DB.InTx(ctx, func(tx lockers.Tx) error {
				if err := ext.insertNote(ctx, tx, 3, "server"); err != nil {
					return err
				}
				var err error
				first, err = dom.CommitServerWrites(ctx, tx, req)
				if err != nil || !first.Committed {
					t.Fatalf("server write: %v %v", first, err)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			expectEvent(t, w, []byte("b"), 1, "from-server")
			// The same write request replays its outcome and applies nothing.
			err = ext.deps.DB.InTx(ctx, func(tx lockers.Tx) error {
				again, err := dom.CommitServerWrites(ctx, tx, req)
				if err != nil || again.Committed || !again.Replayed || again.Response.Changes[0].Version != 1 {
					t.Fatalf("replay: %v %v", again, err)
				}
				// Compare-and-set holds for server writes too.
				stale, err := dom.CommitServerWrites(ctx, tx, lockers.ServerWriteRequest{Room: req.Room, WriteRequestID: opID(),
					Writes: []lockers.ServerWrite{{LockerID: []byte("b"), Locker: testkit.OpenLocker([]byte("x"))}}})
				if err != nil || stale.Committed || stale.Response.Changes[0].Result != roomv1.PostLockerChangeResponse_UPDATE_LOCAL_VERSION {
					t.Fatalf("server CAS: %v %v", stale, err)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			expectSilence(t, w)

			page, err := dom.ListLockers(ctx, nil, lockers.ListLockersRequest{Room: room})
			if err != nil || len(page.Lockers) != 2 || page.Next != nil {
				t.Fatalf("list %v %v", page, err)
			}
			if seq, err := dom.RoomSeq(ctx, nil, room); err != nil || seq != 2 {
				t.Fatalf("room seq %d %v", seq, err)
			}
			if l, err := page.Lockers[1].Decode(); err != nil || string(l.GetOpen().GetEncodedPayload()) != "from-server" {
				t.Fatalf("decode %v %v", l, err)
			}

			// A Tx that did not come from the host is refused.
			if _, err := dom.CommitBatch(ctx, nil, lockers.CommitBatchRequest{Request: writeReq(room, []byte("c"), 0, "x")}); !errors.Is(err, lockers.ErrNotHostTx) {
				t.Fatalf("foreign tx: %v", err)
			}
		})
	}
}
