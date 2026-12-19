package room

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/memstore"
)

func direct(fn func() error) error { return fn() }

type remoteOwner struct{}

func (remoteOwner) Resolve(context.Context, int64, []byte) (Placement, error) {
	return Placement{Addr: "10.0.0.9:7000", Epoch: 3}, nil
}
func (remoteOwner) Invalidate([]byte) {}

// staleOwner claims the room locally with a fence the store does not accept.
type staleOwner struct{}

func (staleOwner) Resolve(context.Context, int64, []byte) (Placement, error) {
	return Placement{Local: true, Partition: "p1", Fence: store.Fence{Partition: "p1", Node: "n1", Epoch: 4}}, nil
}
func (staleOwner) Invalidate([]byte) {}

func extReq(parent int64, n byte) *roomv1.PostLockerChangesRequest {
	return &roomv1.PostLockerChangesRequest{RoomId: testRoom, WriteRequestId: reqID(n), Changes: []*roomv1.PostLockerChangeRequest{write(parent, n)}}
}

func countLockers(t *testing.T, st store.Store) int {
	t.Helper()
	var n int
	if err := st.View(context.Background(), func(tx store.ReadTx) error {
		ls, _, err := tx.ListLockers(store.SystemActor, store.RoomID(testRoom.RawValue), nil, nil, 100)
		n = len(ls)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

// Extension writes cannot bypass ownership: a remote owner is refused before
// anything is staged, and a local placement whose fence the store rejects is
// refused at commit, with nothing applied and no wake.
func TestExtensionWritesEnforceOwnership(t *testing.T) {
	ctx := context.Background()
	for name, owners := range map[string]Ownership{"remote": remoteOwner{}, "stale fence": staleOwner{}} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, func(c *Config) { c.Ownership = owners })
			if name == "stale fence" {
				// A clustered store: unfenced commits are refused too.
				cfg := store.DefaultConfig()
				cfg.AllowUnfenced = false
				h.st = memstore.New(cfg)
				h.svc = New(Config{RoomWritesPerSecond: -1, Ownership: owners, Wake: func(string) { t.Error("wake after a refused commit") }})
				if err := h.svc.Start(ctx, h.st); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(h.svc.Stop)
			}
			var after []func()
			err := h.st.InTx(ctx, func(tx store.Tx) error {
				res, err := h.svc.CommitChangesInTx(ctx, tx, direct, func(f func()) { after = append(after, f) }, extReq(0, 1))
				if !errors.Is(err, ErrNotOwner) || res.Committed || res.Response.Result != roomv1.PostLockerChangesResponse_NOT_OWNER {
					t.Fatalf("client write: %v %v", res, err)
				}
				res, err = h.svc.ServerWritesInTx(ctx, tx, direct, func(f func()) { after = append(after, f) }, testRoom, reqID(2),
					[]ServerWrite{{LockerID: []byte{1}, Locker: body(1)}})
				if !errors.Is(err, ErrNotOwner) || res.Committed || res.Response.Result != roomv1.PostLockerChangesResponse_NOT_OWNER {
					t.Fatalf("server write: %v %v", res, err)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if len(after) != 0 || countLockers(t, h.st) != 0 {
				t.Fatalf("refused writes applied: after=%d", len(after))
			}
		})
	}
}

// Server-authority writes never override client authority: a locker under
// an effective (room-scope) lock is refused.
func TestServerWritesRefuseLockedLockers(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, nil)
	state, _ := proto.Marshal(&commonv1.LockState{Locked: true, Scope: &commonv1.LockScope{Kind: commonv1.LockScopeKind_LOCK_SCOPE_ROOM}, LockVersion: 1})
	if err := h.st.InTx(ctx, func(tx store.Tx) error {
		_, err := tx.CommitBatch(store.CommitBatch{Room: store.RoomID(testRoom.RawValue), Partition: LocalPartition, Fence: store.Fence{Partition: LocalPartition},
			Actor: store.SystemActor, Locks: []store.LockPut{{Scope: store.LockScope{Kind: store.ScopeRoom}, Locked: true, State: state, Establish: true}}, Now: 1})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := h.st.InTx(ctx, func(tx store.Tx) error {
		res, err := h.svc.ServerWritesInTx(ctx, tx, direct, func(func()) { t.Error("wake for a refused write") }, testRoom, reqID(3),
			[]ServerWrite{{LockerID: []byte{1}, Locker: body(1)}})
		if err != nil || res.Committed || res.Response.Result != roomv1.PostLockerChangesResponse_CONFLICT ||
			res.Response.Changes[0].Result != roomv1.PostLockerChangeResponse_NOT_AUTHORIZED {
			t.Fatalf("locked write: %v %v", res, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if countLockers(t, h.st) != 0 {
		t.Fatal("locked locker written")
	}
}
