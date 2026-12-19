package lockers

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	"github.com/latenighthack/lockers/go/internal/room"
	"github.com/latenighthack/lockers/go/internal/store"
)

// ErrNotOwner is returned by domain writes when this node does not own the
// room (or lost ownership before the commit). Nothing was applied; the
// result's Response is NOT_OWNER. Extensions normally abort their
// transaction.
var ErrNotOwner = room.ErrNotOwner

// ErrNotHostTx is returned when a domain operation is given a Tx that did not
// come from HostDeps.DB.InTx.
var ErrNotHostTx = errors.New("lockers: domain operations need a Tx from HostDeps.DB.InTx")

// CommitBatchRequest is a client-authority locker write, run with exactly the
// authority of the Room PostLockerChanges RPC.
type CommitBatchRequest struct {
	// Request is the write as a client would post it (room, changes with
	// parent versions and signatures, optional initial lock grant, write
	// request id 16..64 bytes).
	Request *roomv1.PostLockerChangesRequest
}

// CommitBatchResult is the outcome of a domain write.
type CommitBatchResult struct {
	// Response is the wire reply. Result OK with Committed means the batch
	// is part of the caller's transaction; CONFLICT, NOT_AUTHORIZED,
	// INVALID and REQUEST_ID_REUSED applied nothing and leave the caller's
	// transaction usable.
	Response *roomv1.PostLockerChangesResponse
	// Committed: applied in this transaction (lockers, locks, room sequence,
	// write outcome, delivery work; the delivery wake runs after commit).
	Committed bool
	// Replayed: the write request id had already committed with the same
	// request; Response is the stored outcome and nothing was applied.
	Replayed bool
}

// ServerWrite is one server-authority locker mutation (see
// Domain.CommitServerWrites). ExpectedVersion is compare-and-set: 0 means
// the locker does not exist yet; otherwise it is the current version
// (tombstones included). Exactly one of Locker and Delete is set.
type ServerWrite struct {
	Keyspace        int64
	LockerID        []byte
	ExpectedVersion int64
	Locker          *commonv1.Locker
	Delete          bool
	// Notification is delivered with the event (optional).
	Notification *commonv1.Notification
}

// ServerWriteRequest writes lockers of a server-owned room.
type ServerWriteRequest struct {
	Room *commonv1.RoomId
	// WriteRequestID (16..64 bytes) makes the write replayable: repeating
	// the same request returns the stored outcome.
	WriteRequestID []byte
	Writes         []ServerWrite
}

// LockerKey names a locker within a room.
type LockerKey struct {
	Keyspace int64
	ID       []byte
}

// Locker is a stored locker row (tombstones included).
type Locker struct {
	Key LockerKey
	// Version is the locker's compare-and-set version; RoomSeq the room
	// sequence of the commit that last wrote it.
	Version int64
	RoomSeq int64
	Deleted bool
	// Value is the stored encoded common.v1.Locker (empty for tombstones).
	Value []byte
}

// Decode parses Value (nil for a tombstone).
func (l Locker) Decode() (*commonv1.Locker, error) {
	if l.Deleted {
		return nil, nil
	}
	out := &commonv1.Locker{}
	if err := proto.Unmarshal(l.Value, out); err != nil {
		return nil, fmt.Errorf("lockers: stored locker %d/%x: %w", l.Key.Keyspace, l.Key.ID, err)
	}
	return out, nil
}

// ListLockersRequest pages a room's lockers in (keyspace, id) order.
type ListLockersRequest struct {
	Room []byte
	// Keyspace restricts the listing to one keyspace when set.
	Keyspace *int64
	// After is the exclusive cursor (nil = start).
	After *LockerKey
	// Limit is 1..1024 (0 = 256).
	Limit int
}

// ListLockersResult is one page; Next is nil when the listing is done.
type ListLockersResult struct {
	Lockers []Locker
	Next    *LockerKey
}

// Domain is the Lockers domain surface for extensions (HostDeps.Domain; it
// also implements LockersDomain as HostDeps.Lockers). Writes run inside the
// extension's transaction (a Tx from HostDeps.DB.InTx) and commit or roll
// back with the extension's own statements; each write is atomic on its own,
// so a rejected one leaves the transaction usable. Reads take that Tx too,
// or nil for a fresh read-only transaction.
//
// Every write goes through the same authority as the Room service: the
// partition owner fence inside the commit, lock grants and signatures,
// expected versions, the room sequence, the write outcome and delivery work,
// with the delivery wake after commit. There is no way around the ownership
// check: a non-owner gets ErrNotOwner.
type Domain struct {
	h *Host
}

var _ LockersDomain = (*Domain)(nil)

// hostTxOf returns the host transaction behind tx.
func hostTxOf(tx Tx) (*hostTx, error) {
	h, ok := tx.(*hostTx)
	if !ok || h == nil {
		return nil, ErrNotHostTx
	}
	return h, nil
}

// atomic runs fn under a savepoint of t so a failed domain write leaves none
// of its changes (lock views may flush before a later rejection).
func atomicIn(ctx context.Context, t *hostTx) room.Atomic {
	return func(fn func() error) error {
		if _, err := t.sql.ExecContext(ctx, `SAVEPOINT lockers_domain`); err != nil {
			return err
		}
		if err := fn(); err != nil {
			if _, rerr := t.sql.ExecContext(ctx, `ROLLBACK TO SAVEPOINT lockers_domain`); rerr != nil {
				return errors.Join(err, rerr)
			}
			if _, rerr := t.sql.ExecContext(ctx, `RELEASE SAVEPOINT lockers_domain`); rerr != nil {
				return errors.Join(err, rerr)
			}
			return err
		}
		_, err := t.sql.ExecContext(ctx, `RELEASE SAVEPOINT lockers_domain`)
		return err
	}
}

func resultOf(c room.TxCommit) CommitBatchResult {
	return CommitBatchResult{Response: c.Response, Committed: c.Committed, Replayed: c.Replayed}
}

// CommitBatch runs a client-authority write (PostLockerChanges semantics)
// inside tx. Agent work for the write is journaled and runs after commit;
// the result never waits for it.
func (d *Domain) CommitBatch(ctx context.Context, tx Tx, req CommitBatchRequest) (CommitBatchResult, error) {
	t, err := hostTxOf(tx)
	if err != nil {
		return CommitBatchResult{}, err
	}
	c, err := d.h.room.CommitChangesInTx(ctx, t.st, atomicIn(ctx, t), t.AfterCommit, req.Request)
	return resultOf(c), err
}

// CommitServerWrites writes lockers of a server-owned room inside tx. No
// client signature is needed, but client authority is never overridden: a
// locker governed by an effective lock is refused (NOT_AUTHORIZED) and the
// checked scopes are guarded at commit. Fence, compare-and-set, room
// sequence, write outcome, delivery work and the after-commit wake are as for
// CommitBatch.
func (d *Domain) CommitServerWrites(ctx context.Context, tx Tx, req ServerWriteRequest) (CommitBatchResult, error) {
	t, err := hostTxOf(tx)
	if err != nil {
		return CommitBatchResult{}, err
	}
	writes := make([]room.ServerWrite, len(req.Writes))
	for i, w := range req.Writes {
		writes[i] = room.ServerWrite{Keyspace: w.Keyspace, LockerID: w.LockerID, ExpectedVersion: w.ExpectedVersion,
			Locker: w.Locker, Delete: w.Delete, Notification: w.Notification}
	}
	c, err := d.h.room.ServerWritesInTx(ctx, t.st, atomicIn(ctx, t), t.AfterCommit, req.Room, req.WriteRequestID, writes)
	return resultOf(c), err
}

// read runs fn in tx's domain transaction, or in a fresh read-only one.
func (d *Domain) read(ctx context.Context, tx Tx, fn func(store.ReadTx) error) error {
	if tx != nil {
		t, err := hostTxOf(tx)
		if err != nil {
			return err
		}
		return fn(t.st)
	}
	st := d.h.domainStore()
	if st == nil {
		return errStoreUnavailable
	}
	return st.View(ctx, fn)
}

func lockerOf(l store.Locker) Locker {
	return Locker{Key: LockerKey{Keyspace: l.Key.Keyspace, ID: append([]byte(nil), l.Key.ID...)}, Version: int64(l.Version),
		RoomSeq: int64(l.Seq), Deleted: l.Deleted, Value: append([]byte(nil), l.Value...)}
}

// GetLockers reads up to 1024 lockers of a room (absent ones are omitted),
// in tx or (tx nil) a fresh read-only transaction.
func (d *Domain) GetLockers(ctx context.Context, tx Tx, roomID []byte, keys []LockerKey) ([]Locker, error) {
	sk := make([]store.LockerKey, len(keys))
	for i, k := range keys {
		sk[i] = store.LockerKey{Keyspace: k.Keyspace, ID: k.ID}
	}
	var out []Locker
	err := d.read(ctx, tx, func(r store.ReadTx) error {
		rows, err := r.GetLockers(store.SystemActor, store.RoomID(roomID), sk)
		if err != nil {
			return err
		}
		out = make([]Locker, len(rows))
		for i, l := range rows {
			out[i] = lockerOf(l)
		}
		return nil
	})
	return out, err
}

// ListLockers pages a room's lockers, tombstones included.
func (d *Domain) ListLockers(ctx context.Context, tx Tx, req ListLockersRequest) (ListLockersResult, error) {
	limit := req.Limit
	if limit == 0 {
		limit = 256
	}
	var after *store.LockerKey
	if req.After != nil {
		after = &store.LockerKey{Keyspace: req.After.Keyspace, ID: req.After.ID}
	}
	var out ListLockersResult
	err := d.read(ctx, tx, func(r store.ReadTx) error {
		rows, next, err := r.ListLockers(store.SystemActor, store.RoomID(req.Room), req.Keyspace, after, limit)
		if err != nil {
			return err
		}
		out.Lockers = make([]Locker, len(rows))
		for i, l := range rows {
			out.Lockers[i] = lockerOf(l)
		}
		if next != nil {
			out.Next = &LockerKey{Keyspace: next.Keyspace, ID: append([]byte(nil), next.ID...)}
		}
		return nil
	})
	return out, err
}

// RoomSeq is the room's sequence after its last committed event.
func (d *Domain) RoomSeq(ctx context.Context, tx Tx, roomID []byte) (int64, error) {
	var seq store.RoomSeq
	err := d.read(ctx, tx, func(r store.ReadTx) error {
		var err error
		seq, err = r.RoomSeq(store.RoomID(roomID))
		return err
	})
	return int64(seq), err
}
