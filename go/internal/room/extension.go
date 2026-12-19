package room

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"math"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	"github.com/latenighthack/lockers/go/internal/store"
)

// Atomic runs fn so that, when it returns an error, none of its changes to
// the enclosing transaction survive while the transaction itself stays
// usable (a SQL savepoint). Extension writes use it so a rejected batch never
// rolls back the extension's own statements.
type Atomic func(fn func() error) error

// TxCommit is the outcome of a domain write run inside a caller's
// transaction.
type TxCommit struct {
	// Response is the wire reply (also the stored write outcome when the
	// batch committed). Result is INVALID, CONFLICT, NOT_AUTHORIZED,
	// REQUEST_ID_REUSED, NOT_OWNER (with ErrNotOwner) or OK.
	Response *roomv1.PostLockerChangesResponse
	// Committed: the batch was applied in this transaction. Replayed: the
	// write request id already committed with the same request; Response is
	// the stored outcome and nothing was applied.
	Committed, Replayed bool
}

// ErrNotOwner is returned (with a NOT_OWNER response) when this node does not
// own the room, or lost ownership before the commit. Nothing was applied.
var ErrNotOwner = errors.New("room: not the room owner")

var errNotStarted = status.Error(codes.Unavailable, "Room service is not ready")

// placeLocal resolves every shard the request touches; all must be local.
func (s *Service) placeLocal(ctx context.Context, room []byte, keyspaces []int64) (Placement, *commonv1.ShardRedirect, error) {
	for _, ks := range keyspaces {
		p, err := s.placement(ctx, ks, room)
		if err != nil {
			return Placement{}, nil, err
		}
		if !p.Local {
			s.owners.Invalidate(room)
			return Placement{}, redirectOf(p), ErrNotOwner
		}
	}
	p, err := s.placement(ctx, 0, room)
	if err != nil {
		return Placement{}, nil, err
	}
	if !p.Local {
		s.owners.Invalidate(room)
		return Placement{}, redirectOf(p), ErrNotOwner
	}
	return p, nil, nil
}

// afterCommitWake wakes delivery (and the agent worker) for p once the
// caller's transaction commits.
func (s *Service) afterCommitWake(afterCommit func(func()), p Placement, journaled bool) {
	afterCommit(func() {
		s.wake(p.Partition)
		if journaled {
			s.noteAgentPartition(p.Partition)
		}
	})
}

// CommitChangesInTx runs a PostLockerChanges request inside the caller's
// transaction with the same authority as the RPC: shard ownership (the
// fence is checked inside the commit), initial lock grants, write and
// ratchet signatures against the effective locks, expected versions, room
// sequence, write outcome (replay by write request id) and delivery work.
// Agent work is journaled but never awaited (the caller holds a
// transaction). The delivery wake runs after the caller commits. It never
// forwards to a remote owner.
func (s *Service) CommitChangesInTx(ctx context.Context, tx store.Tx, atomic Atomic, afterCommit func(func()),
	req *roomv1.PostLockerChangesRequest) (TxCommit, error) {
	if !s.started.Load() {
		return TxCommit{}, errNotStarted
	}
	if req == nil || !s.shapeValid(req) || !semanticsValid(req) {
		return TxCommit{Response: &roomv1.PostLockerChangesResponse{Result: roomv1.PostLockerChangesResponse_INVALID}}, nil
	}
	room := req.RoomId.RawValue
	var spaces []int64
	seen := map[int64]bool{}
	for _, c := range req.Changes {
		if ks := c.LockerId.GetKeyspace().GetValue(); !seen[ks] {
			seen[ks] = true
			spaces = append(spaces, ks)
		}
	}
	p, redirect, err := s.placeLocal(ctx, room, spaces)
	if errors.Is(err, ErrNotOwner) {
		return notOwner(redirect), err
	}
	if err != nil {
		return TxCommit{}, err
	}
	encoded, err := deterministic.Marshal(req)
	if err != nil {
		return TxCommit{}, err
	}
	digest := sha256.Sum256(encoded)
	var out stagedCommit
	err = atomic(func() error {
		var err error
		out, err = s.stageCommit(ctx, tx, req, digest[:], p, nil, s.now())
		return err
	})
	return s.finishInTx(err, out, p, room, afterCommit)
}

func notOwner(redirect *commonv1.ShardRedirect) TxCommit {
	return TxCommit{Response: &roomv1.PostLockerChangesResponse{Result: roomv1.PostLockerChangesResponse_NOT_OWNER, Redirect: redirect}}
}

// finishInTx maps a staged commit's error to a TxCommit and registers the
// after-commit wake.
func (s *Service) finishInTx(err error, out stagedCommit, p Placement, room []byte, afterCommit func(func())) (TxCommit, error) {
	if resp, ok := asRejected(err); ok {
		return TxCommit{Response: resp.(*roomv1.PostLockerChangesResponse)}, nil
	}
	if err != nil {
		s.observeOwnership(err)
		if isOwnershipLoss(err) {
			s.owners.Invalidate(room)
			return notOwner(nil), ErrNotOwner
		}
		if errors.Is(err, store.ErrIdentityReuse) {
			return TxCommit{Response: &roomv1.PostLockerChangesResponse{Result: roomv1.PostLockerChangesResponse_REQUEST_ID_REUSED}}, nil
		}
		return TxCommit{}, storeStatus(err)
	}
	res := TxCommit{Response: out.reply, Committed: out.committed}
	res.Replayed = !out.committed && out.reply.GetResult() != roomv1.PostLockerChangesResponse_REQUEST_ID_REUSED
	if out.committed {
		s.afterCommitWake(afterCommit, p, out.journaled)
	}
	return res, nil
}

// ServerWrite is one server-authority locker mutation: compare-and-set on
// ExpectedVersion (0 = the locker must not exist or be a tombstone at
// version 0), writing Locker or, with Delete, a tombstone.
type ServerWrite struct {
	Keyspace        int64
	LockerID        []byte
	ExpectedVersion int64
	Locker          *commonv1.Locker
	Delete          bool
	Notification    *commonv1.Notification
}

// ServerWritesInTx commits server-authority writes to a server-owned room in
// the caller's transaction. It needs no client signature, but it never
// overrides client authority: a locker governed by an effective lock (its
// own, its keyspace's or the room's) is refused with NOT_AUTHORIZED, and
// every checked scope is guarded at commit. Ownership (fence inside the
// commit), expected versions, the room sequence, the write outcome (replay by
// writeRequestID) and delivery work are exactly as for client writes, and
// the delivery wake runs after the caller commits.
func (s *Service) ServerWritesInTx(ctx context.Context, tx store.Tx, atomic Atomic, afterCommit func(func()),
	roomID *commonv1.RoomId, writeRequestID []byte, writes []ServerWrite) (TxCommit, error) {
	if !s.started.Load() {
		return TxCommit{}, errNotStarted
	}
	invalid := TxCommit{Response: &roomv1.PostLockerChangesResponse{Result: roomv1.PostLockerChangesResponse_INVALID}}
	if roomID == nil || !validIdentity(roomID.RawValue) || !validRoom(roomID) || len(writes) == 0 || len(writes) > maxBatchItems ||
		len(writeRequestID) < 16 || len(writeRequestID) > 64 {
		return invalid, nil
	}
	canonical := &roomv1.PostLockerChangesRequest{RoomId: roomID, WriteRequestId: writeRequestID}
	seen := map[string]bool{}
	var spaces []int64
	seenSpace := map[int64]bool{}
	for _, w := range writes {
		id := &commonv1.LockerId{RawValue: w.LockerID, Keyspace: &commonv1.LockerKeyspace{Value: w.Keyspace}}
		k := lockerKeyString(w.Keyspace, w.LockerID)
		if !validLockerID(id) || seen[k] || w.ExpectedVersion < 0 || w.ExpectedVersion == math.MaxInt64 ||
			(w.Delete != (w.Locker == nil)) || !validNotification(w.Notification) {
			return invalid, nil
		}
		seen[k] = true
		if !seenSpace[w.Keyspace] {
			seenSpace[w.Keyspace] = true
			spaces = append(spaces, w.Keyspace)
		}
		canonical.Changes = append(canonical.Changes, &roomv1.PostLockerChangeRequest{LockerId: id, Locker: w.Locker,
			ParentVersion: w.ExpectedVersion, Notification: w.Notification})
	}
	if proto.Size(canonical) > min(maxEnvelopeBytes, s.cfg.MaxLockerPayloadBytes) {
		return invalid, nil
	}
	p, redirect, err := s.placeLocal(ctx, roomID.RawValue, spaces)
	if errors.Is(err, ErrNotOwner) {
		return notOwner(redirect), err
	}
	if err != nil {
		return TxCommit{}, err
	}
	encoded, err := deterministic.Marshal(canonical)
	if err != nil {
		return TxCommit{}, err
	}
	digest := sha256.Sum256(append([]byte("server:v1"), encoded...))
	now := s.now()
	var out stagedCommit
	err = atomic(func() error {
		var err error
		out, err = s.stageServerWrites(tx, roomID, canonical, writes, digest[:], p, now)
		return err
	})
	return s.finishInTx(err, out, p, roomID.RawValue, afterCommit)
}

func (s *Service) stageServerWrites(tx store.Tx, roomID *commonv1.RoomId, canonical *roomv1.PostLockerChangesRequest,
	writes []ServerWrite, digest []byte, p Placement, now store.UnixMillis) (stagedCommit, error) {
	var o stagedCommit
	room := store.RoomID(roomID.RawValue)
	if old, err := tx.GetWriteOutcome(room, store.OpID(canonical.WriteRequestId)); err != nil {
		return o, err
	} else if old != nil {
		if !bytes.Equal(old.Digest, digest) {
			o.reply = &roomv1.PostLockerChangesResponse{Result: roomv1.PostLockerChangesResponse_REQUEST_ID_REUSED}
			return o, nil
		}
		o.reply = &roomv1.PostLockerChangesResponse{}
		if err := proto.Unmarshal(old.Outcome, o.reply); err != nil {
			return o, dataLoss("Invalid write outcome")
		}
		return o, nil
	}
	keys := make([]store.LockerKey, len(writes))
	for i, w := range writes {
		keys[i] = store.LockerKey{Keyspace: w.Keyspace, ID: w.LockerID}
	}
	rows, err := tx.GetLockers(store.SystemActor, room, keys)
	if err != nil {
		return o, err
	}
	stored := map[string]*store.Locker{}
	for i := range rows {
		stored[lockerKeyString(rows[i].Key.Keyspace, rows[i].Key.ID)] = &rows[i]
	}
	locks := newLockView(tx, nil, roomID.RawValue)
	results := make([]*roomv1.PostLockerChangeResponse, len(writes))
	batch := store.CommitBatch{Room: room, Partition: p.Partition, Fence: p.Fence, Actor: store.SystemActor, Now: now}
	allOK := true
	for i, w := range writes {
		id := canonical.Changes[i].LockerId
		effective, err := locks.effective(w.Keyspace, w.LockerID)
		if err != nil {
			return o, err
		}
		state := locks.protoOf(effective)
		if effective != nil {
			// A client lock governs this locker: the server has no
			// authority to write under it.
			results[i] = &roomv1.PostLockerChangeResponse{Result: roomv1.PostLockerChangeResponse_NOT_AUTHORIZED, LockState: state}
			allOK = false
			continue
		}
		cur := stored[lockerKeyString(w.Keyspace, w.LockerID)]
		var current int64
		if cur != nil {
			current = int64(cur.Version)
		}
		if current != w.ExpectedVersion {
			existing, err := decodeStoredLocker(cur)
			if err != nil {
				return o, err
			}
			results[i] = &roomv1.PostLockerChangeResponse{Result: roomv1.PostLockerChangeResponse_UPDATE_LOCAL_VERSION, Version: current,
				ExistingLocker: existing}
			allOK = false
			continue
		}
		version := w.ExpectedVersion + 1
		ev := &commonv1.Event{RoomId: roomID, EventId: &commonv1.EventId{RawValue: randomBytes(32)},
			Locker: &commonv1.IdentifiedLocker{LockerId: id, Locker: w.Locker, Version: version}, Notification: w.Notification}
		check := proto.Clone(ev).(*commonv1.Event)
		check.RoomSequence = math.MaxInt64
		if !validEvent(check) {
			return o, reject(&roomv1.PostLockerChangesResponse{Result: roomv1.PostLockerChangesResponse_INVALID})
		}
		spec, err := encodeEvent(ev)
		if err != nil {
			return o, err
		}
		var value []byte
		if !w.Delete {
			if value, err = deterministic.Marshal(w.Locker); err != nil {
				return o, err
			}
		}
		batch.Writes = append(batch.Writes, store.LockerWrite{Key: keys[i], ExpectedVersion: store.Version(w.ExpectedVersion), Value: value, Delete: w.Delete})
		batch.Events = append(batch.Events, spec)
		results[i] = &roomv1.PostLockerChangeResponse{Result: roomv1.PostLockerChangeResponse_OK, Version: version}
	}
	if !allOK {
		for i := range results {
			if results[i] == nil {
				results[i] = &roomv1.PostLockerChangeResponse{Result: roomv1.PostLockerChangeResponse_UNKNOWN_ERROR}
			}
		}
		resp, err := bounded(&roomv1.PostLockerChangesResponse{Result: roomv1.PostLockerChangesResponse_CONFLICT, Changes: results})
		if err != nil {
			return o, err
		}
		return o, reject(resp)
	}
	sources := make([]*roomv1.WriteSourceVersion, len(writes))
	for i := range writes {
		sources[i] = &roomv1.WriteSourceVersion{LockerId: canonical.Changes[i].LockerId, Version: results[i].Version}
	}
	reply, err := bounded(&roomv1.PostLockerChangesResponse{Result: roomv1.PostLockerChangesResponse_OK, Changes: results,
		WriteRequestId: canonical.WriteRequestId, SourceVersions: sources})
	if err != nil {
		return o, err
	}
	outcome, err := deterministic.Marshal(reply)
	if err != nil {
		return o, err
	}
	batch.Op, batch.RequestDigest, batch.Outcome = store.OpID(canonical.WriteRequestId), digest, outcome
	batch.Guards = locks.guards()
	res, err := tx.CommitBatch(batch)
	if err != nil {
		return o, err
	}
	if res.Replayed {
		o.reply = &roomv1.PostLockerChangesResponse{}
		return o, proto.Unmarshal(res.Outcome, o.reply)
	}
	o.reply, o.committed = reply, true
	return o, nil
}
