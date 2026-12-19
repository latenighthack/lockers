package room

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	storagev2 "github.com/latenighthack/lockers/go/gen/storage/v2"
	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/store"
)

// anonymous is the actor of public room calls (they carry no session). Open
// rooms accept it; membership-enforcing rooms refuse it.
var anonymous = store.Actor{}

var deterministic = proto.MarshalOptions{Deterministic: true}

func randomBytes(n int) []byte {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return b
}

func encodeEvent(ev *commonv1.Event) (store.EventSpec, error) {
	payload, err := deterministic.Marshal(ev)
	if err != nil {
		return store.EventSpec{}, err
	}
	return store.EventSpec{ID: store.EventID(ev.EventId.RawValue), Payload: payload}, nil
}

// decodeStoredLocker returns the stored body for an UPDATE_LOCAL_VERSION reply,
// or DATA_LOSS when the row cannot be returned faithfully.
func decodeStoredLocker(l *store.Locker) (*commonv1.Locker, error) {
	if l == nil || l.Deleted {
		return nil, nil
	}
	if !wireValid(l.Value) {
		return nil, dataLoss(fmt.Sprintf("Invalid locker data at version %d", l.Version))
	}
	body := &commonv1.Locker{}
	if err := proto.Unmarshal(l.Value, body); err != nil {
		return nil, dataLoss(fmt.Sprintf("Invalid locker data at version %d", l.Version))
	}
	if !envelopeSupported(body) {
		return nil, dataLoss(fmt.Sprintf("Unsupported locker data at version %d", l.Version))
	}
	return body, nil
}

// ---------- PostLockerChanges ----------

func (s *Service) PostLockerChanges(ctx context.Context, req *roomv1.PostLockerChangesRequest) (*roomv1.PostLockerChangesResponse, error) {
	return s.postLockerChanges(ctx, req)
}

func (s *Service) postLockerChanges(ctx context.Context, req *roomv1.PostLockerChangesRequest) (*roomv1.PostLockerChangesResponse, error) {
	invalid := &roomv1.PostLockerChangesResponse{Result: roomv1.PostLockerChangesResponse_INVALID}
	room := req.RoomId
	if !s.shapeValid(req) {
		return invalid, nil
	}
	changes := req.Changes
	size := proto.Size(req)
	ops := 1 + len(changes)*12
	if req.InitialLock != nil {
		ops += 8
	}
	if err := s.cpu.require(size, ops); err != nil {
		return nil, err
	}
	if !semanticsValid(req) {
		return invalid, nil
	}

	spaces := []int64{}
	seenSpace := map[int64]bool{}
	for _, c := range changes {
		ks := c.LockerId.GetKeyspace().GetValue()
		if !seenSpace[ks] {
			seenSpace[ks] = true
			spaces = append(spaces, ks)
		}
	}
	for _, ks := range spaces {
		p, err := s.placement(ctx, ks, room.RawValue)
		if err != nil {
			return nil, err
		}
		if !p.Local {
			resp := &roomv1.PostLockerChangesResponse{}
			handled, err := s.forward(ctx, room.RawValue, p, "PostLockerChanges", req, resp, func(m proto.Message) bool {
				return m.(*roomv1.PostLockerChangesResponse).Result == roomv1.PostLockerChangesResponse_NOT_OWNER
			})
			if err != nil {
				return nil, err
			}
			if handled {
				return resp, nil
			}
			return &roomv1.PostLockerChangesResponse{Result: roomv1.PostLockerChangesResponse_NOT_OWNER, Redirect: redirectOf(p)}, nil
		}
	}
	if !s.writes.tryAcquire(room.RawValue) {
		return &roomv1.PostLockerChangesResponse{Result: roomv1.PostLockerChangesResponse_UNKNOWN_ERROR}, nil
	}
	encoded, err := deterministic.Marshal(req)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(encoded)

	// Watch before committing: the agent may finish before this request waits.
	watch := s.signals.watch(room.RawValue, req.WriteRequestId)
	defer watch.cancel()
	committed, awaiting, err := s.commitLockerChanges(ctx, req, digest[:])
	if err != nil || !awaiting || !s.started.Load() {
		return committed, err
	}
	if settled := s.awaitAgentOutcome(ctx, room.RawValue, req.WriteRequestId, watch); settled != nil {
		return settled, nil
	}
	return committed, nil
}

// shapeValid is the cheap structural validation of a PostLockerChanges
// request (before CPU admission).
func (s *Service) shapeValid(req *roomv1.PostLockerChangesRequest) bool {
	room := req.RoomId
	if room == nil {
		return false
	}
	changes := req.Changes
	if len(changes) == 0 || len(changes) > maxBatchItems || len(req.WriteRequestId) < 16 || len(req.WriteRequestId) > 64 {
		return false
	}
	seen := map[string]bool{}
	for _, c := range changes {
		if c.LockerId == nil || c.Locker == nil || (c.RoomId != nil && !bytes.Equal(c.RoomId.RawValue, room.RawValue)) {
			return false
		}
		k := lockerKeyString(c.LockerId.GetKeyspace().GetValue(), c.LockerId.RawValue)
		if seen[k] {
			return false
		}
		seen[k] = true
	}
	if proto.Size(req) > min(maxEnvelopeBytes, s.cfg.MaxLockerPayloadBytes) {
		return false
	}
	if !validIdentity(room.RawValue) {
		return false
	}
	for _, c := range changes {
		if !validLockerID(c.LockerId) || !signatureShape(c.WriteSignature, false) ||
			!signatureShape(c.Locker.GetSealed().GetPayload().GetEnclosure().GetSignature(), false) {
			return false
		}
		if r := c.Ratchet; r != nil && (!keyShape(r.NewPublicKey) || !validSharedKeys(r.NewSharedKeys) || !signatureShape(r.Signature, true)) {
			return false
		}
	}
	if g := req.InitialLock; g != nil && (!keyShape(g.PublicKey) || !signatureShape(g.ParentSignature, false)) {
		return false
	}
	return true
}

// semanticsValid is the protocol validation after CPU admission.
func semanticsValid(req *roomv1.PostLockerChangesRequest) bool {
	room := req.RoomId
	if !validRoom(room) || req.ParentLockVersion < 0 || (req.InitialLock != nil && !validGrant(req.InitialLock)) {
		return false
	}
	for _, c := range req.Changes {
		if !validChange(c, room) {
			return false
		}
	}
	return true
}

// stagedWrite is one locker row and its delivery event within a commit.
type stagedWrite struct {
	key      store.LockerKey
	expected store.Version
	value    []byte
	delete   bool
	event    *store.EventSpec // nil: no event (never for lockers today)
}

// commitGroups commits staged writes through as few CommitBatch calls as
// possible. A locker written twice in one request (a derived write to a source
// locker) starts a new batch so each row advances one version per batch; the
// first batch carries the replay outcome, lock puts, guards and extra work.
func commitGroups(tx store.Tx, first store.CommitBatch, writes []stagedWrite) (store.CommitResult, error) {
	var res store.CommitResult
	batch := first
	seen := map[string]bool{}
	flush := func() error {
		r, err := tx.CommitBatch(batch)
		if err != nil {
			return err
		}
		if batch.Op != nil || len(res.Seqs) == 0 && res.RoomSeq == 0 {
			res.Replayed, res.Outcome = r.Replayed, r.Outcome
		}
		res.RoomSeq = r.RoomSeq
		res.Seqs = append(res.Seqs, r.Seqs...)
		next := store.CommitBatch{Room: first.Room, Partition: first.Partition, Fence: first.Fence, Actor: first.Actor, Now: first.Now}
		batch = next
		seen = map[string]bool{}
		return nil
	}
	for _, w := range writes {
		k := lockerKeyString(w.key.Keyspace, w.key.ID)
		if seen[k] {
			if err := flush(); err != nil {
				return res, err
			}
		}
		seen[k] = true
		batch.Writes = append(batch.Writes, store.LockerWrite{Key: w.key, ExpectedVersion: w.expected, Value: w.value, Delete: w.delete})
		if w.event != nil {
			batch.Events = append(batch.Events, *w.event)
		}
	}
	return res, flush()
}

// commitLockerChanges stages and commits one batch in a single transaction. It
// returns the reply and whether the caller should wait for agent work.
func (s *Service) commitLockerChanges(ctx context.Context, req *roomv1.PostLockerChangesRequest, digest []byte) (*roomv1.PostLockerChangesResponse, bool, error) {
	room := req.RoomId
	p, err := s.placement(ctx, 0, room.RawValue)
	if err != nil {
		return nil, false, err
	}
	if !p.Local {
		redirect, err := s.lostRedirect(ctx, room.RawValue)
		if err != nil {
			return nil, false, err
		}
		return &roomv1.PostLockerChangesResponse{Result: roomv1.PostLockerChangesResponse_NOT_OWNER, Redirect: redirect}, false, nil
	}
	prep := s.prepareInline(ctx, req)
	now := s.now()
	var reply *roomv1.PostLockerChangesResponse
	var awaiting, deferred, journaled bool
	err = s.inTx(ctx, func(tx store.Tx) error {
		var out stagedCommit
		var err error
		out, err = s.stageCommit(ctx, tx, req, digest, p, prep, now)
		reply, awaiting, deferred, journaled = out.reply, out.awaiting, out.deferred, out.journaled
		return err
	})
	if resp, ok := asRejected(err); ok {
		prep.cancel()
		return resp.(*roomv1.PostLockerChangesResponse), false, nil
	}
	if err != nil {
		prep.cancel()
		if isOwnershipLoss(err) {
			redirect, rerr := s.lostRedirect(ctx, room.RawValue)
			if rerr != nil {
				return nil, false, rerr
			}
			return &roomv1.PostLockerChangesResponse{Result: roomv1.PostLockerChangesResponse_NOT_OWNER, Redirect: redirect}, false, nil
		}
		if errors.Is(err, store.ErrIdentityReuse) {
			return &roomv1.PostLockerChangesResponse{Result: roomv1.PostLockerChangesResponse_REQUEST_ID_REUSED}, false, nil
		}
		return nil, false, storeStatus(err)
	}
	s.wake(p.Partition)
	if journaled {
		s.noteAgentPartition(p.Partition)
		prep.handOff(agentWorkID(room.RawValue, req.WriteRequestId), deferred)
	} else {
		prep.cancel()
	}
	return reply, awaiting, nil
}

// stagedCommit is what one PostLockerChanges transaction decided.
type stagedCommit struct {
	reply *roomv1.PostLockerChangesResponse
	// awaiting: the caller should wait for agent work; deferred: the inline
	// preparation is still running; journaled: agent work was enqueued.
	awaiting, deferred, journaled bool
	// committed: this transaction applied the batch (not a replay).
	committed bool
}

// stageCommit validates authority (owner fence at commit, locks and
// signatures, expected versions) and commits one PostLockerChanges batch in
// tx: locker rows, lock rows, room sequence, write outcome and delivery work.
// A rejection is returned as a rejected error (see reject); the caller must
// discard tx's changes. The post-commit wake is the caller's.
func (s *Service) stageCommit(ctx context.Context, tx store.Tx, req *roomv1.PostLockerChangesRequest, digest []byte, p Placement,
	prep *inlinePrep, now store.UnixMillis) (stagedCommit, error) {
	var o stagedCommit
	room := req.RoomId
	if old, err := tx.GetWriteOutcome(store.RoomID(room.RawValue), store.OpID(req.WriteRequestId)); err != nil {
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
	base := store.CommitBatch{Room: store.RoomID(room.RawValue), Partition: p.Partition, Fence: p.Fence, Actor: anonymous, Now: now}
	locks := newLockView(tx, tx, room.RawValue)
	locks.base = base
	verifier := signing.LockVerifier{Store: locks}

	var lockState *commonv1.LockState
	if req.InitialLock != nil {
		out, err := verifier.ApplyLock(ctx, room.RawValue, locks.grantOf(req.InitialLock), req.ParentLockVersion)
		if err != nil {
			return o, err
		}
		switch out.Result {
		case signing.LockOK:
			lockState = locks.protoState(out.State)
		case signing.LockStale:
			return o, reject(&roomv1.PostLockerChangesResponse{Result: roomv1.PostLockerChangesResponse_CONFLICT,
				LockState: locks.protoState(out.State)})
		default:
			return o, reject(&roomv1.PostLockerChangesResponse{Result: roomv1.PostLockerChangesResponse_NOT_AUTHORIZED})
		}
	}

	inline := prep.ready()
	keys := make([]store.LockerKey, 0, len(req.Changes))
	for _, c := range req.Changes {
		keys = append(keys, store.LockerKey{Keyspace: c.LockerId.GetKeyspace().GetValue(), ID: c.LockerId.RawValue})
	}
	if inline != nil {
		for _, w := range inline.writes {
			keys = append(keys, store.LockerKey{Keyspace: w.Keyspace, ID: w.LockerId})
		}
	}
	rows, err := tx.GetLockers(anonymous, store.RoomID(room.RawValue), dedupeKeys(keys))
	if err != nil {
		return o, err
	}
	stored := map[string]*store.Locker{}
	for i := range rows {
		stored[lockerKeyString(rows[i].Key.Keyspace, rows[i].Key.ID)] = &rows[i]
	}

	results := make([]*roomv1.PostLockerChangeResponse, 0, len(req.Changes))
	var writes []stagedWrite
	allOK := true
	for _, c := range req.Changes {
		r, w, err := s.performChange(ctx, locks, &verifier, room, c, stored[lockerKeyString(c.LockerId.GetKeyspace().GetValue(), c.LockerId.RawValue)])
		if err != nil {
			return o, err
		}
		results = append(results, r)
		if r.Result != roomv1.PostLockerChangeResponse_OK {
			allOK = false
			continue
		}
		writes = append(writes, *w)
	}
	if !allOK {
		resp, err := bounded(&roomv1.PostLockerChangesResponse{Result: roomv1.PostLockerChangesResponse_CONFLICT,
			Changes: results, LockState: lockState})
		if err != nil {
			return o, err
		}
		return o, reject(resp)
	}

	applied := false
	if inline != nil {
		active, err := s.agentWorkActive(tx, p.Partition)
		if err != nil {
			return o, err
		}
		applied = !active
	}
	var derived []*commonv1.IdentifiedLocker
	if applied {
		var derivedWrites []stagedWrite
		derived, derivedWrites, err = stageDerived(room, inline.writes, writes, stored)
		if err != nil {
			applied = false
			derived = nil
		} else {
			writes = append(writes, derivedWrites...)
		}
	}
	agentPending := s.agents != NoAgents && !applied
	sourceVersions := make([]*roomv1.WriteSourceVersion, len(req.Changes))
	for i, c := range req.Changes {
		sourceVersions[i] = &roomv1.WriteSourceVersion{LockerId: c.LockerId, Version: results[i].Version}
	}
	pending, err := bounded(&roomv1.PostLockerChangesResponse{Result: roomv1.PostLockerChangesResponse_OK, Changes: results,
		LockState: lockState, AgentPending: agentPending, WriteRequestId: req.WriteRequestId, SourceVersions: sourceVersions})
	if err != nil {
		return o, err
	}
	outcome, err := deterministic.Marshal(pending)
	if err != nil {
		return o, err
	}
	first := base
	first.Op, first.RequestDigest, first.Outcome = store.OpID(req.WriteRequestId), digest, outcome
	first.Locks, first.Guards = locks.take(), locks.guards()
	if agentPending {
		o.deferred = prep.deferred()
		notBefore := now
		if o.deferred {
			notBefore = now + store.UnixMillis(s.cfg.AgentTimeout.Milliseconds())
		}
		spec, err := s.journalSpec(req, pending, p.Partition, notBefore)
		if err != nil {
			return o, err
		}
		first.Work = []store.WorkSpec{spec}
		o.journaled = true
	}
	res, err := commitGroups(tx, first, writes)
	if err != nil {
		return o, err
	}
	if res.Replayed {
		o.reply = &roomv1.PostLockerChangesResponse{}
		return o, proto.Unmarshal(res.Outcome, o.reply)
	}
	if applied {
		for _, commit := range inline.commits {
			if err := commit(ctx, tx); err != nil {
				return o, err
			}
		}
	}
	o.reply = withDerived(pending, derived)
	o.awaiting = agentPending && !o.deferred
	o.committed = true
	return o, nil
}

func dedupeKeys(keys []store.LockerKey) []store.LockerKey {
	seen := map[string]bool{}
	out := keys[:0:0]
	for _, k := range keys {
		s := lockerKeyString(k.Keyspace, k.ID)
		if !seen[s] {
			seen[s] = true
			out = append(out, k)
		}
	}
	return out
}

// withDerived adds committed derived lockers when the reply still fits.
func withDerived(resp *roomv1.PostLockerChangesResponse, derived []*commonv1.IdentifiedLocker) *roomv1.PostLockerChangesResponse {
	if len(derived) == 0 {
		return resp
	}
	reply := proto.Clone(resp).(*roomv1.PostLockerChangesResponse)
	reply.DerivedLockers = derived
	if proto.Size(reply) <= maxEnvelopeBytes {
		return reply
	}
	return resp
}

// performChange is RoomServiceImpl.performLockerChange. It returns the
// per-change reply and, when OK, the staged write with its event.
func (s *Service) performChange(ctx context.Context, locks *lockView, verifier *signing.LockVerifier, room *commonv1.RoomId,
	c *roomv1.PostLockerChangeRequest, stored *store.Locker) (*roomv1.PostLockerChangeResponse, *stagedWrite, error) {
	if !envelopeSupported(c.Locker) {
		return &roomv1.PostLockerChangeResponse{Result: roomv1.PostLockerChangeResponse_NOT_AUTHORIZED}, nil, nil
	}
	encodedLocker, err := deterministic.Marshal(c.Locker)
	if err != nil {
		return nil, nil, err
	}
	id := lockerIDOf(c.LockerId)
	effective, err := locks.effective(id.Keyspace, id.Raw)
	if err != nil {
		return nil, nil, err
	}
	if c.Ratchet != nil && effective == nil {
		return &roomv1.PostLockerChangeResponse{Result: roomv1.PostLockerChangeResponse_NOT_AUTHORIZED}, nil, nil
	}
	effectiveState := locks.protoOf(effective)
	parent := c.ParentVersion
	var version int64
	switch {
	case stored == nil && parent == 0:
		version = 1
	case stored != nil && int64(stored.Version) == parent && parent >= 0 && parent < math.MaxInt64:
		version = parent + 1
	default:
		existing, err := decodeStoredLocker(stored)
		if err != nil {
			return nil, nil, err
		}
		var current int64
		if stored != nil {
			current = int64(stored.Version)
		}
		// Owner-only keyspaces reveal the stored body of a conflict only to a
		// writer whose signature verifies with the effective lock key.
		if s.ownerOnly(room.RawValue, id.Keyspace) && !s.ownerSignedWrite(effective, room.RawValue, id, c) {
			existing = nil
		}
		return &roomv1.PostLockerChangeResponse{Result: roomv1.PostLockerChangeResponse_UPDATE_LOCAL_VERSION, Version: current,
			ExistingLocker: existing, LockState: effectiveState}, nil, nil
	}
	if effective != nil {
		locks.verify(effective)
		enclosure := c.Locker.GetSealed().GetPayload().GetEnclosure()
		if enclosure == nil {
			return &roomv1.PostLockerChangeResponse{Result: roomv1.PostLockerChangeResponse_SIGNATURE_REQUIRED, LockState: effectiveState}, nil, nil
		}
		hash := signing.ContentHash(enclosure.InnerPayload)
		if checksum := c.Locker.GetSealed().GetPayload().GetChecksum(); len(checksum) != 0 && !bytes.Equal(checksum, hash) {
			return &roomv1.PostLockerChangeResponse{Result: roomv1.PostLockerChangeResponse_SIGNATURE_INVALID, LockState: effectiveState}, nil, nil
		}
		notification, err := notificationOf(c.Notification)
		if err != nil {
			return &roomv1.PostLockerChangeResponse{Result: roomv1.PostLockerChangeResponse_SIGNATURE_INVALID, LockState: effectiveState}, nil, nil
		}
		switch signing.VerifyWrite(effective, room.RawValue, id, parent, hash, sigOf(c.WriteSignature), notification) {
		case signing.WriteRequired:
			return &roomv1.PostLockerChangeResponse{Result: roomv1.PostLockerChangeResponse_SIGNATURE_REQUIRED, LockState: effectiveState}, nil, nil
		case signing.WriteInvalid:
			return &roomv1.PostLockerChangeResponse{Result: roomv1.PostLockerChangeResponse_SIGNATURE_INVALID, LockState: effectiveState}, nil, nil
		}
		if c.Ratchet != nil {
			ratchet, err := ratchetOf(c.Ratchet)
			if err != nil {
				return &roomv1.PostLockerChangeResponse{Result: roomv1.PostLockerChangeResponse_SIGNATURE_INVALID, LockState: effectiveState}, nil, nil
			}
			out, err := verifier.ApplyRatchet(ctx, effective, room.RawValue, id, parent, ratchet)
			if err != nil {
				return nil, nil, err
			}
			if !out.OK {
				return &roomv1.PostLockerChangeResponse{Result: roomv1.PostLockerChangeResponse_SIGNATURE_INVALID, LockState: effectiveState}, nil, nil
			}
			effectiveState = locks.protoState(out.State)
		}
	}
	ev := &commonv1.Event{RoomId: room, EventId: &commonv1.EventId{RawValue: randomBytes(32)},
		Locker:       &commonv1.IdentifiedLocker{Locker: c.Locker, LockerId: c.LockerId, Version: version, LockState: effectiveState},
		Notification: c.Notification}
	spec, err := encodeEvent(ev)
	if err != nil {
		return nil, nil, err
	}
	var expected store.Version
	if stored != nil {
		expected = stored.Version
	}
	return &roomv1.PostLockerChangeResponse{Result: roomv1.PostLockerChangeResponse_OK, Version: version, LockState: effectiveState},
		&stagedWrite{key: store.LockerKey{Keyspace: id.Keyspace, ID: store.LockerID(id.Raw)}, expected: expected, value: encodedLocker, event: &spec}, nil
}

// stageDerived versions each derived write after any earlier write to the same
// locker in this commit and builds its delivery event.
func stageDerived(room *commonv1.RoomId, derived []*storagev2.ServerAgentDerivedWrite, earlier []stagedWrite,
	stored map[string]*store.Locker) ([]*commonv1.IdentifiedLocker, []stagedWrite, error) {
	latest := map[string]store.Version{}
	for k, l := range stored {
		latest[k] = l.Version
	}
	for _, w := range earlier {
		latest[lockerKeyString(w.key.Keyspace, w.key.ID)] = w.expected + 1
	}
	var out []*commonv1.IdentifiedLocker
	var writes []stagedWrite
	for _, d := range derived {
		k := lockerKeyString(d.Keyspace, d.LockerId)
		version := latest[k]
		if version < 0 || version == math.MaxInt64 {
			return nil, nil, errAgentOutput("Derived locker version exhausted")
		}
		ev, err := derivedEvent(room, d, int64(version)+1)
		if err != nil {
			return nil, nil, err
		}
		spec, err := encodeEvent(ev)
		if err != nil {
			return nil, nil, err
		}
		writes = append(writes, stagedWrite{key: store.LockerKey{Keyspace: d.Keyspace, ID: d.LockerId}, expected: version,
			value: d.EncodedLocker, event: &spec})
		latest[k] = version + 1
		out = append(out, ev.Locker)
	}
	return out, writes, nil
}

func derivedEvent(room *commonv1.RoomId, w *storagev2.ServerAgentDerivedWrite, version int64) (*commonv1.Event, error) {
	body := &commonv1.Locker{}
	if err := proto.Unmarshal(w.EncodedLocker, body); err != nil {
		return nil, errAgentOutput("Invalid derived locker")
	}
	ev := &commonv1.Event{RoomId: room, EventId: &commonv1.EventId{RawValue: randomBytes(32)},
		Locker: &commonv1.IdentifiedLocker{LockerId: &commonv1.LockerId{RawValue: w.LockerId, Keyspace: &commonv1.LockerKeyspace{Value: w.Keyspace}},
			Locker: body, Version: version}}
	check := proto.Clone(ev).(*commonv1.Event)
	check.RoomSequence = math.MaxInt64
	if !validEvent(check) {
		return nil, errAgentOutput("Derived delivery event exceeds protocol bounds")
	}
	return ev, nil
}

// ---------- PostLockerChange ----------

func (s *Service) PostLockerChange(ctx context.Context, req *roomv1.PostLockerChangeRequest) (*roomv1.PostLockerChangeResponse, error) {
	room := req.RoomId
	if room == nil || !validIdentity(room.RawValue) || (len(req.WriteRequestId) != 0 && (len(req.WriteRequestId) < 16 || len(req.WriteRequestId) > 64)) {
		return &roomv1.PostLockerChangeResponse{Result: roomv1.PostLockerChangeResponse_NOT_AUTHORIZED}, nil
	}
	change := proto.Clone(req).(*roomv1.PostLockerChangeRequest)
	change.WriteRequestId = nil
	op := req.WriteRequestId
	if len(op) == 0 {
		op = randomBytes(32)
	}
	batch, err := s.postLockerChanges(ctx, &roomv1.PostLockerChangesRequest{RoomId: req.RoomId,
		Changes: []*roomv1.PostLockerChangeRequest{change}, WriteRequestId: op})
	if err != nil {
		return nil, err
	}
	if len(batch.Changes) > 0 {
		out := proto.Clone(batch.Changes[0]).(*roomv1.PostLockerChangeResponse)
		out.AgentFailed, out.AgentPending, out.AgentIndeterminate = batch.AgentFailed, batch.AgentPending, batch.AgentIndeterminate
		out.WriteRequestId, out.SourceVersions, out.DerivedLockers = batch.WriteRequestId, batch.SourceVersions, batch.DerivedLockers
		return out, nil
	}
	result := roomv1.PostLockerChangeResponse_UNKNOWN_ERROR
	if batch.Result == roomv1.PostLockerChangesResponse_NOT_OWNER {
		result = roomv1.PostLockerChangeResponse_NOT_OWNER
	}
	return &roomv1.PostLockerChangeResponse{Result: result, Redirect: batch.Redirect}, nil
}

// ---------- DeleteLocker ----------

func (s *Service) DeleteLocker(ctx context.Context, req *roomv1.DeleteLockerRequest) (*roomv1.DeleteLockerResponse, error) {
	resp, err := s.deleteLocker(ctx, req)
	if err != nil {
		return nil, err
	}
	return bounded(resp)
}

func (s *Service) deleteLocker(ctx context.Context, req *roomv1.DeleteLockerRequest) (*roomv1.DeleteLockerResponse, error) {
	unknown := &roomv1.DeleteLockerResponse{Result: roomv1.DeleteLockerResponse_UNKNOWN_ERROR}
	room, id := req.RoomId, req.LockerId
	size := proto.Size(req)
	if room == nil || !validIdentity(room.RawValue) || !validLockerID(id) || size > maxEnvelopeBytes || !signatureShape(req.WriteSignature, false) {
		return unknown, nil
	}
	if err := s.cpu.require(size, 4); err != nil {
		return nil, err
	}
	if !validRoom(room) || req.ParentVersion < 0 || !validNotification(req.Notification) || !validSignature(req.WriteSignature, false) ||
		(len(req.WriteRequestId) != 0 && (len(req.WriteRequestId) < 16 || len(req.WriteRequestId) > 64)) {
		return unknown, nil
	}
	lid := lockerIDOf(id)
	p, err := s.placement(ctx, lid.Keyspace, room.RawValue)
	if err != nil {
		return nil, err
	}
	if !p.Local {
		resp := &roomv1.DeleteLockerResponse{}
		handled, err := s.forward(ctx, room.RawValue, p, "DeleteLocker", req, resp, func(m proto.Message) bool {
			return m.(*roomv1.DeleteLockerResponse).Result == roomv1.DeleteLockerResponse_NOT_OWNER
		})
		if err != nil {
			return nil, err
		}
		if handled {
			return resp, nil
		}
		return &roomv1.DeleteLockerResponse{Result: roomv1.DeleteLockerResponse_NOT_OWNER, Redirect: redirectOf(p)}, nil
	}
	if !s.writes.tryAcquire(room.RawValue) {
		return unknown, nil
	}
	encoded, err := deterministic.Marshal(req)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(append([]byte("delete:v1"), encoded...))
	if p, err = s.placement(ctx, 0, room.RawValue); err != nil {
		return nil, err
	}
	lost := func() (*roomv1.DeleteLockerResponse, error) {
		redirect, err := s.lostRedirect(ctx, room.RawValue)
		if err != nil {
			return nil, err
		}
		return &roomv1.DeleteLockerResponse{Result: roomv1.DeleteLockerResponse_NOT_OWNER, Redirect: redirect}, nil
	}
	if !p.Local {
		return lost()
	}
	now := s.now()
	var out *roomv1.DeleteLockerResponse
	var wrote bool
	err = s.inTx(ctx, func(tx store.Tx) error {
		out, wrote = nil, false
		roomID := store.RoomID(room.RawValue)
		if len(req.WriteRequestId) != 0 {
			old, err := tx.GetWriteOutcome(roomID, store.OpID(req.WriteRequestId))
			if err != nil {
				return err
			}
			if old != nil {
				if !bytes.Equal(old.Digest, digest[:]) {
					out = &roomv1.DeleteLockerResponse{Result: roomv1.DeleteLockerResponse_REQUEST_ID_REUSED, WriteRequestId: req.WriteRequestId}
					return nil
				}
				saved := &roomv1.PostLockerChangesResponse{}
				if err := proto.Unmarshal(old.Outcome, saved); err != nil || len(saved.Changes) != 1 {
					return dataLoss("Invalid write outcome")
				}
				out = &roomv1.DeleteLockerResponse{Result: roomv1.DeleteLockerResponse_OK, Version: saved.Changes[0].Version,
					LockState: saved.Changes[0].LockState, WriteRequestId: req.WriteRequestId}
				return nil
			}
		}
		key := store.LockerKey{Keyspace: lid.Keyspace, ID: store.LockerID(lid.Raw)}
		rows, err := tx.GetLockers(anonymous, roomID, []store.LockerKey{key})
		if err != nil {
			return err
		}
		var stored *store.Locker
		if len(rows) == 1 {
			stored = &rows[0]
		}
		locks := newLockView(tx, tx, room.RawValue)
		effective, err := locks.effective(lid.Keyspace, lid.Raw)
		if err != nil {
			return err
		}
		state := locks.protoOf(effective)
		if effective != nil {
			locks.verify(effective)
			notification, err := notificationOf(req.Notification)
			verdict := signing.WriteInvalid
			if err == nil {
				verdict = signing.VerifyWrite(effective, room.RawValue, lid, req.ParentVersion, []byte{}, sigOf(req.WriteSignature), notification)
			}
			switch verdict {
			case signing.WriteRequired:
				out = &roomv1.DeleteLockerResponse{Result: roomv1.DeleteLockerResponse_SIGNATURE_REQUIRED, LockState: state}
				return nil
			case signing.WriteInvalid:
				out = &roomv1.DeleteLockerResponse{Result: roomv1.DeleteLockerResponse_SIGNATURE_INVALID, LockState: state}
				return nil
			}
		}
		alreadyDeleted := stored != nil && stored.Deleted && int64(stored.Version) == req.ParentVersion
		var version int64
		switch {
		case alreadyDeleted:
			version = int64(stored.Version)
		case stored == nil && req.ParentVersion == 0:
			version = 1
		case stored != nil && int64(stored.Version) == req.ParentVersion && req.ParentVersion < math.MaxInt64:
			version = req.ParentVersion + 1
		default:
			existing, err := decodeStoredLocker(stored)
			if err != nil {
				return err
			}
			var current int64
			if stored != nil {
				current = int64(stored.Version)
			}
			// Owner-only keyspaces: the signature was verified above when the
			// scope is locked; an unlocked one has no owner to reveal it to.
			if effective == nil && s.ownerOnly(room.RawValue, lid.Keyspace) {
				existing = nil
			}
			out = &roomv1.DeleteLockerResponse{Result: roomv1.DeleteLockerResponse_UPDATE_LOCAL_VERSION, Version: current,
				ExistingLocker: existing, LockState: state}
			return nil
		}
		batch := store.CommitBatch{Room: roomID, Partition: p.Partition, Fence: p.Fence, Actor: anonymous, Now: now, Guards: locks.guards()}
		if !alreadyDeleted {
			var expected store.Version
			if stored != nil {
				expected = stored.Version
			}
			ev := &commonv1.Event{RoomId: room, EventId: &commonv1.EventId{RawValue: randomBytes(32)},
				Locker: &commonv1.IdentifiedLocker{LockerId: id, Version: version, LockState: state}, Notification: req.Notification}
			spec, err := encodeEvent(ev)
			if err != nil {
				return err
			}
			batch.Writes = []store.LockerWrite{{Key: key, ExpectedVersion: expected, Delete: true}}
			batch.Events = []store.EventSpec{spec}
			wrote = true
		}
		if len(req.WriteRequestId) != 0 {
			saved := &roomv1.PostLockerChangesResponse{Changes: []*roomv1.PostLockerChangeResponse{{Version: version, LockState: state}},
				SourceVersions: []*roomv1.WriteSourceVersion{{LockerId: id, Version: version}}}
			outcome, err := deterministic.Marshal(saved)
			if err != nil {
				return err
			}
			batch.Op, batch.RequestDigest, batch.Outcome = store.OpID(req.WriteRequestId), digest[:], outcome
		}
		if wrote || batch.Op != nil {
			if _, err := tx.CommitBatch(batch); err != nil {
				return err
			}
		}
		out = &roomv1.DeleteLockerResponse{Result: roomv1.DeleteLockerResponse_OK, Version: version, LockState: state, WriteRequestId: req.WriteRequestId}
		return nil
	})
	if err != nil {
		if isOwnershipLoss(err) {
			return lost()
		}
		if errors.Is(err, store.ErrIdentityReuse) {
			return &roomv1.DeleteLockerResponse{Result: roomv1.DeleteLockerResponse_REQUEST_ID_REUSED, WriteRequestId: req.WriteRequestId}, nil
		}
		return nil, storeStatus(err)
	}
	if wrote {
		s.wake(p.Partition)
	}
	return out, nil
}

// ---------- LockLocker / UnlockLocker ----------

func (s *Service) LockLocker(ctx context.Context, req *roomv1.LockLockerRequest) (*roomv1.LockLockerResponse, error) {
	resp, err := s.lockLocker(ctx, req)
	if err != nil {
		return nil, err
	}
	return bounded(resp)
}

func (s *Service) lockLocker(ctx context.Context, req *roomv1.LockLockerRequest) (*roomv1.LockLockerResponse, error) {
	room, grant := req.RoomId, req.Grant
	if room == nil || grant == nil {
		return &roomv1.LockLockerResponse{Result: roomv1.LockLockerResponse_UNKNOWN_ERROR}, nil
	}
	size := proto.Size(req)
	if size > maxEnvelopeBytes || !validIdentity(room.RawValue) || !signatureShape(grant.ParentSignature, false) || !keyShape(grant.PublicKey) ||
		proto.Size(grant) > maxGrantBytes || !validScope(grant.Scope) {
		return nil, invalidArgument("Invalid write shape")
	}
	if err := s.cpu.require(size, 5); err != nil {
		return nil, err
	}
	if !validRoom(room) || !validGrant(grant) || req.ParentLockVersion < 0 {
		return &roomv1.LockLockerResponse{Result: roomv1.LockLockerResponse_NOT_AUTHORIZED}, nil
	}
	p, err := s.placement(ctx, grant.Scope.GetKeyspace().GetValue(), room.RawValue)
	if err != nil {
		return nil, err
	}
	if !p.Local {
		resp := &roomv1.LockLockerResponse{}
		handled, err := s.forward(ctx, room.RawValue, p, "LockLocker", req, resp, func(m proto.Message) bool {
			return m.(*roomv1.LockLockerResponse).Result == roomv1.LockLockerResponse_NOT_OWNER
		})
		if err != nil {
			return nil, err
		}
		if handled {
			return resp, nil
		}
		return &roomv1.LockLockerResponse{Result: roomv1.LockLockerResponse_NOT_OWNER, Redirect: redirectOf(p)}, nil
	}
	var out *roomv1.LockLockerResponse
	err = s.lockMutation(ctx, room.RawValue, func(locks *lockView, verifier *signing.LockVerifier) error {
		res, err := verifier.ApplyLock(ctx, room.RawValue, locks.grantOf(grant), req.ParentLockVersion)
		if err != nil {
			return err
		}
		switch res.Result {
		case signing.LockOK:
			out = &roomv1.LockLockerResponse{Result: roomv1.LockLockerResponse_OK, LockState: locks.protoState(res.State)}
		case signing.LockStale:
			out = &roomv1.LockLockerResponse{Result: roomv1.LockLockerResponse_UPDATE_LOCAL_VERSION, LockState: locks.protoState(res.State)}
		default:
			out = &roomv1.LockLockerResponse{Result: roomv1.LockLockerResponse_NOT_AUTHORIZED}
		}
		return nil
	})
	if isOwnershipLoss(err) {
		redirect, rerr := s.lostRedirect(ctx, room.RawValue)
		if rerr != nil {
			return nil, rerr
		}
		return &roomv1.LockLockerResponse{Result: roomv1.LockLockerResponse_NOT_OWNER, Redirect: redirect}, nil
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Service) UnlockLocker(ctx context.Context, req *roomv1.UnlockLockerRequest) (*roomv1.UnlockLockerResponse, error) {
	room, scope := req.RoomId, req.Scope
	if room == nil || scope == nil {
		return &roomv1.UnlockLockerResponse{Result: roomv1.UnlockLockerResponse_UNKNOWN_ERROR}, nil
	}
	size := proto.Size(req)
	if size > maxEnvelopeBytes || !validIdentity(room.RawValue) || !signatureShape(req.Signature, true) || !validScope(scope) {
		return nil, invalidArgument("Invalid write shape")
	}
	if err := s.cpu.require(size, 4); err != nil {
		return nil, err
	}
	if !validRoom(room) || !validScope(scope) || req.ParentLockVersion < 0 || !validSignature(req.Signature, true) {
		return &roomv1.UnlockLockerResponse{Result: roomv1.UnlockLockerResponse_SIGNATURE_INVALID}, nil
	}
	p, err := s.placement(ctx, scope.GetKeyspace().GetValue(), room.RawValue)
	if err != nil {
		return nil, err
	}
	if !p.Local {
		resp := &roomv1.UnlockLockerResponse{}
		handled, err := s.forward(ctx, room.RawValue, p, "UnlockLocker", req, resp, func(m proto.Message) bool {
			return m.(*roomv1.UnlockLockerResponse).Result == roomv1.UnlockLockerResponse_NOT_OWNER
		})
		if err != nil {
			return nil, err
		}
		if handled {
			return resp, nil
		}
		return &roomv1.UnlockLockerResponse{Result: roomv1.UnlockLockerResponse_NOT_OWNER, Redirect: redirectOf(p)}, nil
	}
	var out *roomv1.UnlockLockerResponse
	err = s.lockMutation(ctx, room.RawValue, func(locks *lockView, verifier *signing.LockVerifier) error {
		sc := locks.registerScope(scope)
		res, err := verifier.ApplyUnlock(ctx, room.RawValue, sc, sigOf(req.Signature), req.ParentLockVersion)
		if err != nil {
			return err
		}
		switch res {
		case signing.UnlockOK:
			out = &roomv1.UnlockLockerResponse{Result: roomv1.UnlockLockerResponse_OK}
		case signing.UnlockStale:
			out = &roomv1.UnlockLockerResponse{Result: roomv1.UnlockLockerResponse_UPDATE_LOCAL_VERSION}
		default:
			out = &roomv1.UnlockLockerResponse{Result: roomv1.UnlockLockerResponse_SIGNATURE_INVALID}
		}
		return nil
	})
	if isOwnershipLoss(err) {
		redirect, rerr := s.lostRedirect(ctx, room.RawValue)
		if rerr != nil {
			return nil, rerr
		}
		return &roomv1.UnlockLockerResponse{Result: roomv1.UnlockLockerResponse_NOT_OWNER, Redirect: redirect}, nil
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

// lockMutation runs a lock-table mutation in one transaction and commits its
// staged lock puts (no events: lock changes are not delivered).
func (s *Service) lockMutation(ctx context.Context, room []byte, fn func(*lockView, *signing.LockVerifier) error) error {
	p, err := s.placement(ctx, 0, room)
	if err != nil {
		return err
	}
	if !p.Local {
		return &store.OwnerError{Err: store.ErrNotOwner}
	}
	now := s.now()
	err = s.inTx(ctx, func(tx store.Tx) error {
		locks := newLockView(tx, tx, room)
		locks.base = store.CommitBatch{Room: store.RoomID(room), Partition: p.Partition, Fence: p.Fence, Actor: anonymous, Now: now}
		verifier := signing.LockVerifier{Store: locks}
		if err := fn(locks, &verifier); err != nil {
			return err
		}
		return locks.flush()
	})
	switch {
	case err == nil, isOwnershipLoss(err):
		return err
	case errors.Is(err, signing.ErrIncarnationExhausted):
		return status.Error(codes.Internal, "Authority incarnation exhausted")
	}
	return storeStatus(err)
}

// ownerSignedWrite reports whether change c carries a write signature that
// verifies with the effective lock key (used to decide whether a version
// conflict in an owner-only keyspace may reveal the stored body).
func (s *Service) ownerSignedWrite(effective *signing.Lock, room []byte, id signing.LockerID, c *roomv1.PostLockerChangeRequest) bool {
	enclosure := c.Locker.GetSealed().GetPayload().GetEnclosure()
	if effective == nil || enclosure == nil {
		return false
	}
	notification, err := notificationOf(c.Notification)
	if err != nil {
		return false
	}
	return signing.VerifyWrite(effective, room, id, c.ParentVersion, signing.ContentHash(enclosure.InnerPayload),
		sigOf(c.WriteSignature), notification) == signing.WriteOK
}
