// Package room ports the Kotlin Room service (RoomServiceImpl and its
// collaborators) onto the transactional domain store.
//
// Every mutation runs in one store transaction and commits through
// store.Tx.CommitBatch: locker rows, lock rows, the room sequence, the replay
// outcome (operation identity → encoded response) and the delivery work for its
// events commit together or not at all. Delivery happens later from that durable
// work, so a delivery failure never fails a committed write.
//
// Privacy: this package never logs or traces payloads, peer labels or
// capabilities.
package room

import (
	"context"
	"crypto/subtle"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	"github.com/latenighthack/lockers/go/internal/access"
	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/store"
)

// PeerTokenHeader authenticates forwarded peer writes (Kotlin PEER_TOKEN_HEADER).
const PeerTokenHeader = "x-lockers-peer-token"

// Config configures a Service.
type Config struct {
	// MaxLockerPayloadBytes is LOCKERS_MAX_LOCKER_BYTES (default 1 MiB).
	MaxLockerPayloadBytes int
	// DisableDeliveryOutbox mirrors LOCKERS_DELIVERY_OUTBOX_ENABLED=false (it
	// only changes the advertised capabilities; Go always commits through the
	// store's outbox).
	DisableDeliveryOutbox bool
	// RoomWritesPerSecond / RoomWriteBurst (defaults 50 / 100; negative disables).
	RoomWritesPerSecond int
	RoomWriteBurst      int
	Limits              Limits
	// PeerToken, when set, restricts private redirects to credentialed peers.
	PeerToken string

	Ownership Ownership // default LocalOwnership
	Forwarder Forwarder // optional
	Agents    AgentRegistry
	// AgentTimeout bounds one agent execution (default 30s); InlineWait bounds
	// how long a request waits for agent work (default 5s).
	AgentTimeout     time.Duration
	AgentMaxAttempts int
	InlineWait       time.Duration
	// AgentWorkLease is the work lease of a claimed agent journal item
	// (default 30s, within [300ms, 30s]). A running execution renews it
	// every AgentWorkLease/3, so it may be shorter than AgentTimeout; it
	// bounds how long a crashed node's claim hides the item when no new
	// owner voids it.
	AgentWorkLease time.Duration
	// PartitionFence (cluster) returns the ownership fence of an authority
	// partition; agent claims carry it, and partitions run only when
	// assigned. OnOwnerLost is told when a fenced claim was refused.
	PartitionFence func(partition string) (store.Fence, bool)
	OnOwnerLost    func(partition string)

	// Now is the wall clock (default time.Now).
	Now func() time.Time
	// Wake is called after a commit that enqueued work in partition.
	Wake func(partition string)
	// Metrics (optional) receives room counters; see metrics.go.
	Metrics Metrics
	// Span (optional) starts a child span for one read-write transaction (the
	// commit path); the returned func ends it with the transaction's error.
	// Names are fixed operations, never identifiers.
	Span func(ctx context.Context, op string) (context.Context, func(error))
}

// Service implements roomv1.RoomServer.
type Service struct {
	roomv1.UnimplementedRoomServer

	cfg     Config
	limits  Limits
	caps    *roomv1.CapabilitiesResponse
	cpu     *cpuAdmission
	reads   *readAdmission
	writes  *rateLimiter
	owners  Ownership
	agents  AgentRegistry
	signals *signals

	mu      sync.RWMutex
	st      store.Store
	started atomic.Bool
	worker  *agentWorker
	access  atomic.Pointer[access.Policy]

	// late holds slow transactional preparations by journal id until due.
	lateMu sync.Mutex
	late   map[string]*inlineResult
}

// New builds a Service. It serves Capabilities immediately; every other RPC
// answers UNAVAILABLE until Start binds a store.
func New(cfg Config) *Service {
	if cfg.MaxLockerPayloadBytes <= 0 {
		cfg.MaxLockerPayloadBytes = 1 << 20
	}
	if cfg.RoomWritesPerSecond == 0 {
		cfg.RoomWritesPerSecond = 50
	}
	if cfg.RoomWriteBurst <= 0 {
		cfg.RoomWriteBurst = 100
	}
	if cfg.Ownership == nil {
		cfg.Ownership = LocalOwnership{}
	}
	if cfg.Agents == nil {
		cfg.Agents = NoAgents
	}
	if cfg.AgentTimeout <= 0 {
		cfg.AgentTimeout = 30 * time.Second
	}
	if cfg.AgentWorkLease <= 0 || cfg.AgentWorkLease > 30*time.Second {
		cfg.AgentWorkLease = 30 * time.Second
	}
	cfg.AgentWorkLease = max(cfg.AgentWorkLease, 300*time.Millisecond)
	if cfg.AgentMaxAttempts <= 0 {
		cfg.AgentMaxAttempts = 8
	}
	if cfg.InlineWait <= 0 {
		cfg.InlineWait = 5 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	limits := cfg.Limits.withDefaults()
	mono := systemMonotonic()
	maxBytes := int32(maxEnvelopeBytes)
	if l := int32(cfg.MaxLockerPayloadBytes); l < maxBytes {
		maxBytes = l
	}
	outbox := !cfg.DisableDeliveryOutbox
	s := &Service{cfg: cfg, limits: limits,
		// Ported from RoomServiceImpl.capabilities. The store-derived flags
		// (subscriptionRevisions, snapshotPaging) hold for every Go store.
		caps: &roomv1.CapabilitiesResponse{
			SubscriptionRevisions: true, AuthorityV2: true, DeleteReceipts: true, SnapshotPaging: true,
			WatchChallengeVersion: signing.WatchChallengeVersion,
			WriteOutcomes:         true, SubscribeAndSnapshot: outbox, GetLockers: true, PostLockerChanges: outbox,
			WriteReceipts: outbox, MaxBatchItems: maxBatchItems, MaxBatchBytes: maxBytes,
		},
		cpu: newCPUAdmission(limits, mono), reads: newReadAdmission(limits, mono),
		writes: newRateLimiter(cfg.RoomWritesPerSecond, cfg.RoomWriteBurst, mono),
		owners: cfg.Ownership, agents: cfg.Agents, signals: newSignals(), late: map[string]*inlineResult{}}
	return s
}

// Start binds the store and starts the agent worker (if an agent is installed).
func (s *Service) Start(ctx context.Context, st store.Store) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.st != nil {
		return errors.New("room: already started")
	}
	s.st = st
	if s.agents != NoAgents {
		s.worker = newAgentWorker(s)
		s.worker.start(ctx)
	}
	s.started.Store(true)
	return nil
}

// Stop stops background agent work.
func (s *Service) Stop() {
	s.mu.Lock()
	w := s.worker
	s.worker = nil
	s.mu.Unlock()
	if w != nil {
		w.stop()
	}
}

func (s *Service) store() (store.Store, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.st == nil {
		return nil, status.Error(codes.Unavailable, "Room service is not ready")
	}
	return s.st, nil
}

func (s *Service) now() store.UnixMillis { return store.UnixMillis(s.cfg.Now().UnixMilli()) }

func (s *Service) wake(partition string) {
	s.mu.RLock()
	fn := s.cfg.Wake
	s.mu.RUnlock()
	if fn != nil {
		fn(partition)
	}
}

// SetWake installs the post-commit wake hook (the host scheduler exists only
// once storage is open).
func (s *Service) SetWake(fn func(partition string)) {
	s.mu.Lock()
	s.cfg.Wake = fn
	s.mu.Unlock()
}

// view runs fn in a read-only transaction.
func (s *Service) view(ctx context.Context, fn func(store.ReadTx) error) error {
	st, err := s.store()
	if err != nil {
		return err
	}
	return st.View(ctx, fn)
}

// inTx runs fn in a read-write transaction.
func (s *Service) inTx(ctx context.Context, fn func(store.Tx) error) (err error) {
	st, err := s.store()
	if err != nil {
		return err
	}
	if s.cfg.Span != nil {
		var end func(error)
		ctx, end = s.cfg.Span(ctx, "lockers.commit")
		defer func() { end(err) }()
	}
	err = st.InTx(ctx, fn)
	s.observeOwnership(err)
	return err
}

// validateRead is ReadAdmission.require.
func (s *Service) validateRead(room *commonv1.RoomId) error {
	if room == nil || !validIdentity(room.RawValue) {
		return invalidArgument("Invalid room identity")
	}
	if !s.reads.tryAcquire(room.RawValue) {
		return resourceExhausted("Read admission exhausted")
	}
	if !validRoom(room) {
		return invalidArgument("Invalid room authority")
	}
	return nil
}

// bounded is RoomServiceImpl.boundedResponse.
func bounded[T proto.Message](resp T) (T, error) {
	if proto.Size(resp) > maxEnvelopeBytes {
		var zero T
		return zero, protocolCapacityExceeded(msgEnvelope)
	}
	return resp, nil
}

func (s *Service) trustedPeer(ctx context.Context) bool {
	if s.cfg.PeerToken == "" {
		return false
	}
	md, _ := metadata.FromIncomingContext(ctx)
	got := ""
	if v := md.Get(PeerTokenHeader); len(v) > 0 {
		got = v[0]
	}
	return subtle.ConstantTimeCompare([]byte(s.cfg.PeerToken), []byte(got)) == 1
}

// requireRedirectAccess hides private owner addresses from public callers.
func (s *Service) requireRedirectAccess(ctx context.Context) error {
	if s.cfg.PeerToken != "" && !s.trustedPeer(ctx) {
		return status.Error(codes.Unavailable, "Room owner temporarily unavailable")
	}
	return nil
}

// placement resolves ownership for a write.
func (s *Service) placement(ctx context.Context, keyspace int64, room []byte) (Placement, error) {
	p, err := s.owners.Resolve(ctx, keyspace, room)
	if errors.Is(err, ErrClaimCapacity) {
		return Placement{}, namespaceExhausted(msgClaimNamespace)
	}
	return p, err
}

// forward ports forwardToOwnerOrNull for a non-owner write. It returns
// handled=true with resp filled when the owner answered.
func (s *Service) forward(ctx context.Context, room []byte, p Placement, method string, req, resp proto.Message,
	notOwner func(proto.Message) bool) (bool, error) {
	if s.cfg.Forwarder == nil || p.Addr == "" || isForwarded(ctx) {
		s.owners.Invalidate(room)
		return false, s.requireRedirectAccess(ctx)
	}
	fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := s.cfg.Forwarder.Forward(fctx, p.Addr, method, req, resp); err != nil {
		if st, ok := status.FromError(err); ok && st.Code() != codes.Unauthenticated && st.Code() != codes.PermissionDenied &&
			st.Code() != codes.Unavailable && st.Code() != codes.DeadlineExceeded {
			return false, status.Error(st.Code(), "Room owner could not complete operation")
		}
		s.owners.Invalidate(room)
		return false, s.requireRedirectAccess(ctx)
	}
	if notOwner(resp) {
		s.owners.Invalidate(room)
		return false, s.requireRedirectAccess(ctx)
	}
	return true, nil
}

type forwardedKey struct{}

// WithForwarded marks ctx as a one-hop forwarded peer call (Kotlin "fwd").
func WithForwarded(ctx context.Context) context.Context {
	return context.WithValue(ctx, forwardedKey{}, true)
}

func isForwarded(ctx context.Context) bool { v, _ := ctx.Value(forwardedKey{}).(bool); return v }

// lostRedirect is the onLost path: invalidate, gate private redirects, and
// re-resolve the owner for the NOT_OWNER reply.
func (s *Service) lostRedirect(ctx context.Context, room []byte) (*commonv1.ShardRedirect, error) {
	s.owners.Invalidate(room)
	if err := s.requireRedirectAccess(ctx); err != nil {
		return nil, err
	}
	p, err := s.placement(ctx, 0, room)
	if err != nil {
		return nil, err
	}
	if p.Local {
		return nil, nil
	}
	return redirectOf(p), nil
}

func isOwnershipLoss(err error) bool {
	return errors.Is(err, store.ErrNotOwner) || errors.Is(err, store.ErrEpochStale)
}

// ---------- RPCs: capabilities and reads ----------

func (s *Service) Capabilities(context.Context, *roomv1.CapabilitiesRequest) (*roomv1.CapabilitiesResponse, error) {
	return proto.Clone(s.caps).(*roomv1.CapabilitiesResponse), nil
}

func (s *Service) GetLockScope(ctx context.Context, req *roomv1.GetLockScopeRequest) (*roomv1.GetLockScopeResponse, error) {
	if req.RoomId == nil || req.Scope == nil || !validScope(req.Scope) {
		return &roomv1.GetLockScopeResponse{Result: roomv1.GetLockScopeResponse_INVALID}, nil
	}
	if err := s.validateRead(req.RoomId); err != nil {
		return nil, err
	}
	resp := &roomv1.GetLockScopeResponse{}
	err := s.view(ctx, func(tx store.ReadTx) error {
		locks := newLockView(tx, nil, req.RoomId.RawValue)
		sc := scopeOf(req.Scope)
		state, err := locks.stored(int64(sc.Kind), sc.Keyspace, sc.LockerRaw)
		if err != nil {
			return err
		}
		parent, err := locks.parentState(req.Scope)
		if err != nil {
			return err
		}
		resp.ScopeState, resp.ParentState = state, parent
		return nil
	})
	if err != nil {
		return nil, storeStatus(err)
	}
	return bounded(resp)
}

func (s *Service) GetLocker(ctx context.Context, req *roomv1.GetLockerRequest) (*roomv1.GetLockerResponse, error) {
	if req.LockerId == nil || req.RoomId == nil {
		return &roomv1.GetLockerResponse{Result: roomv1.GetLockerResponse_UNKNOWN_ERROR}, nil
	}
	if !validLockerID(req.LockerId) {
		return nil, invalidArgument("Invalid locker identity")
	}
	if err := s.validateRead(req.RoomId); err != nil {
		return nil, err
	}
	var resp *roomv1.GetLockerResponse
	read := func(tx store.ReadTx) error {
		var err error
		resp, err = s.getLocker(tx, req)
		return err
	}
	var err error
	if ks := req.LockerId.GetKeyspace().GetValue(); s.ownerOnly(req.RoomId.RawValue, ks) {
		err = s.ownerRead(ctx, signing.OpGetLocker, req, req.RoomId.RawValue, readScope{keyspace: ks},
			req.SessionId, req.Proof, req.OwnerAttestation, func(tx store.Tx) error { return read(tx) })
	} else {
		err = s.view(ctx, read)
	}
	if err != nil {
		return nil, storeStatus(err)
	}
	return bounded(resp)
}

func (s *Service) getLocker(tx store.ReadTx, req *roomv1.GetLockerRequest) (*roomv1.GetLockerResponse, error) {
	locks := newLockView(tx, nil, req.RoomId.RawValue)
	key := store.LockerKey{Keyspace: req.LockerId.GetKeyspace().GetValue(), ID: req.LockerId.RawValue}
	rows, err := tx.GetLockers(anonymous, store.RoomID(req.RoomId.RawValue), []store.LockerKey{key})
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		state, err := locks.effectiveState(key.Keyspace, key.ID)
		if err != nil {
			return nil, err
		}
		return &roomv1.GetLockerResponse{Result: roomv1.GetLockerResponse_OK,
			Locker: &commonv1.IdentifiedLocker{LockerId: req.LockerId, LockState: state}}, nil
	}
	read, err := s.readStored(locks, rows[0])
	if err != nil {
		return nil, err
	}
	resp := &roomv1.GetLockerResponse{Result: roomv1.GetLockerResponse_OK, Locker: read.value}
	if !read.valid {
		resp.Result = roomv1.GetLockerResponse_INVALID_DATA
	}
	return resp, nil
}

func (s *Service) GetLockers(ctx context.Context, req *roomv1.GetLockersRequest) (*roomv1.GetLockersResponse, error) {
	invalid := len(req.LockerIds) > maxBatchItems || proto.Size(req) > maxEnvelopeBytes
	for _, id := range req.LockerIds {
		invalid = invalid || !validLockerID(id)
	}
	if invalid {
		return nil, invalidArgument("Invalid locker lookup")
	}
	if req.RoomId == nil {
		return nil, invalidArgument("Missing room identity")
	}
	if err := s.validateRead(req.RoomId); err != nil {
		return nil, err
	}
	out := &roomv1.GetLockersResponse{}
	read := func(tx store.ReadTx) error {
		out = &roomv1.GetLockersResponse{}
		locks := newLockView(tx, nil, req.RoomId.RawValue)
		total := 0
		// Each store call may retain large payloads; never fetch the rest after the reply is full.
		for start := 0; start < len(req.LockerIds); start += 4 {
			chunk := req.LockerIds[start:min(start+4, len(req.LockerIds))]
			keys := make([]store.LockerKey, len(chunk))
			for i, id := range chunk {
				keys[i] = store.LockerKey{Keyspace: id.GetKeyspace().GetValue(), ID: id.RawValue}
			}
			rows, err := tx.GetLockers(anonymous, store.RoomID(req.RoomId.RawValue), keys)
			if err != nil {
				return err
			}
			byKey := map[string]store.Locker{}
			for _, r := range rows {
				byKey[lockerKeyString(r.Key.Keyspace, r.Key.ID)] = r
			}
			for i, id := range chunk {
				var r *roomv1.GetLockerResponse
				if stored, ok := byKey[lockerKeyString(keys[i].Keyspace, keys[i].ID)]; ok {
					read, err := s.readStored(locks, stored)
					if err != nil {
						return err
					}
					r = &roomv1.GetLockerResponse{Result: roomv1.GetLockerResponse_OK, Locker: read.value}
					if !read.valid {
						r.Result = roomv1.GetLockerResponse_INVALID_DATA
					}
				} else {
					state, err := locks.effectiveState(keys[i].Keyspace, keys[i].ID)
					if err != nil {
						return err
					}
					r = &roomv1.GetLockerResponse{Result: roomv1.GetLockerResponse_OK,
						Locker: &commonv1.IdentifiedLocker{LockerId: id, LockState: state}}
				}
				total += protowire.SizeTag(1) + protowire.SizeBytes(proto.Size(r))
				if total > maxEnvelopeBytes {
					return protocolCapacityExceeded(msgEnvelope)
				}
				out.Results = append(out.Results, r)
			}
		}
		return nil
	}
	// A bulk read touching any owner-only keyspace needs the owner of its
	// scope: the single keyspace it reads, or the whole room.
	room := req.RoomId.RawValue
	var spaces []int64
	restricted := false
	for _, id := range req.LockerIds {
		ks := id.GetKeyspace().GetValue()
		spaces = append(spaces, ks)
		restricted = restricted || s.ownerOnly(room, ks)
	}
	var err error
	if restricted {
		err = s.ownerRead(ctx, signing.OpGetLockers, req, room, scopeOfKeyspaces(distinctSpaces(spaces)),
			req.SessionId, req.Proof, req.OwnerAttestation, func(tx store.Tx) error { return read(tx) })
	} else {
		err = s.view(ctx, read)
	}
	if err != nil {
		return nil, storeStatus(err)
	}
	return out, nil
}

func (s *Service) GetAllLockers(ctx context.Context, req *roomv1.GetAllLockersRequest) (*roomv1.GetAllLockersResponse, error) {
	if req.RoomId == nil {
		return nil, invalidArgument("Missing room identity")
	}
	if err := s.validateRead(req.RoomId); err != nil {
		return nil, err
	}
	if err := validateSnapshotPaging(req.PageSize, req.PageToken); err != nil {
		return nil, err
	}
	var spaces []int64
	if req.Keyspace != nil {
		spaces = []int64{req.Keyspace.Value}
	}
	room := req.RoomId.RawValue
	var out *roomv1.GetAllLockersResponse
	read := func(tx store.ReadTx, owner bool) error {
		var err error
		out, err = s.getAllLockers(tx, req, spaces, owner)
		return err
	}
	// Continuations only read; the first page stores its lease.
	plain := func(fn func(store.ReadTx) error) error {
		if len(req.PageToken) != 0 {
			return s.view(ctx, fn)
		}
		return s.inTx(ctx, func(tx store.Tx) error { return fn(tx) })
	}
	var err error
	if req.Keyspace != nil && s.ownerOnly(room, req.Keyspace.Value) {
		err = s.ownerRead(ctx, signing.OpGetAllLockers, req, room, readScope{keyspace: req.Keyspace.Value},
			req.SessionId, req.Proof, req.OwnerAttestation, func(tx store.Tx) error { return read(tx, true) })
	} else if req.Keyspace == nil {
		err = s.optionalOwnerRead(ctx, signing.OpGetAllLockers, req, room, req.SessionId, req.Proof, req.OwnerAttestation, plain, read)
	} else {
		err = plain(func(tx store.ReadTx) error { return read(tx, false) })
	}
	if err != nil {
		return nil, storeStatus(err)
	}
	return out, nil
}

// getAllLockers serves one GetAllLockers page. owner selects the owner view
// (nothing hidden, owner-bound continuation pages). The first page needs a
// read-write tx.
func (s *Service) getAllLockers(tx store.ReadTx, req *roomv1.GetAllLockersRequest, spaces []int64, owner bool) (*roomv1.GetAllLockersResponse, error) {
	room := req.RoomId.RawValue
	now := s.now()
	op := snapshotOp(snapshotGetAll, owner)
	if len(req.PageToken) != 0 {
		return s.snapshotNext(tx, op, room, nil, spaces, req.PageSize, req.PageToken, 0, now)
	}
	wtx, ok := tx.(store.Tx)
	if !ok {
		return nil, errors.New("room: snapshot capture needs a read-write transaction")
	}
	locks := newLockView(tx, nil, room)
	reads, err := s.captureSnapshot(tx, locks, anonymous, room, spaces, s.hideFor(room, owner))
	if err != nil {
		return nil, err
	}
	for _, r := range reads {
		if !r.valid {
			return &roomv1.GetAllLockersResponse{Result: roomv1.GetAllLockersResponse_INVALID_DATA,
				Lockers: []*commonv1.IdentifiedLocker{r.value}}, nil
		}
	}
	seq, err := tx.RoomSeq(store.RoomID(room))
	if err != nil {
		return nil, err
	}
	values := make([]*commonv1.IdentifiedLocker, len(reads))
	for i, r := range reads {
		values[i] = r.value
	}
	return s.snapshotCreate(wtx, op, room, nil, spaces, req.PageSize, int64(seq), values, 0, now)
}

func (s *Service) GetWriteOutcome(ctx context.Context, req *roomv1.GetWriteOutcomeRequest) (*roomv1.GetWriteOutcomeResponse, error) {
	if req.RoomId == nil || !validRoom(req.RoomId) || len(req.WriteRequestId) < 16 || len(req.WriteRequestId) > 64 {
		return &roomv1.GetWriteOutcomeResponse{Result: roomv1.GetWriteOutcomeResponse_INVALID}, nil
	}
	if err := s.validateRead(req.RoomId); err != nil {
		return nil, err
	}
	var out *roomv1.GetWriteOutcomeResponse
	err := s.view(ctx, func(tx store.ReadTx) error {
		o, err := tx.GetWriteOutcome(store.RoomID(req.RoomId.RawValue), store.OpID(req.WriteRequestId))
		if err != nil {
			return err
		}
		if o == nil {
			out = &roomv1.GetWriteOutcomeResponse{Result: roomv1.GetWriteOutcomeResponse_NOT_FOUND}
			return nil
		}
		resp := &roomv1.PostLockerChangesResponse{}
		if err := proto.Unmarshal(o.Outcome, resp); err != nil {
			return dataLoss("Invalid write outcome")
		}
		work, err := tx.GetWork(store.KindAgent, agentWorkID(req.RoomId.RawValue, req.WriteRequestId))
		if err != nil {
			return err
		}
		versions := resp.SourceVersions
		if len(versions) == 0 {
			for _, c := range resp.Changes {
				versions = append(versions, &roomv1.WriteSourceVersion{Version: c.Version})
			}
		}
		out = &roomv1.GetWriteOutcomeResponse{Outcome: &roomv1.WriteOutcome{RoomId: req.RoomId,
			WriteRequestId: req.WriteRequestId, SourceVersions: versions, AgentState: agentStateOf(resp, work)}}
		return nil
	})
	if err != nil {
		return nil, storeStatus(err)
	}
	return out, nil
}

// agentStateOf derives WriteOutcome.AgentState from the stored outcome and its
// agent journal row (Kotlin agentState / historical receipt fallback).
func agentStateOf(resp *roomv1.PostLockerChangesResponse, work *store.WorkItem) roomv1.WriteOutcome_AgentState {
	if resp.AgentPending && work != nil {
		switch work.State {
		case store.WorkPending:
			return roomv1.WriteOutcome_PENDING
		case store.WorkLeased:
			return roomv1.WriteOutcome_RUNNING
		}
	}
	switch {
	case resp.AgentPending || resp.AgentIndeterminate:
		return roomv1.WriteOutcome_INDETERMINATE
	case resp.AgentFailed:
		return roomv1.WriteOutcome_FAILED
	}
	return roomv1.WriteOutcome_APPLIED
}
