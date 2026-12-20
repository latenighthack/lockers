package room

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	storagev2 "github.com/latenighthack/lockers/go/gen/storage/v2"
	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/store"
)

// ---------- LockerAgentRegistry seam ----------

// LockerWrite is one derived locker an agent asks the room to write.
type LockerWrite struct {
	LockerID *commonv1.LockerId
	Locker   *commonv1.Locker
}

// AgentRegistry is LockerAgentRegistry: trusted server logic invoked for every
// committed locker change. Its derived writes are persisted and delivered like
// client writes. A plain registry may have external effects, so a failure
// after it ran is reported as INDETERMINATE and never retried.
type AgentRegistry interface {
	ProcessPayload(ctx context.Context, room *commonv1.RoomId, id *commonv1.LockerId, locker *commonv1.Locker) ([]LockerWrite, error)
}

// IdempotentAgentRegistry is the explicit recovery contract: repeated calls with
// the same effect key and inputs converge to the same effect and writes, so
// failed executions are retried. AgentVersion (≤128 UTF-8 bytes, non-empty)
// changes whenever that interpretation changes.
type IdempotentAgentRegistry interface {
	AgentRegistry
	AgentVersion() string
	ProcessPayloadWithEffect(ctx context.Context, effectKey []byte, room *commonv1.RoomId, id *commonv1.LockerId, locker *commonv1.Locker) ([]LockerWrite, error)
}

// Prepared is a transactional agent's result. Commit runs inside the room's
// write transaction, so the agent's own state commits or rolls back with the
// source write and the derived lockers.
type Prepared struct {
	Writes []LockerWrite
	Commit func(ctx context.Context, tx store.Tx) error
}

// TransactionalAgentRegistry agents prepare without external effect; the room
// may call Prepare before the source write is accepted, discard the result or
// call it again.
type TransactionalAgentRegistry interface {
	AgentRegistry
	Prepare(ctx context.Context, room *commonv1.RoomId, id *commonv1.LockerId, locker *commonv1.Locker) (Prepared, error)
}

type noAgents struct{}

func (noAgents) AgentVersion() string { return "lockers.none/v1" }
func (noAgents) ProcessPayload(context.Context, *commonv1.RoomId, *commonv1.LockerId, *commonv1.Locker) ([]LockerWrite, error) {
	return nil, nil
}
func (noAgents) ProcessPayloadWithEffect(context.Context, []byte, *commonv1.RoomId, *commonv1.LockerId, *commonv1.Locker) ([]LockerWrite, error) {
	return nil, nil
}

// NoAgents is LockerAgentRegistry.None: no derived writes (the safe default).
var NoAgents AgentRegistry = noAgents{}

// Opaque keyspaces the example agent reacts to and writes.
const (
	LobbyKeyspace int64 = 31
	GameKeyspace  int64 = 30
)

// ExampleLockerAgent ports the Kotlin ExampleLockerAgent: a change in the LOBBY
// keyspace derives a GAME-keyspace locker with the same id mirroring the open
// payload.
type ExampleLockerAgent struct{}

func (ExampleLockerAgent) ProcessPayload(_ context.Context, _ *commonv1.RoomId, id *commonv1.LockerId, locker *commonv1.Locker) ([]LockerWrite, error) {
	if id.GetKeyspace() == nil || id.GetKeyspace().GetValue() != LobbyKeyspace {
		return nil, nil
	}
	payload := locker.GetOpen().GetEncodedPayload()
	if payload == nil {
		payload = []byte{}
	}
	return []LockerWrite{{
		LockerID: &commonv1.LockerId{RawValue: id.RawValue, Keyspace: &commonv1.LockerKeyspace{Value: GameKeyspace}},
		Locker:   &commonv1.Locker{Open: &commonv1.Locker_OpenLocker{EncodedPayload: payload}},
	}}, nil
}

const transactionalAgentVersion = "lockers.transactional/v1"

func (s *Service) agentVersion() string {
	switch a := s.agents.(type) {
	case IdempotentAgentRegistry:
		return a.AgentVersion()
	case TransactionalAgentRegistry:
		return transactionalAgentVersion
	}
	return ""
}

// agentOutputError is AgentOutputRejected: never retried.
type agentOutputError struct{ msg string }

func (e agentOutputError) Error() string { return e.msg }

func errAgentOutput(msg string) error { return agentOutputError{msg} }

// agentWorkID is the journal identity of (room, write request).
func agentWorkID(room, op []byte) store.WorkID {
	h := sha256.New()
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(room)))
	h.Write([]byte("lockers/agent-work\x00"))
	h.Write(n[:])
	h.Write(room)
	h.Write(op)
	return h.Sum(nil)
}

func effectKeyOf(room, op []byte) []byte {
	h := sha256.New()
	h.Write([]byte("lockers/agent-effect\x00"))
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(room)))
	h.Write(n[:])
	h.Write(room)
	h.Write(op)
	return h.Sum(nil)
}

// validateOutputs is processAgent's output freeze and validation.
func (s *Service) validateOutputs(outputs []LockerWrite) error {
	if len(outputs) > 64 {
		return errAgentOutput("Agent output limit exceeded")
	}
	var total int64
	limit := int64(min(maxEnvelopeBytes, s.cfg.MaxLockerPayloadBytes))
	for _, o := range outputs {
		if !validLockerID(o.LockerID) {
			return errAgentOutput("Invalid derived locker")
		}
		total += int64(proto.Size(o.Locker))
		if total > limit {
			return errAgentOutput("Agent output limit exceeded")
		}
		if !envelopeSupported(o.Locker) {
			return errAgentOutput("Unsupported derived locker envelope")
		}
	}
	return nil
}

// collectDerived appends validated outputs as stored derived writes.
func (s *Service) collectDerived(writes []*storagev2.ServerAgentDerivedWrite, outputs []LockerWrite) ([]*storagev2.ServerAgentDerivedWrite, error) {
	if err := s.validateOutputs(outputs); err != nil {
		return nil, err
	}
	limit := int64(min(maxEnvelopeBytes, s.cfg.MaxLockerPayloadBytes))
	for _, o := range outputs {
		encoded, err := deterministic.Marshal(o.Locker)
		if err != nil || !wireValid(encoded) {
			return nil, errAgentOutput("Invalid derived locker")
		}
		writes = append(writes, &storagev2.ServerAgentDerivedWrite{LockerId: o.LockerID.RawValue,
			Keyspace: o.LockerID.GetKeyspace().GetValue(), EncodedLocker: encoded})
		var total int64
		for _, w := range writes {
			total += int64(len(w.EncodedLocker))
		}
		if len(writes) > 64 || total > limit {
			return nil, errAgentOutput("Agent output limit exceeded")
		}
	}
	return writes, nil
}

// inlineResult is a transactional agent's preparation for every change.
type inlineResult struct {
	writes  []*storagev2.ServerAgentDerivedWrite
	commits []func(context.Context, store.Tx) error
}

func (s *Service) prepareAll(ctx context.Context, agent TransactionalAgentRegistry, room *commonv1.RoomId,
	changes []*roomv1.PostLockerChangeRequest) (*inlineResult, error) {
	out := &inlineResult{}
	for _, c := range changes {
		prepared, err := agent.Prepare(ctx, room, c.LockerId, c.Locker)
		if err != nil {
			return nil, err
		}
		if out.writes, err = s.collectDerived(out.writes, prepared.Writes); err != nil {
			return nil, err
		}
		if prepared.Commit != nil {
			out.commits = append(out.commits, prepared.Commit)
		}
	}
	return out, nil
}

// inlinePrep is a transactional agent's preparation as the commit finds it.
type inlinePrep struct {
	s       *Service
	result  *inlineResult
	running chan inlineDone
	failed  bool
	cancelF context.CancelFunc
}

type inlineDone struct {
	result *inlineResult
	err    error
}

func (p *inlinePrep) ready() *inlineResult {
	if p == nil {
		return nil
	}
	return p.result
}

func (p *inlinePrep) deferred() bool { return p != nil && (p.running != nil || p.failed) }

func (p *inlinePrep) cancel() {
	if p != nil && p.cancelF != nil {
		p.cancelF()
	}
}

// handOff keeps a slow preparation running after the reply; its result is used
// when the journaled item becomes due, so the agent is never asked again while
// it is still working.
func (p *inlinePrep) handOff(id store.WorkID, deferred bool) {
	if p == nil {
		return
	}
	if p.running == nil || !deferred {
		p.cancel()
		return
	}
	go func() {
		done := <-p.running
		p.cancel()
		if done.err == nil {
			p.s.lateMu.Lock()
			p.s.late[string(id)] = done.result
			p.s.lateMu.Unlock()
		}
	}()
}

// prepareInline is RoomServiceImpl.prepareInline. Nil hands the write to the
// journaled path.
func (s *Service) prepareInline(ctx context.Context, req *roomv1.PostLockerChangesRequest) *inlinePrep {
	agent, ok := s.agents.(TransactionalAgentRegistry)
	if !ok || req.InitialLock != nil {
		return nil
	}
	for _, c := range req.Changes {
		if c.Ratchet != nil {
			return nil
		}
	}
	var exists bool
	if err := s.view(ctx, func(tx store.ReadTx) error {
		o, err := tx.GetWriteOutcome(store.RoomID(req.RoomId.RawValue), store.OpID(req.WriteRequestId))
		exists = o != nil
		return err
	}); err != nil || exists {
		return nil
	}
	// Preparation outlives the request that started it.
	jobCtx, cancel := context.WithTimeout(context.Background(), s.cfg.AgentTimeout)
	done := make(chan inlineDone, 1)
	room := proto.Clone(req.RoomId).(*commonv1.RoomId)
	changes := make([]*roomv1.PostLockerChangeRequest, len(req.Changes))
	for i, c := range req.Changes {
		changes[i] = proto.Clone(c).(*roomv1.PostLockerChangeRequest)
	}
	go func() {
		r, err := s.prepareAll(jobCtx, agent, room, changes)
		done <- inlineDone{r, err}
	}()
	p := &inlinePrep{s: s, cancelF: cancel}
	timer := time.NewTimer(min(s.cfg.InlineWait, s.cfg.AgentTimeout))
	defer timer.Stop()
	select {
	case d := <-done:
		cancel()
		if d.err != nil {
			p.failed = true
		} else {
			p.result = d.result
		}
	case <-timer.C:
		p.running = done
	case <-ctx.Done():
		cancel()
		return nil
	}
	return p
}

// agentWorkActive reports whether any agent work is queued in the partition; a
// prepared result applies inline only when none is, so derived writes keep the
// journal's order.
func (s *Service) agentWorkActive(tx store.ReadTx, partition string) (bool, error) {
	_, ok, err := tx.NextDue(partition, []string{store.KindAgent})
	return ok, err
}

func (s *Service) journalSpec(req *roomv1.PostLockerChangesRequest, pending *roomv1.PostLockerChangesResponse, partition string,
	notBefore store.UnixMillis) (store.WorkSpec, error) {
	normalized := proto.Clone(req).(*roomv1.PostLockerChangesRequest)
	for _, c := range normalized.Changes {
		c.RoomId = normalized.RoomId
	}
	encodedRequest, err := deterministic.Marshal(normalized)
	if err != nil {
		return store.WorkSpec{}, err
	}
	encodedOutcome, err := deterministic.Marshal(pending)
	if err != nil {
		return store.WorkSpec{}, err
	}
	room, op := req.RoomId.RawValue, req.WriteRequestId
	id := agentWorkID(room, op)
	payload, err := deterministic.Marshal(&storagev2.ServerAgentWork{Key: id, RoomId: room, WriteRequestId: op,
		EncodedRequest: encodedRequest, EncodedOutcome: encodedOutcome, AgentVersion: s.agentVersion(),
		EffectKey: effectKeyOf(room, op), CreatedAt: int64(s.now())})
	if err != nil {
		return store.WorkSpec{}, err
	}
	return store.WorkSpec{Kind: store.KindAgent, ID: id, Partition: partition, Room: store.RoomID(room), Payload: payload,
		Cause: "agent", NotBefore: notBefore}, nil
}

// ---------- completion signals ----------

type signals struct {
	mu sync.Mutex
	m  map[string]*signal
}

type signal struct {
	ch   chan struct{}
	refs int
}

type watcher struct {
	s   *signals
	key string
	ch  chan struct{}
}

func newSignals() *signals { return &signals{m: map[string]*signal{}} }

func signalKey(room, op []byte) string { return string(agentWorkID(room, op)) }

func (s *signals) watch(room, op []byte) *watcher {
	key := signalKey(room, op)
	s.mu.Lock()
	defer s.mu.Unlock()
	sg := s.m[key]
	if sg == nil {
		sg = &signal{ch: make(chan struct{})}
		s.m[key] = sg
	}
	sg.refs++
	return &watcher{s: s, key: key, ch: sg.ch}
}

func (w *watcher) rewatch() {
	w.s.mu.Lock()
	defer w.s.mu.Unlock()
	sg := w.s.m[w.key]
	if sg == nil {
		sg = &signal{ch: make(chan struct{}), refs: 1}
		w.s.m[w.key] = sg
	} else if sg.ch != w.ch {
		sg.refs++
	}
	w.ch = sg.ch
}

func (w *watcher) cancel() {
	w.s.mu.Lock()
	defer w.s.mu.Unlock()
	if sg := w.s.m[w.key]; sg != nil && sg.ch == w.ch {
		if sg.refs--; sg.refs <= 0 {
			delete(w.s.m, w.key)
		}
	}
}

func (s *signals) changed(room, op []byte) {
	key := signalKey(room, op)
	s.mu.Lock()
	defer s.mu.Unlock()
	if sg := s.m[key]; sg != nil {
		close(sg.ch)
		delete(s.m, key)
	}
}

// awaitAgentOutcome waits for a completion notice, then reads once; a missed
// notice costs only the wait.
func (s *Service) awaitAgentOutcome(ctx context.Context, room, op []byte, w *watcher) *roomv1.PostLockerChangesResponse {
	deadline := time.NewTimer(s.cfg.InlineWait)
	defer deadline.Stop()
	for {
		signalled := true
		select {
		case <-w.ch:
		case <-deadline.C:
			signalled = false
		case <-ctx.Done():
			return nil
		}
		w.rewatch()
		var resp *roomv1.PostLockerChangesResponse
		_ = s.view(ctx, func(tx store.ReadTx) error {
			o, err := tx.GetWriteOutcome(store.RoomID(room), store.OpID(op))
			if err != nil || o == nil {
				return err
			}
			r := &roomv1.PostLockerChangesResponse{}
			if proto.Unmarshal(o.Outcome, r) == nil && !r.AgentPending {
				resp = r
			}
			return nil
		})
		if resp != nil || !signalled {
			return resp
		}
	}
}

// ---------- journaled execution (sched.WorkDrainer) ----------

type agentWorker struct {
	w *sched.Worker
}

func newAgentWorker(s *Service) *agentWorker {
	drainer := &sched.WorkDrainer{Store: s.st, Clock: sched.SystemClock{}, Kinds: []string{store.KindAgent},
		Owner: "lockers.room.agent", LeaseFor: s.cfg.AgentWorkLease, Handle: s.handleAgentClaimLeased,
		Fence: s.cfg.PartitionFence, OnOwnerLost: s.cfg.OnOwnerLost}
	return &agentWorker{w: sched.New(sched.Config{Clock: sched.SystemClock{}, Drainer: drainer,
		AutoAssign: s.cfg.PartitionFence == nil, Budget: 16})}
}

// handleAgentClaimLeased runs handleAgentClaim while renewing the claim's
// lease every AgentWorkLease/3 (only while this execution runs), so the
// lease can be short without a slow agent losing it. A lost lease (a new
// owner voided it) cancels the execution; its settle then fails with
// ErrLeaseLost and the new owner's run is the one that counts.
func (s *Service) handleAgentClaimLeased(ctx context.Context, c store.Claim) sched.Outcome {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		lease := s.cfg.AgentWorkLease
		t := time.NewTicker(lease / 3)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ctx.Done():
				return
			case <-t.C:
			}
			now := s.now()
			err := s.inTx(ctx, func(tx store.Tx) error { return tx.RenewWork(c, now, lease.Milliseconds()) })
			if errors.Is(err, store.ErrLeaseLost) {
				cancel()
				return
			}
		}
	}()
	defer func() { close(stop); wg.Wait() }()
	return s.handleAgentClaim(ctx, c)
}

func (a *agentWorker) start(ctx context.Context) {
	a.w.Start(ctx)
	// Startup recovery: drain durable agent work of the local partition once.
	a.w.Assign(LocalPartition)
}

func (a *agentWorker) stop() { a.w.Stop() }

// AgentSched exposes the agent worker (nil when no agent is installed or the
// service is stopped) for stats and quiescence barriers.
func (s *Service) AgentSched() *sched.Worker {
	if a := s.currentWorker(); a != nil {
		return a.w
	}
	return nil
}

func (s *Service) currentWorker() *agentWorker {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.worker
}

// noteAgentPartition wakes the agent worker for a partition that just committed
// journal work.
func (s *Service) noteAgentPartition(partition string) {
	if w := s.currentWorker(); w != nil {
		w.w.Wake(partition)
	}
}

const transactionalAgentAttempts = 2

// handleAgentClaim executes one journaled agent item. It applies the derived
// result in one room transaction that also rewrites the stored outcome, so a
// re-execution after a crash finds the outcome settled and completes.
func (s *Service) handleAgentClaim(ctx context.Context, c store.Claim) sched.Outcome {
	work := &storagev2.ServerAgentWork{}
	if err := proto.Unmarshal(c.Item.Payload, work); err != nil {
		return sched.Outcome{Action: sched.Park, Reason: "Undecodable agent work"}
	}
	room, op := work.RoomId, work.WriteRequestId
	defer s.signals.changed(room, op)
	pending, err := s.pendingOutcome(ctx, room, op)
	if err != nil {
		return sched.Outcome{Action: sched.Retry, At: time.Now().Add(time.Second), Reason: "Outcome read failed"}
	}
	if pending == nil {
		return sched.Outcome{Action: sched.Complete}
	}
	writes, commits, err := s.executeAgent(ctx, c, work)
	if err == nil {
		err = s.applyAgentResult(ctx, room, op, pending, writes, commits)
		if isOwnershipLoss(err) {
			s.owners.Invalidate(room)
			return sched.Outcome{Action: sched.Abandon}
		}
	}
	if err == nil {
		return sched.Outcome{Action: sched.Complete}
	}
	var rejected agentOutputError
	outputRejected := errors.As(err, &rejected)
	limit := int32(s.cfg.AgentMaxAttempts)
	_, transactional := s.agents.(TransactionalAgentRegistry)
	if transactional {
		limit = min(limit, transactionalAgentAttempts)
	}
	if work.AgentVersion != "" && !outputRejected && c.Item.Attempts < limit {
		delay := time.Duration(c.Item.Attempts) * time.Second
		if transactional {
			delay = s.cfg.AgentTimeout
		}
		return sched.Outcome{Action: sched.Retry, At: time.Now().Add(delay), Reason: "Agent execution failed"}
	}
	// An arbitrary extension can throw after a non-idempotent external effect.
	final := proto.Clone(pending).(*roomv1.PostLockerChangesResponse)
	final.AgentPending = false
	if work.AgentVersion == "" {
		final.AgentIndeterminate = true
	} else {
		final.AgentFailed = true
	}
	if err := s.replaceOutcome(ctx, room, op, final); err != nil && !isOwnershipLoss(err) {
		return sched.Outcome{Action: sched.Retry, At: time.Now().Add(time.Second), Reason: "Outcome update failed"}
	} else if err != nil {
		return sched.Outcome{Action: sched.Abandon}
	}
	return sched.Outcome{Action: sched.Complete}
}

// pendingOutcome returns the stored outcome while its agent work is pending.
func (s *Service) pendingOutcome(ctx context.Context, room, op []byte) (*roomv1.PostLockerChangesResponse, error) {
	var out *roomv1.PostLockerChangesResponse
	err := s.view(ctx, func(tx store.ReadTx) error {
		o, err := tx.GetWriteOutcome(store.RoomID(room), store.OpID(op))
		if err != nil || o == nil {
			return err
		}
		r := &roomv1.PostLockerChangesResponse{}
		if err := proto.Unmarshal(o.Outcome, r); err != nil {
			return err
		}
		if r.AgentPending {
			out = r
		}
		return nil
	})
	return out, err
}

func (s *Service) executeAgent(ctx context.Context, c store.Claim, work *storagev2.ServerAgentWork) (
	[]*storagev2.ServerAgentDerivedWrite, []func(context.Context, store.Tx) error, error) {
	s.lateMu.Lock()
	late := s.late[string(c.Item.ID)]
	delete(s.late, string(c.Item.ID))
	s.lateMu.Unlock()
	if late != nil {
		return late.writes, late.commits, nil
	}
	req := &roomv1.PostLockerChangesRequest{}
	if err := proto.Unmarshal(work.EncodedRequest, req); err != nil {
		return nil, nil, errAgentOutput("Undecodable agent request")
	}
	actx, cancel := context.WithTimeout(ctx, s.cfg.AgentTimeout)
	defer cancel()
	if agent, ok := s.agents.(TransactionalAgentRegistry); ok {
		r, err := s.prepareAll(actx, agent, req.RoomId, req.Changes)
		if err != nil {
			return nil, nil, err
		}
		return r.writes, r.commits, nil
	}
	var writes []*storagev2.ServerAgentDerivedWrite
	for i, change := range req.Changes {
		var outputs []LockerWrite
		var err error
		if agent, ok := s.agents.(IdempotentAgentRegistry); ok {
			var idx [4]byte
			binary.BigEndian.PutUint32(idx[:], uint32(i))
			effect := sha256.Sum256(append(append([]byte{}, work.EffectKey...), idx[:]...))
			outputs, err = agent.ProcessPayloadWithEffect(actx, effect[:], req.RoomId, change.LockerId, change.Locker)
		} else {
			outputs, err = s.agents.ProcessPayload(actx, req.RoomId, change.LockerId, change.Locker)
		}
		if err != nil {
			return nil, nil, err
		}
		if writes, err = s.collectDerived(writes, outputs); err != nil {
			return nil, nil, err
		}
	}
	return writes, nil, nil
}

// applyAgentResult commits derived lockers, their events, the agent's own state
// and the settled outcome in one room transaction.
func (s *Service) applyAgentResult(ctx context.Context, room, op []byte, pending *roomv1.PostLockerChangesResponse,
	derived []*storagev2.ServerAgentDerivedWrite, commits []func(context.Context, store.Tx) error) error {
	p, err := s.placement(ctx, 0, room)
	if err != nil {
		return err
	}
	if !p.Local {
		return &store.OwnerError{Err: store.ErrNotOwner}
	}
	now := s.now()
	roomID := &commonv1.RoomId{RawValue: room}
	err = s.inTx(ctx, func(tx store.Tx) error {
		o, err := tx.GetWriteOutcome(store.RoomID(room), store.OpID(op))
		if err != nil || o == nil {
			return err
		}
		current := &roomv1.PostLockerChangesResponse{}
		if err := proto.Unmarshal(o.Outcome, current); err != nil || !current.AgentPending {
			return err // already settled by an earlier execution
		}
		keys := make([]store.LockerKey, 0, len(derived))
		for _, d := range derived {
			keys = append(keys, store.LockerKey{Keyspace: d.Keyspace, ID: d.LockerId})
		}
		rows, err := tx.GetLockers(store.SystemActor, store.RoomID(room), dedupeKeys(keys))
		if err != nil {
			return err
		}
		stored := map[string]*store.Locker{}
		for i := range rows {
			stored[lockerKeyString(rows[i].Key.Keyspace, rows[i].Key.ID)] = &rows[i]
		}
		_, writes, err := stageDerived(roomID, derived, nil, stored)
		if err != nil {
			return err
		}
		base := store.CommitBatch{Room: store.RoomID(room), Partition: p.Partition, Fence: p.Fence, Actor: store.SystemActor, Now: now}
		if len(writes) > 0 {
			if _, err := commitGroups(tx, base, writes); err != nil {
				return err
			}
		}
		for _, commit := range commits {
			if err := commit(ctx, tx); err != nil {
				return err
			}
		}
		final := proto.Clone(pending).(*roomv1.PostLockerChangesResponse)
		final.AgentPending, final.AgentFailed, final.AgentIndeterminate = false, false, false
		encoded, err := deterministic.Marshal(final)
		if err != nil {
			return err
		}
		return tx.ReplaceWriteOutcome(store.RoomID(room), store.OpID(op), p.Fence, encoded, now)
	})
	if err == nil && len(derived) > 0 {
		s.wake(p.Partition)
	}
	return err
}

func (s *Service) replaceOutcome(ctx context.Context, room, op []byte, resp *roomv1.PostLockerChangesResponse) error {
	p, err := s.placement(ctx, 0, room)
	if err != nil {
		return err
	}
	if !p.Local {
		return &store.OwnerError{Err: store.ErrNotOwner}
	}
	encoded, err := deterministic.Marshal(resp)
	if err != nil {
		return err
	}
	now := s.now()
	return s.inTx(ctx, func(tx store.Tx) error {
		return tx.ReplaceWriteOutcome(store.RoomID(room), store.OpID(op), p.Fence, encoded, now)
	})
}

// AssignAgentPartitions hands acquired ownership partitions to the agent
// worker, which recovers their journaled agent work once (cluster handoff).
func (s *Service) AssignAgentPartitions(partitions ...string) {
	if w := s.currentWorker(); w != nil {
		w.w.Assign(partitions...)
	}
}

// QuiesceAgentPartition waits, bounded by ctx, until partition's in-flight
// agent drain returned (graceful handoff, after ReleaseAgentPartitions).
func (s *Service) QuiesceAgentPartition(ctx context.Context, partition string) {
	if w := s.currentWorker(); w != nil {
		_ = w.w.Quiesce(ctx, partition)
	}
}

// ReleaseAgentPartitions stops agent work on partitions this node no longer
// owns.
func (s *Service) ReleaseAgentPartitions(partitions ...string) {
	if w := s.currentWorker(); w != nil {
		w.w.Release(partitions...)
	}
}
