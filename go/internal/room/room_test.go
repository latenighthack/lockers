package room

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/memstore"
)

var (
	testRoom = &commonv1.RoomId{RawValue: []byte{1}}
	testID   = &commonv1.LockerId{RawValue: []byte{2}, Keyspace: &commonv1.LockerKeyspace{Value: 0}}
)

type harness struct {
	t   *testing.T
	st  *memstore.Store
	svc *Service

	mu    sync.Mutex
	wakes []string
}

func newHarness(t *testing.T, mutate func(*Config)) *harness {
	t.Helper()
	h := &harness{t: t, st: memstore.New(store.DefaultConfig())}
	cfg := Config{RoomWritesPerSecond: -1, Wake: func(p string) {
		h.mu.Lock()
		h.wakes = append(h.wakes, p)
		h.mu.Unlock()
	}}
	if mutate != nil {
		mutate(&cfg)
	}
	h.svc = New(cfg)
	if err := h.svc.Start(context.Background(), h.st); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.svc.Stop)
	return h
}

func body(n byte) *commonv1.Locker {
	return &commonv1.Locker{Open: &commonv1.Locker_OpenLocker{EncodedPayload: []byte{n}}}
}

func write(parent int64, n byte) *roomv1.PostLockerChangeRequest {
	return &roomv1.PostLockerChangeRequest{RoomId: testRoom, LockerId: testID, ParentVersion: parent, Locker: body(n)}
}

func reqID(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }

func code(err error) codes.Code { return status.Code(err) }

func (h *harness) pendingWork(kind string) []store.WorkItem {
	h.t.Helper()
	var out []store.WorkItem
	err := h.st.InTx(context.Background(), func(tx store.Tx) error {
		claims, err := tx.ClaimDue(store.ClaimRequest{Partition: LocalPartition, Kinds: []string{kind}, Owner: "test",
			Now: store.UnixMillis(time.Now().Add(time.Hour).UnixMilli()), LeaseFor: 1000, MaxLanes: 64, PerLane: 64})
		for _, c := range claims {
			out = append(out, c.Item)
		}
		if err == nil {
			err = errRollback
		}
		return err
	})
	if err != errRollback {
		h.t.Fatal(err)
	}
	return out
}

var errRollback = status.Error(codes.Aborted, "rollback")

func (h *harness) seq() store.RoomSeq {
	var seq store.RoomSeq
	if err := h.st.View(context.Background(), func(tx store.ReadTx) error {
		var err error
		seq, err = tx.RoomSeq(store.RoomID(testRoom.RawValue))
		return err
	}); err != nil {
		h.t.Fatal(err)
	}
	return seq
}

func TestCapabilities(t *testing.T) {
	svc := New(Config{DisableDeliveryOutbox: true, MaxLockerPayloadBytes: 16 << 20})
	caps, _ := svc.Capabilities(context.Background(), &roomv1.CapabilitiesRequest{})
	if caps.PostLockerChanges || caps.SubscribeAndSnapshot || caps.WriteReceipts || caps.MaxBatchBytes != 8<<20 || caps.MaxBatchItems != 64 {
		t.Fatalf("caps %v", caps)
	}
	// Before Start every storage RPC is UNAVAILABLE.
	if _, err := svc.GetLocker(context.Background(), &roomv1.GetLockerRequest{RoomId: testRoom, LockerId: testID}); code(err) != codes.Unavailable {
		t.Fatalf("unstarted: %v", err)
	}
}

func TestWriteReadAndDeliveryWork(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	resp, err := h.svc.PostLockerChange(ctx, write(0, 42))
	if err != nil || resp.Result != roomv1.PostLockerChangeResponse_OK || resp.Version != 1 {
		t.Fatalf("post: %v %v", resp, err)
	}
	got, err := h.svc.GetLocker(ctx, &roomv1.GetLockerRequest{RoomId: testRoom, LockerId: testID})
	if err != nil || got.Locker.Version != 1 || !bytes.Equal(got.Locker.Locker.GetOpen().EncodedPayload, []byte{42}) {
		t.Fatalf("get: %v %v", got, err)
	}
	// Missing lockers read as version 0.
	missing, err := h.svc.GetLocker(ctx, &roomv1.GetLockerRequest{RoomId: testRoom, LockerId: &commonv1.LockerId{RawValue: []byte{9}}})
	if err != nil || missing.Result != roomv1.GetLockerResponse_OK || missing.Locker.Version != 0 {
		t.Fatalf("missing: %v %v", missing, err)
	}
	// The commit enqueued exactly one delivery item whose payload is the event
	// without room_sequence, and woke the local partition.
	work := h.pendingWork(store.KindDelivery)
	if len(work) != 1 {
		t.Fatalf("delivery work = %d", len(work))
	}
	ev := &commonv1.Event{}
	if err := proto.Unmarshal(work[0].Payload, ev); err != nil {
		t.Fatal(err)
	}
	if ev.RoomSequence != 0 || ev.Locker.Version != 1 || !proto.Equal(ev.RoomId, testRoom) || !bytes.Equal(ev.EventId.GetRawValue(), work[0].ID) {
		t.Fatalf("event %v", ev)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.wakes) == 0 || h.wakes[0] != LocalPartition {
		t.Fatalf("wakes %v", h.wakes)
	}
}

func TestBatchValidation(t *testing.T) {
	alias := &commonv1.LockerId{RawValue: []byte{2}}
	many := make([]*roomv1.PostLockerChangeRequest, 65)
	for i := range many {
		many[i] = &roomv1.PostLockerChangeRequest{LockerId: &commonv1.LockerId{RawValue: []byte{byte(i + 1)}}, Locker: body(1)}
	}
	cases := []struct {
		name string
		req  *roomv1.PostLockerChangesRequest
	}{
		{"no room", &roomv1.PostLockerChangesRequest{WriteRequestId: reqID(1), Changes: []*roomv1.PostLockerChangeRequest{write(0, 1)}}},
		{"empty", &roomv1.PostLockerChangesRequest{RoomId: testRoom, WriteRequestId: reqID(1)}},
		{"too many", &roomv1.PostLockerChangesRequest{RoomId: testRoom, WriteRequestId: reqID(1), Changes: many}},
		{"short id", &roomv1.PostLockerChangesRequest{RoomId: testRoom, WriteRequestId: make([]byte, 15), Changes: []*roomv1.PostLockerChangeRequest{write(0, 1)}}},
		// CanonicalBatchRegressionTest: keyspace aliases cannot target the same locker twice.
		{"keyspace alias", &roomv1.PostLockerChangesRequest{RoomId: testRoom, WriteRequestId: reqID(9), Changes: []*roomv1.PostLockerChangeRequest{
			{RoomId: testRoom, LockerId: alias, Locker: body(1)}, {RoomId: testRoom, LockerId: testID, Locker: body(2)}}}},
		{"foreign room", &roomv1.PostLockerChangesRequest{RoomId: testRoom, WriteRequestId: reqID(1), Changes: []*roomv1.PostLockerChangeRequest{
			{RoomId: &commonv1.RoomId{RawValue: []byte{7}}, LockerId: testID, Locker: body(1)}}}},
		{"negative parent lock version", &roomv1.PostLockerChangesRequest{RoomId: testRoom, WriteRequestId: reqID(1), ParentLockVersion: -1,
			Changes: []*roomv1.PostLockerChangeRequest{write(0, 1)}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t, nil)
			resp, err := h.svc.PostLockerChanges(context.Background(), c.req)
			if err != nil || resp.Result != roomv1.PostLockerChangesResponse_INVALID {
				t.Fatalf("%v %v", resp, err)
			}
			if h.seq() != 0 || len(h.pendingWork(store.KindDelivery)) != 0 {
				t.Fatal("rejected batch must not commit")
			}
		})
	}
}

func TestBatchReplayConflictAndReuse(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	req := &roomv1.PostLockerChangesRequest{RoomId: testRoom, WriteRequestId: reqID(3), Changes: []*roomv1.PostLockerChangeRequest{
		write(0, 1), {RoomId: testRoom, LockerId: &commonv1.LockerId{RawValue: []byte{3}, Keyspace: &commonv1.LockerKeyspace{}}, Locker: body(2)}}}
	first, err := h.svc.PostLockerChanges(ctx, req)
	if err != nil || first.Result != roomv1.PostLockerChangesResponse_OK || len(first.Changes) != 2 {
		t.Fatalf("first %v %v", first, err)
	}
	seq := h.seq()
	replay, err := h.svc.PostLockerChanges(ctx, req)
	if err != nil || !proto.Equal(first, replay) || h.seq() != seq {
		t.Fatalf("replay %v %v", replay, err)
	}
	changed := proto.Clone(req).(*roomv1.PostLockerChangesRequest)
	changed.Changes[0].Locker = body(9)
	reused, err := h.svc.PostLockerChanges(ctx, changed)
	if err != nil || reused.Result != roomv1.PostLockerChangesResponse_REQUEST_ID_REUSED {
		t.Fatalf("reuse %v %v", reused, err)
	}
	// A stale parent version conflicts and changes nothing.
	stale := &roomv1.PostLockerChangesRequest{RoomId: testRoom, WriteRequestId: reqID(4), Changes: []*roomv1.PostLockerChangeRequest{write(0, 5)}}
	conflict, err := h.svc.PostLockerChanges(ctx, stale)
	if err != nil || conflict.Result != roomv1.PostLockerChangesResponse_CONFLICT || h.seq() != seq {
		t.Fatalf("conflict %v %v", conflict, err)
	}
	outcome, err := h.svc.GetWriteOutcome(ctx, &roomv1.GetWriteOutcomeRequest{RoomId: testRoom, WriteRequestId: req.WriteRequestId})
	if err != nil || outcome.Result != roomv1.GetWriteOutcomeResponse_OK || outcome.Outcome.AgentState != roomv1.WriteOutcome_APPLIED ||
		len(outcome.Outcome.SourceVersions) != 2 {
		t.Fatalf("outcome %v %v", outcome, err)
	}
	none, err := h.svc.GetWriteOutcome(ctx, &roomv1.GetWriteOutcomeRequest{RoomId: testRoom, WriteRequestId: reqID(77)})
	if err != nil || none.Result != roomv1.GetWriteOutcomeResponse_NOT_FOUND {
		t.Fatalf("none %v %v", none, err)
	}
}

// DeleteReceiptTest ports.
func TestDeleteReceipts(t *testing.T) {
	ctx := context.Background()
	t.Run("lost reply replays receipt", func(t *testing.T) {
		h := newHarness(t, nil)
		if r, _ := h.svc.PostLockerChange(ctx, write(0, 42)); r.Version != 1 {
			t.Fatalf("write %v", r)
		}
		req := &roomv1.DeleteLockerRequest{RoomId: testRoom, LockerId: testID, ParentVersion: 1, WriteRequestId: bytes.Repeat([]byte{4}, 32)}
		first, err := h.svc.DeleteLocker(ctx, req)
		if err != nil || first.Result != roomv1.DeleteLockerResponse_OK || first.Version != 2 {
			t.Fatalf("delete %v %v", first, err)
		}
		if r, _ := h.svc.PostLockerChange(ctx, write(2, 42)); r.Version != 3 {
			t.Fatalf("recreate %v", r)
		}
		seq := h.seq()
		replay, err := h.svc.DeleteLocker(ctx, req)
		if err != nil || !proto.Equal(first, replay) || h.seq() != seq {
			t.Fatalf("replay %v %v", replay, err)
		}
		cur, _ := h.svc.GetLocker(ctx, &roomv1.GetLockerRequest{RoomId: testRoom, LockerId: testID})
		if cur.Locker.Version != 3 || cur.Locker.Locker == nil {
			t.Fatalf("current %v", cur)
		}
		o, _ := h.svc.GetWriteOutcome(ctx, &roomv1.GetWriteOutcomeRequest{RoomId: testRoom, WriteRequestId: req.WriteRequestId})
		if o.Outcome.AgentState != roomv1.WriteOutcome_APPLIED || len(o.Outcome.SourceVersions) != 1 || o.Outcome.SourceVersions[0].Version != 2 {
			t.Fatalf("outcome %v", o)
		}
	})
	t.Run("reused identity rejects different packet", func(t *testing.T) {
		h := newHarness(t, nil)
		req := &roomv1.DeleteLockerRequest{RoomId: testRoom, LockerId: testID, WriteRequestId: bytes.Repeat([]byte{5}, 32)}
		if r, _ := h.svc.DeleteLocker(ctx, req); r.Result != roomv1.DeleteLockerResponse_OK {
			t.Fatalf("delete %v", r)
		}
		other := proto.Clone(req).(*roomv1.DeleteLockerRequest)
		other.ParentVersion = 1
		if r, _ := h.svc.DeleteLocker(ctx, other); r.Result != roomv1.DeleteLockerResponse_REQUEST_ID_REUSED {
			t.Fatalf("reuse %v", r)
		}
	})
	t.Run("deleting a tombstone does not advance", func(t *testing.T) {
		h := newHarness(t, nil)
		if r, _ := h.svc.DeleteLocker(ctx, &roomv1.DeleteLockerRequest{RoomId: testRoom, LockerId: testID}); r.Version != 1 {
			t.Fatalf("first %v", r)
		}
		seq := h.seq()
		second, err := h.svc.DeleteLocker(ctx, &roomv1.DeleteLockerRequest{RoomId: testRoom, LockerId: testID, ParentVersion: 1})
		if err != nil || second.Result != roomv1.DeleteLockerResponse_OK || second.Version != 1 || h.seq() != seq {
			t.Fatalf("second %v %v", second, err)
		}
	})
}

func TestSnapshotPaging(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	for i := byte(1); i <= 5; i++ {
		id := &commonv1.LockerId{RawValue: []byte{i}}
		if r, err := h.svc.PostLockerChange(ctx, &roomv1.PostLockerChangeRequest{RoomId: testRoom, LockerId: id, Locker: body(i)}); err != nil || r.Version != 1 {
			t.Fatalf("seed %v %v", r, err)
		}
	}
	first, err := h.svc.GetAllLockers(ctx, &roomv1.GetAllLockersRequest{RoomId: testRoom, PageSize: 2})
	if err != nil || len(first.Lockers) != 2 || len(first.NextPageToken) != 36 || first.RoomSequence != 5 {
		t.Fatalf("first %v %v", first, err)
	}
	total := len(first.Lockers)
	token := first.NextPageToken
	for token != nil {
		page, err := h.svc.GetAllLockers(ctx, &roomv1.GetAllLockersRequest{RoomId: testRoom, PageSize: 2, PageToken: token})
		if err != nil || page.RoomSequence != 5 {
			t.Fatalf("page %v %v", page, err)
		}
		total += len(page.Lockers)
		token = page.NextPageToken
	}
	if total != 5 {
		t.Fatalf("total %d", total)
	}
	// A token bound to another page size is foreign; garbage is rejected.
	_, err = h.svc.GetAllLockers(ctx, &roomv1.GetAllLockersRequest{RoomId: testRoom, PageSize: 3, PageToken: first.NextPageToken})
	if code(err) != codes.InvalidArgument || status.Convert(err).Message() != "Expired or foreign snapshot page" {
		t.Fatalf("foreign %v", err)
	}
	_, err = h.svc.GetAllLockers(ctx, &roomv1.GetAllLockersRequest{RoomId: testRoom, PageSize: 2, PageToken: []byte{1, 2}})
	if code(err) != codes.InvalidArgument || status.Convert(err).Message() != "Invalid snapshot paging request" {
		t.Fatalf("garbage %v", err)
	}
	// Legacy unpaged snapshot.
	all, err := h.svc.GetAllLockers(ctx, &roomv1.GetAllLockersRequest{RoomId: testRoom})
	if err != nil || len(all.Lockers) != 5 || all.NextPageToken != nil {
		t.Fatalf("legacy %v %v", all, err)
	}
	// Keyspace filter.
	none, err := h.svc.GetAllLockers(ctx, &roomv1.GetAllLockersRequest{RoomId: testRoom, Keyspace: &commonv1.LockerKeyspace{Value: 4}})
	if err != nil || len(none.Lockers) != 0 {
		t.Fatalf("filter %v %v", none, err)
	}
}

// PersistedEnvelopeValidationTest: invalid stored bodies surface as INVALID_DATA.
func TestPersistedEnvelopeValidation(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	err := h.st.InTx(ctx, func(tx store.Tx) error {
		_, err := tx.CommitBatch(store.CommitBatch{Room: store.RoomID(testRoom.RawValue), Partition: LocalPartition, Now: 1,
			Writes: []store.LockerWrite{{Key: store.LockerKey{Keyspace: 0, ID: store.LockerID(testID.RawValue)}, Value: []byte{0xff, 0xff, 0xff}}}})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := h.svc.GetLocker(ctx, &roomv1.GetLockerRequest{RoomId: testRoom, LockerId: testID})
	if err != nil || got.Result != roomv1.GetLockerResponse_INVALID_DATA || got.Locker.Version != 1 {
		t.Fatalf("get %v %v", got, err)
	}
	all, err := h.svc.GetAllLockers(ctx, &roomv1.GetAllLockersRequest{RoomId: testRoom})
	if err != nil || all.Result != roomv1.GetAllLockersResponse_INVALID_DATA {
		t.Fatalf("all %v %v", all, err)
	}
	if got.Locker.Locker != nil || !bytes.Equal(got.Locker.LockerId.RawValue, testID.RawValue) {
		t.Fatalf("repair identity %v", got)
	}
	many, err := h.svc.GetLockers(ctx, &roomv1.GetLockersRequest{RoomId: testRoom, LockerIds: []*commonv1.LockerId{testID}})
	if err != nil || many.Results[0].Result != roomv1.GetLockerResponse_INVALID_DATA {
		t.Fatalf("many %v %v", many, err)
	}
	// A stale writer cannot be shown the corrupt body: DATA_LOSS.
	if _, err = h.svc.PostLockerChange(ctx, write(0, 1)); code(err) != codes.DataLoss {
		t.Fatalf("stale overwrite %v", err)
	}
	// The owner repairs by writing at the current version.
	if r, err := h.svc.PostLockerChange(ctx, write(1, 1)); err != nil || r.Version != 2 {
		t.Fatalf("repair %v %v", r, err)
	}
}

func TestReadAdmissionIdentity(t *testing.T) {
	h := newHarness(t, nil)
	_, err := h.svc.GetLocker(context.Background(), &roomv1.GetLockerRequest{RoomId: &commonv1.RoomId{}, LockerId: testID})
	if code(err) != codes.InvalidArgument || status.Convert(err).Message() != "Invalid room identity" {
		t.Fatalf("%v", err)
	}
	_, err = h.svc.GetAllLockers(context.Background(), &roomv1.GetAllLockersRequest{})
	if code(err) != codes.InvalidArgument || status.Convert(err).Message() != "Missing room identity" {
		t.Fatalf("%v", err)
	}
}

func TestExampleAgentDerivesGameLocker(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.Agents = ExampleLockerAgent{} })
	ctx := context.Background()
	lobby := &commonv1.LockerId{RawValue: []byte{5}, Keyspace: &commonv1.LockerKeyspace{Value: LobbyKeyspace}}
	resp, err := h.svc.PostLockerChanges(ctx, &roomv1.PostLockerChangesRequest{RoomId: testRoom, WriteRequestId: reqID(6),
		Changes: []*roomv1.PostLockerChangeRequest{{RoomId: testRoom, LockerId: lobby, Locker: body(77)}}})
	if err != nil || resp.Result != roomv1.PostLockerChangesResponse_OK {
		t.Fatalf("post %v %v", resp, err)
	}
	game := &commonv1.LockerId{RawValue: []byte{5}, Keyspace: &commonv1.LockerKeyspace{Value: GameKeyspace}}
	deadline := time.Now().Add(5 * time.Second)
	for {
		got, err := h.svc.GetLocker(ctx, &roomv1.GetLockerRequest{RoomId: testRoom, LockerId: game})
		if err != nil {
			t.Fatal(err)
		}
		if got.Locker.Version == 1 {
			if !bytes.Equal(got.Locker.Locker.GetOpen().EncodedPayload, []byte{77}) {
				t.Fatalf("derived %v", got)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("derived locker never written")
		}
		time.Sleep(10 * time.Millisecond)
	}
	o, err := h.svc.GetWriteOutcome(ctx, &roomv1.GetWriteOutcomeRequest{RoomId: testRoom, WriteRequestId: reqID(6)})
	if err != nil || o.Outcome.AgentState != roomv1.WriteOutcome_APPLIED {
		t.Fatalf("outcome %v %v", o, err)
	}
}

type txAgent struct{ committed chan struct{} }

func (a txAgent) ProcessPayload(ctx context.Context, room *commonv1.RoomId, id *commonv1.LockerId, l *commonv1.Locker) ([]LockerWrite, error) {
	return ExampleLockerAgent{}.ProcessPayload(ctx, room, id, l)
}

func (a txAgent) Prepare(ctx context.Context, room *commonv1.RoomId, id *commonv1.LockerId, l *commonv1.Locker) (Prepared, error) {
	writes, err := a.ProcessPayload(ctx, room, id, l)
	return Prepared{Writes: writes, Commit: func(context.Context, store.Tx) error {
		select {
		case a.committed <- struct{}{}:
		default:
		}
		return nil
	}}, err
}

func TestTransactionalAgentAppliesInline(t *testing.T) {
	agent := txAgent{committed: make(chan struct{}, 1)}
	h := newHarness(t, func(c *Config) { c.Agents = agent })
	ctx := context.Background()
	lobby := &commonv1.LockerId{RawValue: []byte{5}, Keyspace: &commonv1.LockerKeyspace{Value: LobbyKeyspace}}
	resp, err := h.svc.PostLockerChanges(ctx, &roomv1.PostLockerChangesRequest{RoomId: testRoom, WriteRequestId: reqID(8),
		Changes: []*roomv1.PostLockerChangeRequest{{RoomId: testRoom, LockerId: lobby, Locker: body(3)}}})
	if err != nil || resp.Result != roomv1.PostLockerChangesResponse_OK || resp.AgentPending {
		t.Fatalf("post %v %v", resp, err)
	}
	select {
	case <-agent.committed:
	default:
		t.Fatal("agent state did not commit with the source write")
	}
	game := &commonv1.LockerId{RawValue: []byte{5}, Keyspace: &commonv1.LockerKeyspace{Value: GameKeyspace}}
	got, _ := h.svc.GetLocker(ctx, &roomv1.GetLockerRequest{RoomId: testRoom, LockerId: game})
	if got.Locker.Version != 1 {
		t.Fatalf("derived not inline: %v", got)
	}
	if len(h.pendingWork(store.KindAgent)) != 0 {
		t.Fatal("inline result must not leave journal work")
	}
}

// ---------- session proofs ----------

type sessionKey struct {
	id   []byte
	priv *ecdsa.PrivateKey
	pub  []byte
}

func (h *harness) newSession() sessionKey {
	h.t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		h.t.Fatal(err)
	}
	e, _ := priv.PublicKey.ECDH()
	u := e.Bytes()
	k := sessionKey{id: randomID(), priv: priv, pub: append([]byte{2 | u[64]&1}, u[1:33]...)}
	err = h.st.InTx(context.Background(), func(tx store.Tx) error {
		_, err := tx.AdmitSession(store.Session{ID: store.SessionID(k.id), AuthorizedPublicKey: k.pub, NextKeyMaterial: randomID()})
		return err
	})
	if err != nil {
		h.t.Fatal(err)
	}
	return k
}

func randomID() []byte {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return b
}

// prove fills req's proof field (setProof) with a valid V2 session proof.
func (k sessionKey) prove(t *testing.T, op string, req proto.Message, setProof func(*commonv1.SessionProof)) {
	t.Helper()
	setProof(nil)
	wire, _ := proto.Marshal(req)
	pr, err := signing.DecodeProofRequest(op, wire)
	if err != nil {
		t.Fatal(err)
	}
	nonce := make([]byte, signing.SessionNonceLength)
	_, _ = rand.Read(nonce)
	issued := time.Now().UnixMilli()
	digest := sha256.Sum256(pr.EncodedRequest)
	msg := sha256.Sum256(signing.SessionContext(op, k.id, digest[:], issued, nonce))
	r, s, err := ecdsa.Sign(rand.Reader, k.priv, msg[:])
	if err != nil {
		t.Fatal(err)
	}
	sig := make([]byte, 64)
	r.FillBytes(sig[:32])
	s.FillBytes(sig[32:])
	sig = signing.NormalizeLowS(sig)
	setProof(&commonv1.SessionProof{IssuedAtMs: issued, Nonce: nonce, Signature: &commonv1.Signature{Signature: sig, SigningVersion: 2}})
}

func TestSubscriptionProofsAndIntents(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	k := h.newSession()
	sub := func(rev int64, subscribe bool) *roomv1.SubscriptionRequest {
		r := &roomv1.SubscriptionRequest{SessionId: &commonv1.SessionId{RawValue: k.id}, RoomId: testRoom, IntentRevision: rev}
		if subscribe {
			r.Kind = &roomv1.SubscriptionRequest_Subscribe_{Subscribe: &roomv1.SubscriptionRequest_Subscribe{}}
		} else {
			r.Kind = &roomv1.SubscriptionRequest_Unsubscribe_{Unsubscribe: &roomv1.SubscriptionRequest_Unsubscribe{}}
		}
		return r
	}
	// No proof → UNKNOWN_ERROR.
	if r, err := h.svc.Subscription(ctx, sub(1, true)); err != nil || r.Result != roomv1.SubscriptionResponse_UNKNOWN_ERROR {
		t.Fatalf("unproven %v %v", r, err)
	}
	req := sub(2, true)
	k.prove(t, signing.OpSubscription, req, func(p *commonv1.SessionProof) { req.Proof = p })
	if r, err := h.svc.Subscription(ctx, req); err != nil || r.Result != roomv1.SubscriptionResponse_OK || r.CurrentRevision != 2 {
		t.Fatalf("subscribe %v %v", r, err)
	}
	// A replayed proof is rejected.
	if r, err := h.svc.Subscription(ctx, req); err != nil || r.Result != roomv1.SubscriptionResponse_UNKNOWN_ERROR {
		t.Fatalf("replay %v %v", r, err)
	}
	// Older revision → STALE_INTENT with the floor.
	old := sub(1, false)
	k.prove(t, signing.OpSubscription, old, func(p *commonv1.SessionProof) { old.Proof = p })
	if r, err := h.svc.Subscription(ctx, old); err != nil || r.Result != roomv1.SubscriptionResponse_STALE_INTENT || r.CurrentRevision != 2 {
		t.Fatalf("stale %v %v", r, err)
	}
	// Same revision, different desired state → FAILED_PRECONDITION.
	flip := sub(2, false)
	k.prove(t, signing.OpSubscription, flip, func(p *commonv1.SessionProof) { flip.Proof = p })
	if _, err := h.svc.Subscription(ctx, flip); code(err) != codes.FailedPrecondition || status.Convert(err).Message() != msgIntentReused {
		t.Fatalf("reuse %v", err)
	}
	// The failed request rolled back: its proof can be... consumed by nothing.
	var subs []store.Subscription
	_ = h.st.View(ctx, func(tx store.ReadTx) error {
		var err error
		subs, err = tx.ListSubscribers(store.RoomID(testRoom.RawValue))
		return err
	})
	if len(subs) != 1 {
		t.Fatalf("subscribers %v", subs)
	}
}

func TestSubscribeAndSnapshot(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	for i := byte(1); i <= 3; i++ {
		if _, err := h.svc.PostLockerChange(ctx, &roomv1.PostLockerChangeRequest{RoomId: testRoom, LockerId: &commonv1.LockerId{RawValue: []byte{i}}, Locker: body(i)}); err != nil {
			t.Fatal(err)
		}
	}
	k := h.newSession()
	req := &roomv1.SubscribeAndSnapshotRequest{RoomId: testRoom, SessionId: &commonv1.SessionId{RawValue: k.id}, IntentRevision: 1, PageSize: 2}
	k.prove(t, signing.OpSnapshot, req, func(p *commonv1.SessionProof) { req.Proof = p })
	first, err := h.svc.SubscribeAndSnapshot(ctx, req)
	if err != nil || first.Result != roomv1.SubscriptionResponse_OK || len(first.Lockers) != 2 || first.RoomSequence != 3 ||
		first.CurrentRevision != 1 || len(first.NextPageToken) != 36 {
		t.Fatalf("first %v %v", first, err)
	}
	next := &roomv1.SubscribeAndSnapshotRequest{RoomId: testRoom, SessionId: req.SessionId, IntentRevision: 1, PageSize: 2, PageToken: first.NextPageToken}
	k.prove(t, signing.OpSnapshot, next, func(p *commonv1.SessionProof) { next.Proof = p })
	page, err := h.svc.SubscribeAndSnapshot(ctx, next)
	if err != nil || page.Result != roomv1.SubscriptionResponse_OK || len(page.Lockers) != 1 || page.NextPageToken != nil || page.CurrentRevision != 1 {
		t.Fatalf("next %v %v", page, err)
	}
	// The subscription starts exactly at the snapshot's room sequence.
	var subs []store.Subscription
	_ = h.st.View(ctx, func(tx store.ReadTx) error {
		var err error
		subs, err = tx.ListSubscribers(store.RoomID(testRoom.RawValue))
		return err
	})
	if len(subs) != 1 || subs[0].Since != 3 {
		t.Fatalf("subscribers %v", subs)
	}
	// A continuation with a non-active revision is stale.
	wrong := proto.Clone(next).(*roomv1.SubscribeAndSnapshotRequest)
	wrong.IntentRevision = 2
	k.prove(t, signing.OpSnapshot, wrong, func(p *commonv1.SessionProof) { wrong.Proof = p })
	if r, err := h.svc.SubscribeAndSnapshot(ctx, wrong); err != nil || r.Result != roomv1.SubscriptionResponse_STALE_INTENT || r.CurrentRevision != 1 {
		t.Fatalf("stale %v %v", r, err)
	}
}

type ambiguousAgent struct{}

func (ambiguousAgent) ProcessPayload(context.Context, *commonv1.RoomId, *commonv1.LockerId, *commonv1.Locker) ([]LockerWrite, error) {
	return []LockerWrite{{LockerID: &commonv1.LockerId{RawValue: []byte{3}},
		Locker: &commonv1.Locker{Open: &commonv1.Locker_OpenLocker{EncodedPayload: []byte{4}}, Sealed: &commonv1.Locker_SealedLocker{}}}}, nil
}

// PersistedEnvelopeValidationTest.ambiguousAgentOutputNeverCommitsDerivedRowsOrDelivery.
func TestAmbiguousAgentOutputIsIndeterminate(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.Agents = ambiguousAgent{} })
	ctx := context.Background()
	resp, err := h.svc.PostLockerChanges(ctx, &roomv1.PostLockerChangesRequest{RoomId: testRoom, WriteRequestId: bytes.Repeat([]byte{8}, 16),
		Changes: []*roomv1.PostLockerChangeRequest{write(0, 1)}})
	if err != nil || resp.Result != roomv1.PostLockerChangesResponse_OK {
		t.Fatalf("post %v %v", resp, err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		o, err := h.svc.GetWriteOutcome(ctx, &roomv1.GetWriteOutcomeRequest{RoomId: testRoom, WriteRequestId: bytes.Repeat([]byte{8}, 16)})
		if err != nil {
			t.Fatal(err)
		}
		if o.Outcome.AgentState >= roomv1.WriteOutcome_APPLIED {
			if o.Outcome.AgentState != roomv1.WriteOutcome_INDETERMINATE {
				t.Fatalf("state %v", o.Outcome.AgentState)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("agent never settled")
		}
		time.Sleep(10 * time.Millisecond)
	}
	derived, _ := h.svc.GetLocker(ctx, &roomv1.GetLockerRequest{RoomId: testRoom, LockerId: &commonv1.LockerId{RawValue: []byte{3}}})
	if derived.Locker.Version != 0 || h.seq() != 1 {
		t.Fatalf("derived row committed: %v seq %d", derived, h.seq())
	}
}
