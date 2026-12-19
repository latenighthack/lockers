package push

import (
	"context"
	"math"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	pushv1 "github.com/latenighthack/lockers/go/gen/push/v1"
	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/store"
)

func TestSendPushDispatchesOnePerBackend(t *testing.T) {
	e := newEnv(t, envOpt{})
	e.session(sid(1), nil, apnsReg("aa"), fcmReg("bb"))
	mustEqual(t, "result", e.sendPush(sid(1), "hi", nil).Result, pushv1.SendPushResponse_OK)
	e.idle()
	if n := len(e.sinks[BackendAPNS].Attempts()); n != 1 {
		t.Fatalf("apns attempts %d", n)
	}
	if n := len(e.sinks[BackendFCM].Attempts()); n != 1 {
		t.Fatalf("fcm attempts %d", n)
	}
	if a := e.sinks[BackendFCM].Attempts()[0]; a.Push.Title != "hi" || a.Registration.GetFcm().RegistrationToken != "bb" {
		t.Fatalf("attempt %v", a)
	}
	// Nothing left; and no timer stays armed for an empty queue.
	st := statsOf(t, e)
	mustEqual(t, "queued", st.Queued, 0)
	mustEqual(t, "armed timers", e.clock.Pending(), 0)
	mustEqual(t, "workers armed", len(e.svc.worker.Armed()), 0)
}

func TestNoRegistrationsIsOK(t *testing.T) {
	e := newEnv(t, envOpt{})
	mustEqual(t, "result", e.sendPush(sid(9), "x", nil).Result, pushv1.SendPushResponse_OK)
	mustEqual(t, "queued", statsOf(t, e).Queued, 0)
}

func TestSendPushValidation(t *testing.T) {
	e := newEnv(t, envOpt{})
	ctx := context.Background()
	bad := []*pushv1.SendPushRequest{
		{Push: &commonv1.Push{}},
		{SessionId: &commonv1.SessionId{RawValue: sid(1)}},
		{SessionId: &commonv1.SessionId{RawValue: sid(1)}, Push: &commonv1.Push{}, DeliveryId: make([]byte, 15)},
		{SessionId: &commonv1.SessionId{RawValue: sid(1)}, Push: &commonv1.Push{}, DeliveryId: make([]byte, 65)},
	}
	for i, r := range bad {
		resp, err := e.svc.Gateway().SendPush(ctx, r)
		if err != nil || resp.Result != pushv1.SendPushResponse_UNKNOWN_ERROR {
			t.Fatalf("%d: %v %v", i, resp, err)
		}
	}
}

func TestRetryBackoffThenSuccess(t *testing.T) {
	e := newEnv(t, envOpt{})
	e.session(sid(1), nil, apnsReg("aa"))
	fails := 2
	e.sinks[BackendAPNS].Script = func(_ SinkAttempt, n int) Result {
		if n <= fails {
			return Result{Kind: Retryable, Reason: "boom"}
		}
		return Result{Kind: Accepted}
	}
	e.sendPush(sid(1), "x", nil)
	e.idle()
	sink := e.sinks[BackendAPNS]
	mustEqual(t, "attempts after enqueue", len(sink.Attempts()), 1)
	// First retry is due 1s after the failure (concrete stored due time), the second 2s later.
	e.advance(999 * time.Millisecond)
	mustEqual(t, "attempts at 0.999s", len(sink.Attempts()), 1)
	e.advance(time.Millisecond)
	mustEqual(t, "attempts at 1s", len(sink.Attempts()), 2)
	e.advance(1999 * time.Millisecond)
	mustEqual(t, "attempts at 2.999s", len(sink.Attempts()), 2)
	e.advance(time.Millisecond)
	mustEqual(t, "attempts at 3s", len(sink.Attempts()), 3)
	mustEqual(t, "queued", statsOf(t, e).Queued, 0)
	mustEqual(t, "dead", statsOf(t, e).DeadLettered, 0)
	mustEqual(t, "armed timers", e.clock.Pending(), 0)
}

func TestExhaustedRetriesDeadLetterThenReplay(t *testing.T) {
	e := newEnv(t, envOpt{cfg: func(c *Config) { c.MaxAttempts = 3 }})
	e.session(sid(1), nil, fcmReg("tok"))
	succeed := false
	e.sinks[BackendFCM].Script = func(SinkAttempt, int) Result {
		if succeed {
			return Result{Kind: Accepted}
		}
		return Result{Kind: Retryable, Reason: "UNAVAILABLE"}
	}
	e.sendPush(sid(1), "t", nil)
	e.idle()
	e.advance(time.Second)
	e.advance(2 * time.Second)
	mustEqual(t, "attempts", len(e.sinks[BackendFCM].Attempts()), 3)
	st := statsOf(t, e)
	mustEqual(t, "queued", st.Queued, 0)
	mustEqual(t, "dead", st.DeadLettered, 1)
	mustEqual(t, "dead fcm", st.DeadLetteredByBackend[0].Backend, pushv1.PushBackend_PUSH_BACKEND_FCM)
	e.advance(24 * time.Hour) // parked work is never rediscovered
	mustEqual(t, "attempts after a day", len(e.sinks[BackendFCM].Attempts()), 3)

	admin := e.svc.Admin()
	list, err := admin.ListDeadLetters(context.Background(), &pushv1.ListDeadLettersRequest{})
	if err != nil || len(list.DeadLetters) != 1 {
		t.Fatalf("list %v %v", list, err)
	}
	dl := list.DeadLetters[0]
	mustEqual(t, "reason", dl.Reason, "UNAVAILABLE")
	mustEqual(t, "attempts", dl.Attempts, int32(3))
	mustEqual(t, "push title", dl.Push.Title, "t")
	mustEqual(t, "dead lettered at", dl.DeadLetteredAt, t0.Add(3*time.Second).UnixMilli())
	mustEqual(t, "session", string(dl.SessionId.RawValue), string(sid(1)))

	succeed = true
	r, err := admin.RetryDeadLetters(context.Background(), &pushv1.RetryDeadLettersRequest{PushIds: [][]byte{dl.PushId}})
	if err != nil || r.Retried != 1 {
		t.Fatalf("retry %v %v", r, err)
	}
	e.idle()
	mustEqual(t, "attempts after replay", len(e.sinks[BackendFCM].Attempts()), 4)
	st = statsOf(t, e)
	mustEqual(t, "dead", st.DeadLettered, 0)
	mustEqual(t, "queued", st.Queued, 0)
}

func TestPermanentRejectionDeadLettersAfterOneAttempt(t *testing.T) {
	e := newEnv(t, envOpt{})
	e.session(sid(1), nil, apnsReg("aa"))
	e.sinks[BackendAPNS].Script = func(SinkAttempt, int) Result { return Result{Kind: Rejected, Reason: "PayloadTooLarge"} }
	e.sendPush(sid(1), "x", nil)
	e.idle()
	mustEqual(t, "attempts", len(e.sinks[BackendAPNS].Attempts()), 1)
	mustEqual(t, "dead", statsOf(t, e).DeadLettered, 1)
	if len(e.regs(sid(1))) != 1 {
		t.Fatal("a non-token rejection must keep the credential")
	}
}

func TestInvalidTokenDropsCredentialAndCompletes(t *testing.T) {
	e := newEnv(t, envOpt{})
	e.session(sid(1), nil, apnsReg("aa"), fcmReg("bb"))
	e.sinks[BackendAPNS].Script = func(SinkAttempt, int) Result {
		return Result{Kind: Rejected, Reason: "Unregistered", TokenInvalid: true}
	}
	e.sendPush(sid(1), "x", nil)
	e.idle()
	regs := e.regs(sid(1))
	if len(regs) != 1 || Backend(regs[0].Backend) != BackendFCM {
		t.Fatalf("regs %v", regs)
	}
	st := statsOf(t, e)
	mustEqual(t, "queued", st.Queued, 0)
	mustEqual(t, "dead", st.DeadLettered, 0)
}

func TestRejectionCannotRemoveRotatedCredential(t *testing.T) {
	e := newEnv(t, envOpt{})
	e.session(sid(1), nil, apnsReg("old"))
	rotated := false
	e.sinks[BackendAPNS].Script = func(SinkAttempt, int) Result {
		if !rotated {
			rotated = true
			b, _ := protoMarshal(apnsReg("new"))
			_ = e.st.InTx(context.Background(), func(tx store.Tx) error {
				_, err := tx.ApplyPushCredential(sid(1), 1, b, 2)
				return err
			})
		}
		return Result{Kind: Rejected, Reason: "Unregistered", TokenInvalid: true}
	}
	e.sendPush(sid(1), "x", nil)
	e.idle()
	regs := e.regs(sid(1))
	if len(regs) != 1 || string(mustReg(t, regs[0]).GetApns().DeviceToken) != "new" {
		t.Fatalf("rotated credential was removed: %v", regs)
	}
}

func TestStableDeliveryIdentityIsIdempotent(t *testing.T) {
	e := newEnv(t, envOpt{})
	e.session(sid(1), nil, apnsReg("aa"))
	id := make([]byte, 16)
	e.sendPush(sid(1), "x", id)
	e.idle()
	e.sendPush(sid(1), "x", id) // gateway replay of an accepted delivery
	e.idle()
	mustEqual(t, "attempts", len(e.sinks[BackendAPNS].Attempts()), 1)
	// A different payload under the same identity is refused.
	mustEqual(t, "reuse", e.sendPush(sid(1), "other", id).Result, pushv1.SendPushResponse_UNKNOWN_ERROR)
	e.idle()
	mustEqual(t, "attempts", len(e.sinks[BackendAPNS].Attempts()), 1)
	// Legacy callers (no id) always enqueue.
	e.sendPush(sid(1), "x", nil)
	e.sendPush(sid(1), "x", nil)
	e.idle()
	mustEqual(t, "attempts", len(e.sinks[BackendAPNS].Attempts()), 3)
}

func TestStableIDMatchesKotlinFormula(t *testing.T) {
	// SHA-256("lockers.push.delivery.v1" || be32(1) || 0x01 || be32(1) || deliveryId)
	got := stableID(sid(1), BackendAPNS, []byte("d"))
	want := []byte{}
	want = append(want, "lockers.push.delivery.v1"...)
	want = append(want, 0, 0, 0, 1, 1, 0, 0, 0, 1, 'd')
	if string(got) != string(sha256Sum(want)) {
		t.Fatal("stable id differs from Kotlin formula")
	}
}

func TestSessionPendingCapCountsAcrossBackends(t *testing.T) {
	e := newEnv(t, envOpt{noWrk: true, cfg: func(c *Config) { c.MaxPendingPerSession = 1 }})
	e.session(sid(1), nil, apnsReg("aa"), fcmReg("bb"))
	// Two registrations -> second enqueue exceeds the per-session cap, whole call fails atomically.
	mustEqual(t, "result", e.sendPush(sid(1), "x", nil).Result, pushv1.SendPushResponse_UNKNOWN_ERROR)
	mustEqual(t, "queued", statsOf(t, e).Queued, 0)
	e.session(sid(2), nil, apnsReg("cc"))
	mustEqual(t, "ok", e.sendPush(sid(2), "x", nil).Result, pushv1.SendPushResponse_OK)
	mustEqual(t, "second", e.sendPush(sid(2), "y", nil).Result, pushv1.SendPushResponse_UNKNOWN_ERROR)
	mustEqual(t, "queued", statsOf(t, e).Queued, 1)
}

func TestGlobalRetainedCapacityIsAtomic(t *testing.T) {
	e := newEnv(t, envOpt{noWrk: true, store: func(c *store.Config) { c.Limits.MaxRetainedWork = 1 }})
	e.session(sid(1), nil, apnsReg("aa"))
	e.session(sid(2), nil, apnsReg("bb"))
	mustEqual(t, "first", e.sendPush(sid(1), "x", nil).Result, pushv1.SendPushResponse_OK)
	mustEqual(t, "second", e.sendPush(sid(2), "x", nil).Result, pushv1.SendPushResponse_UNKNOWN_ERROR)
	mustEqual(t, "queued", statsOf(t, e).Queued, 1)
}

func TestExpiredLeaseCannotCompleteReplacementClaim(t *testing.T) {
	e := newEnv(t, envOpt{noWrk: true})
	e.session(sid(1), nil, apnsReg("aa"))
	e.sendPush(sid(1), "x", []byte("0123456789abcdef"))
	part := Backend(1).Partition(shardOf(sid(1), e.svc.cfg.SendConcurrencyPerBackend))
	claim := func(owner string, now int64, lease int64) []store.Claim {
		var cs []store.Claim
		_ = e.st.InTx(context.Background(), func(tx store.Tx) (err error) {
			cs, err = tx.ClaimDue(store.ClaimRequest{Partition: part, Kinds: pushKinds, Owner: owner,
				Now: store.UnixMillis(now), LeaseFor: lease, MaxLanes: 1, PerLane: 1})
			return err
		})
		return cs
	}
	base := t0.UnixMilli()
	old := claim("old", base, 10)
	if len(old) != 1 {
		t.Fatal("no claim")
	}
	if len(claim("new", base+9, 10)) != 0 {
		t.Fatal("claimed under a live lease")
	}
	cur := claim("new", base+11, 10)
	if len(cur) != 1 {
		t.Fatal("expired lease not reclaimable")
	}
	complete := func(c store.Claim) error {
		return e.st.InTx(context.Background(), func(tx store.Tx) error { return tx.CompleteWork(c, store.UnixMillis(base+12)) })
	}
	if err := complete(old[0]); err == nil {
		t.Fatal("stale claim completed")
	}
	if err := complete(cur[0]); err != nil {
		t.Fatal(err)
	}
}

func TestDestroySessionPurgesPushWork(t *testing.T) {
	e := newEnv(t, envOpt{noWrk: true})
	e.session(sid(1), nil, apnsReg("aa"))
	e.session(sid(2), nil, apnsReg("bb"))
	e.sendPush(sid(1), "x", nil)
	e.sendPush(sid(2), "x", nil)
	_ = e.st.InTx(context.Background(), func(tx store.Tx) error { return tx.DestroySession(sid(1), store.UnixMillis(t0.UnixMilli())) })
	mustEqual(t, "queued", statsOf(t, e).Queued, 1)
}

func TestWorkerDisabledEnqueuesButDoesNotDrain(t *testing.T) {
	e := newEnv(t, envOpt{cfg: func(c *Config) { c.WorkerDisabled = true }})
	e.session(sid(1), nil, apnsReg("aa"))
	e.sendPush(sid(1), "x", nil)
	e.advance(time.Hour)
	mustEqual(t, "attempts", len(e.sinks[BackendAPNS].Attempts()), 0)
	mustEqual(t, "queued", statsOf(t, e).Queued, 1)
}

func TestStartupRecoversPersistedWork(t *testing.T) {
	e := newEnv(t, envOpt{noWrk: true})
	e.session(sid(1), nil, apnsReg("aa"))
	e.sendPush(sid(1), "x", nil)
	mustEqual(t, "attempts before start", len(e.sinks[BackendAPNS].Attempts()), 0)
	if err := e.svc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	e.idle()
	mustEqual(t, "attempts after start", len(e.sinks[BackendAPNS].Attempts()), 1)
}

func TestSendTimeoutRetries(t *testing.T) {
	e := newEnv(t, envOpt{cfg: func(c *Config) {
		c.SendTimeout = 20 * time.Millisecond
		c.Providers = []Provider{slowProvider{NewSink(BackendAPNS)}}
	}})
	e.session(sid(1), nil, apnsReg("aa"))
	delivery := make([]byte, 16)
	e.sendPush(sid(1), "x", delivery)
	e.idle()
	list, _ := e.svc.Admin().ListDeadLetters(context.Background(), &pushv1.ListDeadLettersRequest{})
	mustEqual(t, "dead", len(list.DeadLetters), 0)
	w := e.work(store.KindPush, stableID(sid(1), BackendAPNS, delivery))
	mustEqual(t, "state", w.State, store.WorkPending)
	mustEqual(t, "last error", w.LastError, "Provider send deadline exceeded")
}

type slowProvider struct{ *Sink }

func (slowProvider) Send(ctx context.Context, _ *pushv1.PushRegistration, _ *commonv1.Push) Result {
	<-ctx.Done()
	return Result{Kind: Retryable, Reason: "x"}
}

// ---------- Push (client) service ----------

func TestRegistrationRequiresPositiveSignedRevisions(t *testing.T) {
	e := newEnv(t, envOpt{noWrk: true})
	k := newKey(t)
	e.session(sid(31), k.pub)
	pub := e.svc.Public()
	ctx := context.Background()
	mutations := 0
	for _, rev := range []int64{-1, 0, 1} {
		reg := &pushv1.RegisterSessionRequest{SessionId: &commonv1.SessionId{RawValue: sid(31)}, CredentialRevision: rev,
			Registration: fcmReg("tok")}
		reg.Proof = k.proof(t, signing.OpRegisterPush, sid(31), reg, e.clock.Now())
		r, err := pub.RegisterSession(ctx, reg)
		if err != nil {
			t.Fatal(err)
		}
		mustEqual(t, "register ok", r.Result == pushv1.RegisterSessionResponse_OK, rev > 0)
		un := &pushv1.UnregisterSessionRequest{SessionId: &commonv1.SessionId{RawValue: sid(31)}, CredentialRevision: rev,
			Backend: pushv1.PushBackend_PUSH_BACKEND_FCM}
		un.Proof = k.proof(t, signing.OpUnregisterPush, sid(31), un, e.clock.Now())
		u, err := pub.UnregisterSession(ctx, un)
		if err != nil {
			t.Fatal(err)
		}
		// Revision 1 already holds the registration, so an unregister at the same
		// revision conflicts; non-positive revisions are always refused.
		mustEqual(t, "unregister ok", u.Result == pushv1.UnregisterSessionResponse_OK, false)
		if r.Result == pushv1.RegisterSessionResponse_OK {
			mutations++
		}
	}
	mustEqual(t, "mutations", mutations, 1)
	mustEqual(t, "credentials", len(e.regs(sid(31))), 1)
	un := &pushv1.UnregisterSessionRequest{SessionId: &commonv1.SessionId{RawValue: sid(31)}, CredentialRevision: 2,
		Backend: pushv1.PushBackend_PUSH_BACKEND_FCM}
	un.Proof = k.proof(t, signing.OpUnregisterPush, sid(31), un, e.clock.Now())
	if u, err := pub.UnregisterSession(ctx, un); err != nil || u.Result != pushv1.UnregisterSessionResponse_OK {
		t.Fatalf("unregister r2: %v %v", u, err)
	}
	mustEqual(t, "credentials after unregister", len(e.regs(sid(31))), 0)
}

func TestRegistrationRejectsBadProofs(t *testing.T) {
	e := newEnv(t, envOpt{noWrk: true})
	k, other := newKey(t), newKey(t)
	e.session(sid(1), k.pub)
	pub := e.svc.Public()
	ctx := context.Background()
	mk := func() *pushv1.RegisterSessionRequest {
		return &pushv1.RegisterSessionRequest{SessionId: &commonv1.SessionId{RawValue: sid(1)}, CredentialRevision: 1, Registration: fcmReg("tok")}
	}
	expect := func(name string, r *pushv1.RegisterSessionRequest, ok bool) {
		t.Helper()
		got, err := pub.RegisterSession(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		mustEqual(t, name, got.Result == pushv1.RegisterSessionResponse_OK, ok)
	}
	wrongKey := mk()
	wrongKey.Proof = other.proof(t, signing.OpRegisterPush, sid(1), wrongKey, e.clock.Now())
	expect("wrong key", wrongKey, false)
	stale := mk()
	stale.Proof = k.proof(t, signing.OpRegisterPush, sid(1), stale, e.clock.Now().Add(-2*time.Minute))
	expect("stale proof", stale, false)
	wrongOp := mk()
	wrongOp.Proof = k.proof(t, signing.OpUnregisterPush, sid(1), wrongOp, e.clock.Now())
	expect("wrong operation", wrongOp, false)
	tampered := mk()
	tampered.Proof = k.proof(t, signing.OpRegisterPush, sid(1), tampered, e.clock.Now())
	tampered.Registration = fcmReg("evil")
	expect("tampered request", tampered, false)
	noProof := mk()
	expect("no proof", noProof, false)
	unknown := mk()
	unknown.SessionId = &commonv1.SessionId{RawValue: sid(7)}
	unknown.Proof = k.proof(t, signing.OpRegisterPush, sid(7), unknown, e.clock.Now())
	expect("unknown session", unknown, false)
	good := mk()
	good.Proof = k.proof(t, signing.OpRegisterPush, sid(1), good, e.clock.Now())
	expect("good", good, true)
	replay, _ := pub.RegisterSession(ctx, good)
	mustEqual(t, "replayed proof", replay.Result, pushv1.RegisterSessionResponse_UNKNOWN_ERROR)
	mustEqual(t, "credentials", len(e.regs(sid(1))), 1)
}

func TestLateCredentialRevisionsCannotOverwrite(t *testing.T) {
	e := newEnv(t, envOpt{noWrk: true})
	k := newKey(t)
	e.session(sid(1), k.pub)
	pub := e.svc.Public()
	reg := func(rev int64, token string) bool {
		r := &pushv1.RegisterSessionRequest{SessionId: &commonv1.SessionId{RawValue: sid(1)}, CredentialRevision: rev, Registration: fcmReg(token)}
		r.Proof = k.proof(t, signing.OpRegisterPush, sid(1), r, e.clock.Now())
		got, _ := pub.RegisterSession(context.Background(), r)
		return got.Result == pushv1.RegisterSessionResponse_OK
	}
	unreg := func(rev int64) bool {
		r := &pushv1.UnregisterSessionRequest{SessionId: &commonv1.SessionId{RawValue: sid(1)}, CredentialRevision: rev, Backend: pushv1.PushBackend_PUSH_BACKEND_FCM}
		r.Proof = k.proof(t, signing.OpUnregisterPush, sid(1), r, e.clock.Now())
		got, _ := pub.UnregisterSession(context.Background(), r)
		return got.Result == pushv1.UnregisterSessionResponse_OK
	}
	mustEqual(t, "r5", reg(5, "five"), true)
	mustEqual(t, "late r4", reg(4, "four"), false)
	mustEqual(t, "late unregister r3", unreg(3), false)
	mustEqual(t, "r5 conflicting payload", reg(5, "other"), false)
	mustEqual(t, "r5 same payload", reg(5, "five"), true)
	mustEqual(t, "unregister r6", unreg(6), true)
	mustEqual(t, "late register r5 after tombstone", reg(5, "five"), false)
	mustEqual(t, "credentials", len(e.regs(sid(1))), 0)
}

func TestGetPushConfigReportsConfiguredBackendsOnly(t *testing.T) {
	e := newEnv(t, envOpt{noWrk: true, cfg: func(c *Config) { c.Providers = []Provider{NewSink(BackendFCM)} }})
	r, err := e.svc.Public().GetPushConfig(context.Background(), &pushv1.GetPushConfigRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Config.Supported) != 1 || r.Config.Supported[0] != pushv1.PushBackend_PUSH_BACKEND_FCM {
		t.Fatalf("supported %v", r.Config.Supported)
	}
}

func TestUnconfiguredBackendWorkIsNotDrained(t *testing.T) {
	e := newEnv(t, envOpt{cfg: func(c *Config) { c.Providers = []Provider{NewSink(BackendFCM)} }})
	e.session(sid(1), nil, apnsReg("aa"))
	e.sendPush(sid(1), "x", nil)
	e.advance(time.Hour)
	mustEqual(t, "queued (durable, owned by a capable node)", statsOf(t, e).Queued, 1)
}

// ---------- PushAdmin ----------

func TestAdminBoundsAndValidation(t *testing.T) {
	e := newEnv(t, envOpt{noWrk: true})
	e.session(sid(1), nil, apnsReg("aa"))
	e.sendPush(sid(1), "x", nil)
	other := BackendAPNS.Partition((shardOf(sid(1), 4) + 1) % 4) // keep the live push out of the poison shard
	// 300 dead letters.
	_ = e.st.InTx(context.Background(), func(tx store.Tx) error {
		for i := 0; i < 300; i++ {
			id := []byte{byte(i >> 8), byte(i), 7}
			if _, err := tx.EnqueueWork(store.WorkSpec{Kind: store.KindPush, ID: id, Partition: other, Session: sid(1),
				Payload: []byte{}}, store.UnixMillis(t0.UnixMilli())); err != nil {
				return err
			}
		}
		return nil
	})
	// Park everything claimable via repeated claims.
	for {
		var cs []store.Claim
		_ = e.st.InTx(context.Background(), func(tx store.Tx) (err error) {
			cs, err = tx.ClaimDue(store.ClaimRequest{Partition: other, Kinds: pushKinds, Owner: "x",
				Now: store.UnixMillis(t0.UnixMilli()), LeaseFor: 1000, MaxLanes: 64, PerLane: 1})
			for _, c := range cs {
				if err == nil {
					err = tx.ParkWork(c, "poison", store.UnixMillis(t0.UnixMilli()))
				}
			}
			return err
		})
		if len(cs) == 0 {
			break
		}
	}
	admin := e.svc.Admin()
	ctx := context.Background()
	st, err := admin.GetQueueStats(ctx, &pushv1.GetQueueStatsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, "dead", st.DeadLettered, int64(300))
	mustEqual(t, "queued", st.Queued, int64(1))
	l, _ := admin.ListDeadLetters(ctx, &pushv1.ListDeadLettersRequest{Limit: math.MaxInt32})
	mustEqual(t, "capped list", len(l.DeadLetters), 256)
	l, _ = admin.ListDeadLetters(ctx, &pushv1.ListDeadLettersRequest{Limit: -5})
	mustEqual(t, "default list", len(l.DeadLetters), 100)

	tooMany := make([][]byte, 257)
	for i := range tooMany {
		tooMany[i] = []byte{1}
	}
	_, err = admin.PurgeDeadLetters(ctx, &pushv1.PurgeDeadLettersRequest{PushIds: tooMany})
	mustEqual(t, "too many ids", status.Code(err), codes.InvalidArgument)
	_, err = admin.RetryDeadLetters(ctx, &pushv1.RetryDeadLettersRequest{PushIds: [][]byte{make([]byte, 65)}})
	mustEqual(t, "bad id", status.Code(err), codes.InvalidArgument)
	d, _ := admin.DrainQueue(ctx, &pushv1.DrainQueueRequest{})
	mustEqual(t, "drained", d.Drained, int64(1))
	// Purge all: empty selection walks every page.
	p, err := admin.PurgeDeadLetters(ctx, &pushv1.PurgeDeadLettersRequest{})
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, "purged", p.Purged, int64(300))
	mustEqual(t, "dead after purge", statsOfEnv(t, e).DeadLettered, 0)
}

func TestRetryDeadLettersSkipsExpiredWindowAndMissing(t *testing.T) {
	e := newEnv(t, envOpt{cfg: func(c *Config) { c.MaxAttempts = 1 }})
	e.session(sid(1), nil, apnsReg("aa"))
	e.sinks[BackendAPNS].Script = func(SinkAttempt, int) Result { return Result{Kind: Rejected, Reason: "BadPayload"} }
	e.sendPush(sid(1), "x", nil)
	e.idle()
	list, _ := e.svc.Admin().ListDeadLetters(context.Background(), &pushv1.ListDeadLettersRequest{})
	id := list.DeadLetters[0].PushId
	e.clock.Advance(31 * 24 * time.Hour)
	e.idle()
	r, err := e.svc.Admin().RetryDeadLetters(context.Background(), &pushv1.RetryDeadLettersRequest{PushIds: [][]byte{id, {9, 9}}})
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, "retried", r.Retried, int64(0)) // past the retry window needs a new identity; unknown ids ignored
	mustEqual(t, "still dead", statsOfEnv(t, e).DeadLettered, 1)
}

func TestPurgeIsIdempotentForRetainedIdentity(t *testing.T) {
	e := newEnv(t, envOpt{cfg: func(c *Config) { c.MaxAttempts = 1 }})
	e.session(sid(1), nil, apnsReg("aa"))
	e.sinks[BackendAPNS].Script = func(SinkAttempt, int) Result { return Result{Kind: Rejected, Reason: "BadPayload"} }
	id := make([]byte, 16)
	e.sendPush(sid(1), "x", id)
	e.idle()
	p, _ := e.svc.Admin().PurgeDeadLetters(context.Background(), &pushv1.PurgeDeadLettersRequest{})
	mustEqual(t, "purged", p.Purged, int64(1))
	p, _ = e.svc.Admin().PurgeDeadLetters(context.Background(), &pushv1.PurgeDeadLettersRequest{})
	mustEqual(t, "purged again", p.Purged, int64(0))
	// The settled identity is retained, so the same delivery is not re-sent.
	e.sendPush(sid(1), "x", id)
	e.idle()
	mustEqual(t, "attempts", len(e.sinks[BackendAPNS].Attempts()), 1)
}

func TestIdleSilence(t *testing.T) {
	e := newEnv(t, envOpt{})
	e.idle()
	before := e.svc.worker.Stats()
	mustEqual(t, "armed", e.clock.Pending(), 0)
	e.clock.Advance(24 * time.Hour)
	e.idle()
	after := e.svc.worker.Stats()
	if after.Drains != before.Drains || after.Wakes != before.Wakes || after.TimerFires != before.TimerFires {
		t.Fatalf("idle service did work: %+v -> %+v", before, after)
	}
}
