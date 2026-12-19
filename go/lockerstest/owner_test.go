package lockerstest_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"net/http"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/testkit"
	"github.com/latenighthack/lockers/go/lockers"
	"github.com/latenighthack/lockers/go/lockerstest"
)

// Owner-only access policy (docs/go/OWNER-ONLY.md), end to end over the
// wire on every storage: keyspaces 2 and 3 are owner-only through
// Config.AccessPolicy, keyspace 4 through an AccessPolicyProvider extension.

type policyExt struct{ counterExt }

func (*policyExt) Name() string { return "policy" }
func (*policyExt) Migrations() []lockers.Migration {
	return nil
}
func (*policyExt) AccessPolicy(_ []byte, keyspace int32) lockers.Access {
	if keyspace == 4 {
		return lockers.AccessOwnerOnly
	}
	return lockers.AccessOpen
}

const deniedMessage = "Owner attestation required|"

// rpc is a unary call that also returns the complete failure (message body
// and status details), so denials can be compared byte for byte.
func rpc(t *testing.T, base, method string, req, resp proto.Message) (status, message string) {
	t.Helper()
	body, err := proto.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	r, err := http.Post(base+"/api/com.latenighthack.lockers.room.v1.Room/"+method, "application/octet-stream", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	b, _ := io.ReadAll(r.Body)
	status = r.Header.Get("Grpc-Status")
	if status == "0" && resp != nil {
		if err := proto.Unmarshal(b, resp); err != nil {
			t.Fatal(err)
		}
	}
	if status != "0" {
		// ktbuf: a failed status carries its message as the body.
		message = string(b) + "|" + r.Header.Get("grpc-status-details-bin")
	}
	return status, message
}

func nonce() []byte {
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	return b
}

func ks(v int64) *commonv1.LockerKeyspace { return &commonv1.LockerKeyspace{Value: v} }

type ownerFixture struct {
	t      *testing.T
	srv    *lockerstest.Server
	room   []byte
	k1, k2 testkit.Key
}

func (f *ownerFixture) now() int64 { return f.srv.Clock.Now().UnixMilli() }

// attest fills session, owner attestation (by key, for scope ks; nil key =
// none) and a proof by the session key bound to the same nonce.
type attest struct {
	sess *testkit.WireSession
	key  *testkit.Key
	ks   int32
	// attSession overrides the session id inside the attestation preimage.
	attSession []byte
	nonce      []byte
}

func (a attest) apply(t *testing.T, f *ownerFixture, op string, room []byte, req interface {
	proto.Message
}, set func(*commonv1.SessionId, *commonv1.SessionProof, *commonv1.OwnerAttestation)) {
	if a.sess == nil {
		return
	}
	n := a.nonce
	if n == nil {
		n = nonce()
	}
	var att *commonv1.OwnerAttestation
	if a.key != nil {
		sid := a.sess.ID
		if a.attSession != nil {
			sid = a.attSession
		}
		att = a.key.OwnerAttestation(room, a.ks, sid, n)
	}
	set(a.sess.SessionID(), nil, att)
	set(a.sess.SessionID(), a.sess.Key.ProofWithNonce(t, op, req, f.now(), n), att)
}

func (f *ownerFixture) getLocker(room []byte, space int64, locker string, a attest) (*roomv1.GetLockerResponse, string, string) {
	req := &roomv1.GetLockerRequest{RoomId: &commonv1.RoomId{RawValue: room}, LockerId: &commonv1.LockerId{RawValue: []byte(locker), Keyspace: ks(space)}}
	a.apply(f.t, f, signing.OpGetLocker, room, req, func(s *commonv1.SessionId, p *commonv1.SessionProof, o *commonv1.OwnerAttestation) {
		req.SessionId, req.Proof, req.OwnerAttestation = s, p, o
	})
	resp := &roomv1.GetLockerResponse{}
	st, msg := rpc(f.t, f.srv.URL, "GetLocker", req, resp)
	return resp, st, msg
}

func (f *ownerFixture) getAll(space *int64, a attest) ([]string, string, string) {
	req := &roomv1.GetAllLockersRequest{RoomId: &commonv1.RoomId{RawValue: f.room}}
	if space != nil {
		req.Keyspace = ks(*space)
	}
	a.apply(f.t, f, signing.OpGetAllLockers, f.room, req, func(s *commonv1.SessionId, p *commonv1.SessionProof, o *commonv1.OwnerAttestation) {
		req.SessionId, req.Proof, req.OwnerAttestation = s, p, o
	})
	resp := &roomv1.GetAllLockersResponse{}
	st, msg := rpc(f.t, f.srv.URL, "GetAllLockers", req, resp)
	return names(resp.Lockers), st, msg
}

func names(ls []*commonv1.IdentifiedLocker) []string {
	var out []string
	for _, l := range ls {
		if l.GetLocker() != nil {
			out = append(out, string(l.GetLockerId().GetRawValue()))
		}
	}
	slices.Sort(out)
	return out
}

func (f *ownerFixture) snapshot(sess *testkit.WireSession, rev int64, spaces []int64, a attest) ([]string, string, string) {
	req := &roomv1.SubscribeAndSnapshotRequest{RoomId: &commonv1.RoomId{RawValue: f.room}, SessionId: sess.SessionID(), IntentRevision: rev}
	for _, s := range spaces {
		req.Keyspaces = append(req.Keyspaces, ks(s))
	}
	a.sess = sess
	a.apply(f.t, f, signing.OpSnapshot, f.room, req, func(_ *commonv1.SessionId, p *commonv1.SessionProof, o *commonv1.OwnerAttestation) {
		req.Proof, req.OwnerAttestation = p, o
	})
	resp := &roomv1.SubscribeAndSnapshotResponse{}
	st, msg := rpc(f.t, f.srv.URL, "SubscribeAndSnapshot", req, resp)
	if st == "0" && resp.Result != roomv1.SubscriptionResponse_OK {
		f.t.Fatalf("snapshot result %v", resp.Result)
	}
	return names(resp.Lockers), st, msg
}

func (f *ownerFixture) subscribe(sess *testkit.WireSession, rev int64, a attest) {
	req := &roomv1.SubscriptionRequest{RoomId: &commonv1.RoomId{RawValue: f.room}, SessionId: sess.SessionID(), IntentRevision: rev,
		Kind: &roomv1.SubscriptionRequest_Subscribe_{Subscribe: &roomv1.SubscriptionRequest_Subscribe{}}}
	a.sess = sess
	a.apply(f.t, f, signing.OpSubscription, f.room, req, func(_ *commonv1.SessionId, p *commonv1.SessionProof, o *commonv1.OwnerAttestation) {
		req.Proof, req.OwnerAttestation = p, o
	})
	resp := &roomv1.SubscriptionResponse{}
	if st, _ := rpc(f.t, f.srv.URL, "Subscription", req, resp); st != "0" || resp.Result != roomv1.SubscriptionResponse_OK {
		f.t.Fatalf("subscription %s %v", st, resp.Result)
	}
}

func sealed(payload string) *commonv1.Locker {
	return &commonv1.Locker{Sealed: &commonv1.Locker_SealedLocker{Payload: &commonv1.SealedPayload{
		Enclosure: &commonv1.SealedPayload_Enclosure{InnerPayload: []byte(payload)}}}}
}

// write posts a locker change signed (V2) by key at lock version lockVersion,
// optionally ratcheting to next.
func (f *ownerFixture) write(key *testkit.Key, lockVersion int64, space int64, locker string, parent int64, payload string,
	next *testkit.Key) *roomv1.PostLockerChangeResponse {
	id := signing.LockerID{Raw: []byte(locker), Keyspace: space}
	c := &roomv1.PostLockerChangeRequest{RoomId: &commonv1.RoomId{RawValue: f.room},
		LockerId: &commonv1.LockerId{RawValue: []byte(locker), Keyspace: ks(space)}, ParentVersion: parent, Locker: sealed(payload),
		WriteRequestId: nonce()}
	if key != nil {
		c.WriteSignature = &commonv1.Signature{SigningVersion: 2, Signature: key.Sign(signing.WriteContextV2(f.room, id, parent, lockVersion,
			signing.ContentHash([]byte(payload)), nil))}
		if next != nil {
			c.Ratchet = &roomv1.PostLockerChangeRequest_Ratchet{NewPublicKey: &commonv1.Secp256R1Key_PublicKey{RawValue: next.Public()},
				Signature: &commonv1.Signature{SigningVersion: 2, Signature: key.Sign(signing.RatchetContextV2(f.room, id, parent, lockVersion, next.Public(), nil))}}
		}
	}
	resp := &roomv1.PostLockerChangeResponse{}
	if st, msg := rpc(f.t, f.srv.URL, "PostLockerChange", c, resp); st != "0" {
		f.t.Fatalf("write %s: %s %s", locker, st, msg)
	}
	return resp
}

func TestOwnerOnlyAccessPolicy(t *testing.T) {
	for _, name := range []string{"memory", "sqlite", "postgres"} {
		t.Run(name, func(t *testing.T) { runOwnerOnly(t, storages(t)[name]) })
	}
}

func runOwnerOnly(t *testing.T, storage func(*lockers.Config)) {
	ctx := context.Background()
	srv := lockerstest.Start(t, lockerstest.WithConfig(storage), lockerstest.WithConfig(func(c *lockers.Config) {
		c.AccessPolicy = func(_ []byte, keyspace int32) lockers.Access {
			if keyspace == 2 || keyspace == 3 {
				return lockers.AccessOwnerOnly
			}
			return lockers.AccessOpen
		}
	}), lockerstest.WithExtension(&policyExt{}))
	f := &ownerFixture{t: t, srv: srv, room: []byte("account-room"), k1: testkit.NewKey(t), k2: testkit.NewKey(t)}
	unlockedRoom := []byte("unlocked-room")

	// Content before the room is locked (unsigned writes), then a TOFU ROOM
	// lock by the account key k1 (lock version 1).
	for _, w := range []struct {
		space  int64
		locker string
	}{{0, "pub"}, {2, "secret2"}, {3, "secret3"}, {4, "secret4"}} {
		f.write(nil, 0, w.space, w.locker, 0, w.locker, nil)
	}
	{
		save := f.room
		f.room = unlockedRoom
		f.write(nil, 0, 2, "loose2", 0, "loose2", nil)
		f.room = save
	}
	lock := &roomv1.LockLockerRequest{RoomId: &commonv1.RoomId{RawValue: f.room}, Grant: &commonv1.LockGrant{
		Scope: &commonv1.LockScope{Kind: commonv1.LockScopeKind_LOCK_SCOPE_ROOM}, PublicKey: &commonv1.Secp256R1Key_PublicKey{RawValue: f.k1.Public()}}}
	lockResp := &roomv1.LockLockerResponse{}
	if st, _ := rpc(t, srv.URL, "LockLocker", lock, lockResp); st != "0" || lockResp.Result != roomv1.LockLockerResponse_OK || lockResp.LockState.LockVersion != 1 {
		t.Fatalf("lock: %s %v", st, lockResp)
	}

	owner, other := testkit.NewWireSession(t), testkit.NewWireSession(t)
	ow, err := owner.Create(ctx, srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	xw, err := other.Create(ctx, srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer xw.Close()
	wrong := testkit.NewKey(t)
	k1, k2 := f.k1, f.k2

	// --- unary reads ---
	if r, st, _ := f.getLocker(f.room, 2, "secret2", attest{sess: owner, key: &k1, ks: 2}); st != "0" ||
		string(r.Locker.GetLocker().GetSealed().GetPayload().GetEnclosure().GetInnerPayload()) != "secret2" {
		t.Fatalf("owner read: %s %v", st, r)
	}
	if _, st, _ := f.getLocker(f.room, 0, "pub", attest{}); st != "0" {
		t.Fatalf("open keyspace anonymous read: %s", st)
	}
	burned := nonce()
	if _, st, _ := f.getLocker(f.room, 3, "secret3", attest{sess: owner, key: &k1, ks: 3, nonce: burned}); st != "0" {
		t.Fatalf("owner read ks3: %s", st)
	}
	denied := []struct {
		name string
		room []byte
		ks   int64
		a    attest
	}{
		{"anonymous", f.room, 2, attest{}},
		{"session without attestation", f.room, 2, attest{sess: other}},
		{"other session, own key", f.room, 2, attest{sess: other, key: &other.Key, ks: 2}},
		{"wrong key", f.room, 2, attest{sess: owner, key: &wrong, ks: 2}},
		{"attestation for another keyspace", f.room, 2, attest{sess: owner, key: &k1, ks: 3}},
		{"whole-room attestation on a keyspace read", f.room, 2, attest{sess: owner, key: &k1, ks: signing.OwnerReadWholeRoom}},
		{"replayed nonce (same session)", f.room, 3, attest{sess: owner, key: &k1, ks: 3, nonce: burned}},
		{"attestation replayed into another session", f.room, 2, attest{sess: other, key: &k1, ks: 2, attSession: owner.ID}},
		{"extension policy keyspace, anonymous", f.room, 4, attest{}},
		{"unlocked scope", unlockedRoom, 2, attest{sess: owner, key: &k1, ks: 2}},
		{"unlocked scope, anonymous", unlockedRoom, 2, attest{}},
		{"missing room", []byte("no-such-room"), 2, attest{sess: owner, key: &k1, ks: 2}},
		{"missing room, anonymous", []byte("no-such-room"), 2, attest{}},
	}
	for _, d := range denied {
		locker := "secret2"
		if d.ks == 3 {
			locker = "secret3"
		} else if d.ks == 4 {
			locker = "secret4"
		}
		if _, st, msg := f.getLocker(d.room, d.ks, locker, d.a); st != "7" || msg != deniedMessage {
			t.Errorf("%s: status %s %q, want identical PERMISSION_DENIED", d.name, st, msg)
		}
	}
	if r, st, _ := f.getLocker(f.room, 4, "secret4", attest{sess: owner, key: &k1, ks: 4}); st != "0" || r.Locker.GetVersion() != 1 {
		t.Fatalf("extension keyspace owner read: %s", st)
	}

	// GetLockers touching an owner-only keyspace needs its scope's owner.
	bulk := func(a attest) string {
		req := &roomv1.GetLockersRequest{RoomId: &commonv1.RoomId{RawValue: f.room}, LockerIds: []*commonv1.LockerId{
			{RawValue: []byte("pub"), Keyspace: ks(0)}, {RawValue: []byte("secret2"), Keyspace: ks(2)}}}
		a.apply(t, f, signing.OpGetLockers, f.room, req, func(s *commonv1.SessionId, p *commonv1.SessionProof, o *commonv1.OwnerAttestation) {
			req.SessionId, req.Proof, req.OwnerAttestation = s, p, o
		})
		st, _ := rpc(t, srv.URL, "GetLockers", req, &roomv1.GetLockersResponse{})
		return st
	}
	if st := bulk(attest{}); st != "7" {
		t.Fatalf("anonymous bulk: %s", st)
	}
	if st := bulk(attest{sess: owner, key: &k1, ks: signing.OwnerReadWholeRoom}); st != "0" {
		t.Fatalf("owner bulk: %s", st)
	}

	// GetAllLockers: keyspace-scoped is enforced, whole-room filters.
	two := int64(2)
	if got, st, _ := f.getAll(&two, attest{sess: owner, key: &k1, ks: 2}); st != "0" || !slices.Equal(got, []string{"secret2"}) {
		t.Fatalf("owner keyspace snapshot: %s %v", st, got)
	}
	if _, st, msg := f.getAll(&two, attest{}); st != "7" || msg != deniedMessage {
		t.Fatalf("anonymous keyspace snapshot: %s %q", st, msg)
	}
	if got, st, _ := f.getAll(nil, attest{}); st != "0" || !slices.Equal(got, []string{"pub"}) {
		t.Fatalf("anonymous whole room: %s %v", st, got)
	}
	if got, _, _ := f.getAll(nil, attest{sess: other, key: &wrong, ks: signing.OwnerReadWholeRoom}); !slices.Equal(got, []string{"pub"}) {
		t.Fatalf("wrong whole-room attestation must fall back to the non-owner view: %v", got)
	}
	all := []string{"pub", "secret2", "secret3", "secret4"}
	if got, st, _ := f.getAll(nil, attest{sess: owner, key: &k1, ks: signing.OwnerReadWholeRoom}); st != "0" || !slices.Equal(got, all) {
		t.Fatalf("owner whole room: %s %v", st, got)
	}

	// --- subscribe and snapshot ---
	if _, st, msg := f.snapshot(other, 1, []int64{2}, attest{}); st != "7" || msg != deniedMessage {
		t.Fatalf("non-owner keyspace subscribe: %s %q", st, msg)
	}
	if got, st, _ := f.snapshot(other, 2, nil, attest{}); st != "0" || !slices.Equal(got, []string{"pub"}) {
		t.Fatalf("non-owner whole-room snapshot: %s %v", st, got)
	}
	if got, st, _ := f.snapshot(owner, 1, nil, attest{key: &k1, ks: signing.OwnerReadWholeRoom}); st != "0" || !slices.Equal(got, all) {
		t.Fatalf("owner whole-room snapshot: %s %v", st, got)
	}

	// --- delivery: the owner (verified) receives owner-only events, the
	// other subscriber only open ones.
	f.write(&k1, 1, 2, "secret2", 1, "secret2-v2", nil)
	f.write(&k1, 1, 0, "pub", 1, "pub-v2", nil)
	got := func(w *testkit.Watch, want int) []string {
		var out []string
		for len(out) < want {
			evs, err := w.Events(10e9)
			if err != nil {
				t.Fatal(err)
			}
			if len(evs) == 0 {
				break
			}
			for _, e := range evs {
				out = append(out, string(e.GetLocker().GetLockerId().GetRawValue()))
			}
			if err := w.Ack(ctx, evs...); err != nil {
				t.Fatal(err)
			}
		}
		slices.Sort(out)
		return out
	}
	if g := got(ow, 2); !slices.Equal(g, []string{"pub", "secret2"}) {
		t.Fatalf("owner events %v", g)
	}
	if g := got(xw, 1); !slices.Equal(g, []string{"pub"}) {
		t.Fatalf("other events %v", g)
	}
	expectSilence(t, xw)

	// --- inbox replay: an event queued while the owner was verified is
	// withheld after the subscription is downgraded (re-subscribed without
	// an attestation).
	ow.Close()
	f.write(&k1, 1, 3, "secret3", 1, "secret3-v2", nil)
	f.write(&k1, 1, 0, "pub", 2, "pub-v3", nil)
	if g := got(xw, 1); !slices.Equal(g, []string{"pub"}) {
		t.Fatalf("other events %v", g)
	}
	f.subscribe(owner, 2, attest{})
	ow, err = owner.Open(ctx, srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { ow.Close() }()
	var replayed []string
	for _, e := range ow.Queued {
		replayed = append(replayed, string(e.GetLocker().GetLockerId().GetRawValue()))
	}
	if err := ow.Ack(ctx, ow.Queued...); err != nil {
		t.Fatal(err)
	}
	replayed = append(replayed, got(ow, 0)...)
	if !slices.Equal(replayed, []string{"pub"}) {
		t.Fatalf("replay after downgrade %v", replayed)
	}
	// Downgraded: live owner-only events are withheld too.
	f.write(&k1, 1, 2, "secret2", 2, "secret2-v3", nil)
	expectSilence(t, ow)
	// Re-verified: delivered again.
	f.subscribe(owner, 3, attest{key: &k1, ks: signing.OwnerReadWholeRoom})
	f.write(&k1, 1, 2, "secret2", 3, "secret2-v4", nil)
	if g := got(ow, 1); !slices.Equal(g, []string{"secret2"}) {
		t.Fatalf("re-verified events %v", g)
	}

	// --- version conflicts never reveal owner-only bodies to non-owners.
	{
		c := &roomv1.PostLockerChangeRequest{RoomId: &commonv1.RoomId{RawValue: f.room}, ParentVersion: 1, Locker: sealed("x"),
			LockerId: &commonv1.LockerId{RawValue: []byte("secret2"), Keyspace: ks(2)}}
		resp := &roomv1.PostLockerChangeResponse{}
		if st, _ := rpc(t, srv.URL, "PostLockerChange", c, resp); st != "0" || resp.Result != roomv1.PostLockerChangeResponse_UPDATE_LOCAL_VERSION ||
			resp.ExistingLocker != nil {
			t.Fatalf("non-owner conflict: %s %v", st, resp)
		}
		r := f.write(&k1, 1, 2, "secret2", 1, "stale", nil)
		if r.Result != roomv1.PostLockerChangeResponse_UPDATE_LOCAL_VERSION || r.ExistingLocker == nil {
			t.Fatalf("owner conflict should carry the body: %v", r)
		}
	}

	// --- key ratchet: k1 → k2. New reads need k2; k1 fails.
	if r := f.write(&k1, 1, 2, "secret2", 4, "secret2-v5", &k2); r.Result != roomv1.PostLockerChangeResponse_OK {
		t.Fatalf("ratchet: %v", r)
	}
	if _, st, msg := f.getLocker(f.room, 2, "secret2", attest{sess: owner, key: &k1, ks: 2}); st != "7" || msg != deniedMessage {
		t.Fatalf("old key after ratchet: %s %q", st, msg)
	}
	if r, st, _ := f.getLocker(f.room, 2, "secret2", attest{sess: owner, key: &k2, ks: 2}); st != "0" || r.Locker.GetVersion() != 5 {
		t.Fatalf("new key after ratchet: %s %v", st, r)
	}
}
