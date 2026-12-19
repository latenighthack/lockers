package lockers

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/testkit"
)

// TestClusterOwnerOnlyAcrossNodes: the owner-only policy holds on every
// node. Room writes reaching a non-owner are forwarded (fwd) with the full
// request and enforced by the owning node (a forwarded conflict never
// reveals an owner-only body to a non-owner); reads are served by any node
// from the shared store and enforced there.
func TestClusterOwnerOnlyAcrossNodes(t *testing.T) {
	c := newClHarnessWith(t, &clHarness{access: func(_ []byte, keyspace int32) Access {
		if keyspace == 2 {
			return AccessOwnerOnly
		}
		return AccessOpen
	}}, "a", "b")
	ctx := context.Background()
	room := c.roomOwnedBy("a")
	edge := c.nodes["b"].h.room // not the room's owner: writes forward to a
	k1 := testkit.NewKey(t)
	id := &commonv1.LockerId{RawValue: []byte("secret"), Keyspace: &commonv1.LockerKeyspace{Value: 2}}

	write := func(req *roomv1.PostLockerChangeRequest) *roomv1.PostLockerChangeResponse {
		t.Helper()
		var out *roomv1.PostLockerChangeResponse
		testkit.Eventually(t, "forwarded write", func() bool {
			r, err := edge.PostLockerChange(ctx, req)
			if err != nil || r.Result == roomv1.PostLockerChangeResponse_NOT_OWNER {
				return false
			}
			out = r
			return true
		})
		return out
	}
	payload := []byte("owner data")
	locker := &commonv1.Locker{Sealed: &commonv1.Locker_SealedLocker{Payload: &commonv1.SealedPayload{
		Enclosure: &commonv1.SealedPayload_Enclosure{InnerPayload: payload}}}}
	if r := write(&roomv1.PostLockerChangeRequest{RoomId: &commonv1.RoomId{RawValue: room}, LockerId: id, Locker: locker}); r.Result != roomv1.PostLockerChangeResponse_OK {
		t.Fatalf("seed: %v", r)
	}
	lock, err := edge.LockLocker(ctx, &roomv1.LockLockerRequest{RoomId: &commonv1.RoomId{RawValue: room}, Grant: &commonv1.LockGrant{
		Scope: &commonv1.LockScope{Kind: commonv1.LockScopeKind_LOCK_SCOPE_ROOM}, PublicKey: &commonv1.Secp256R1Key_PublicKey{RawValue: k1.Public()}}})
	if err != nil || lock.Result != roomv1.LockLockerResponse_OK {
		t.Fatalf("lock: %v %v", lock, err)
	}

	// A forwarded stale write: unsigned → no body; owner-signed → body.
	stale := &roomv1.PostLockerChangeRequest{RoomId: &commonv1.RoomId{RawValue: room}, LockerId: id, Locker: locker}
	if r := write(stale); r.Result != roomv1.PostLockerChangeResponse_UPDATE_LOCAL_VERSION || r.ExistingLocker != nil {
		t.Fatalf("non-owner forwarded conflict: %v", r)
	}
	stale.WriteSignature = &commonv1.Signature{SigningVersion: 2, Signature: k1.Sign(signing.WriteContextV2(room,
		signing.LockerID{Raw: id.RawValue, Keyspace: 2}, 0, 1, signing.ContentHash(payload), nil))}
	if r := write(stale); r.Result != roomv1.PostLockerChangeResponse_UPDATE_LOCAL_VERSION || r.ExistingLocker == nil {
		t.Fatalf("owner forwarded conflict: %v", r)
	}

	// Reads on both nodes: denied without, served with the attestation.
	s := c.newSession("owner")
	for _, name := range []string{"a", "b"} {
		svc := c.nodes[name].h.room
		if _, err := svc.GetLocker(ctx, &roomv1.GetLockerRequest{RoomId: &commonv1.RoomId{RawValue: room}, LockerId: id}); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("%s anonymous read: %v", name, err)
		}
		n := make([]byte, 32)
		_, _ = rand.Read(n)
		req := &roomv1.GetLockerRequest{RoomId: &commonv1.RoomId{RawValue: room}, LockerId: id, SessionId: s.sid(),
			OwnerAttestation: k1.OwnerAttestation(room, 2, s.id, n)}
		req.Proof = s.key.ProofWithNonce(t, signing.OpGetLocker, req, time.Now().UnixMilli(), n)
		r, err := svc.GetLocker(ctx, req)
		if err != nil || r.Locker.GetVersion() != 1 {
			t.Fatalf("%s owner read: %v %v", name, r, err)
		}
	}
}
