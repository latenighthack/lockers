package lockers_test

import (
	"context"
	"testing"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	"github.com/latenighthack/lockers/go/internal/testkit"
	"github.com/latenighthack/lockers/go/lockers"
	"github.com/latenighthack/lockers/go/lockerstest"
)

// postOne writes one locker and returns "0" when accepted, the grpc status when
// the call failed, or the response result name when the write was refused.
func postOne(t *testing.T, base string, room []byte, n byte) string {
	t.Helper()
	req := &roomv1.PostLockerChangesRequest{RoomId: &commonv1.RoomId{RawValue: room}, WriteRequestId: []byte{n, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
		Changes: []*roomv1.PostLockerChangeRequest{{LockerId: &commonv1.LockerId{RawValue: []byte{n}}, Locker: testkit.OpenLocker([]byte("x"))}}}
	resp := &roomv1.PostLockerChangesResponse{}
	st, err := testkit.Call(context.Background(), base, "room.v1.Room", "PostLockerChanges", req, resp)
	if err != nil {
		t.Fatal(err)
	}
	if st == "0" && resp.Result != roomv1.PostLockerChangesResponse_OK {
		return resp.Result.String() // a refusal carried in the response, as Kotlin does
	}
	return st
}

// TestConfiguredQuotaTakesEffect proves a Limits field reaches the store: with
// MaxLockersPerRoom 2 the third locker of a room is refused with
// refused, while another room and the default host are unaffected.
func TestConfiguredQuotaTakesEffect(t *testing.T) {
	room := []byte("quota-room-a")
	capped := lockerstest.Start(t, lockerstest.WithConfig(func(c *lockers.Config) {
		c.Limits.MaxLockersPerRoom = 2
		c.Limits.RoomWritesPerSecond = -1 // keep the rate limiter out of the way
	}))
	for n := byte(1); n <= 2; n++ {
		if st := postOne(t, capped.URL, room, n); st != "0" {
			t.Fatalf("locker %d: grpc-status %s", n, st)
		}
	}
	if st := postOne(t, capped.URL, room, 3); st == "0" {
		t.Fatal("third locker over the quota was accepted")
	} else {
		t.Logf("third locker refused: %s", st)
	}
	if st := postOne(t, capped.URL, []byte("quota-room-b"), 1); st != "0" {
		t.Fatalf("a different room has its own quota: grpc-status %s", st)
	}
	def := lockerstest.Start(t)
	for n := byte(1); n <= 3; n++ {
		if st := postOne(t, def.URL, room, n); st != "0" {
			t.Fatalf("default host locker %d: grpc-status %s", n, st)
		}
	}
}

// TestConfiguredWriteRate proves RoomWriteBurst / RoomWritesPerSecond are live
// and that a negative rate disables the limiter.
func TestConfiguredWriteRate(t *testing.T) {
	room := []byte("rate-room")
	limited := lockerstest.Start(t, lockerstest.WithConfig(func(c *lockers.Config) {
		c.Limits.RoomWriteBurst, c.Limits.RoomWritesPerSecond = 2, 1
	}))
	var refused int
	for n := byte(1); n <= 10; n++ {
		switch st := postOne(t, limited.URL, room, n); st {
		case "0":
		default:
			refused++ // UNKNOWN_ERROR: the per-room write limiter
		}
	}
	if refused == 0 {
		t.Fatal("burst 2 at 1/s must refuse part of 10 back-to-back writes")
	}
	off := lockerstest.Start(t, lockerstest.WithConfig(func(c *lockers.Config) { c.Limits.RoomWritesPerSecond = -1 }))
	for n := byte(1); n <= 200; n++ {
		if st := postOne(t, off.URL, room, n); st != "0" {
			t.Fatalf("limiter disabled but write %d got grpc-status %s", n, st)
		}
	}
}
