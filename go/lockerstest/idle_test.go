package lockerstest_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	"github.com/latenighthack/lockers/go/internal/testkit"
	"github.com/latenighthack/lockers/go/lockerstest"
)

// WaitIdle is a barrier over the host's asynchronous delivery: once it returns,
// a write made while the subscriber was offline is already in its inbox, so the
// next Open replays it in the open reply itself.
func TestWaitIdleCoversDelivery(t *testing.T) {
	s := lockerstest.Start(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := s.WaitIdle(ctx); err != nil {
		t.Fatalf("idle after start: %v", err)
	}

	room := []byte("wait-idle-room")
	client := testkit.NewWireSession(t)
	w, err := client.Create(ctx, s.URL)
	if err != nil {
		t.Fatal(err)
	}
	if r, err := client.Subscribe(t, ctx, s.URL, room, 1, s.Clock.Now()); err != nil || r.Result != roomv1.SubscriptionResponse_OK {
		t.Fatalf("subscribe %v %v", r, err)
	}
	w.Close()
	if err := lockerstest.WaitIdle(ctx, s.Host); err != nil {
		t.Fatal(err)
	}

	if r, err := testkit.PostLocker(ctx, s.URL, room, []byte("a"), 0, []byte("offline"), []byte("wait-idle-write-0001"), nil); err != nil ||
		r.Result != roomv1.PostLockerChangesResponse_OK {
		t.Fatalf("write %v %v", r, err)
	}
	if err := lockerstest.WaitIdle(ctx, s.Host); err != nil {
		t.Fatal(err)
	}

	w2, err := client.Open(ctx, s.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	found := false
	for _, ev := range w2.Queued {
		if l := ev.GetLocker(); l != nil && bytes.Equal(l.GetLocker().GetOpen().GetEncodedPayload(), []byte("offline")) {
			found = true
		}
	}
	if !found {
		t.Fatalf("the offline write was not queued by the time WaitIdle returned (%d queued)", len(w2.Queued))
	}
}

func TestWaitIdleHonoursContext(t *testing.T) {
	s := lockerstest.Start(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.WaitIdle(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled context: got %v", err)
	}
}
