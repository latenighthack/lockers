package delivery

import (
	"bytes"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
	"github.com/latenighthack/lockers/go/internal/gateway"
	"github.com/latenighthack/lockers/go/internal/store"
)

func bigEvent(payload int) *commonv1.Event {
	return &commonv1.Event{EventId: &commonv1.EventId{RawValue: []byte{1}}, RoomId: &commonv1.RoomId{RawValue: []byte{2}},
		Notification: &commonv1.Notification{Payload: &commonv1.Payload{RawValue: make([]byte, payload)}}}
}

func sessions(n, size int) []store.SessionID {
	out := make([]store.SessionID, n)
	for i := range out {
		id := bytes.Repeat([]byte{0xaa}, size)
		id[0], id[1] = byte(i>>8), byte(i)
		out[i] = id
	}
	return out
}

func checkBatches(t *testing.T, batches [][]routed, want int) {
	t.Helper()
	total := 0
	for _, b := range batches {
		req := &sessionv1.PostEventsRequest{}
		var expansion int64
		for _, r := range b {
			req.Groups = append(req.Groups, r.req)
			expansion += r.expansion
			if len(r.req.SessionIds) > gateway.MaxRecipients || proto.Size(r.req) > gateway.MaxEnvelopeBytes {
				t.Fatalf("group exceeds bounds: %d recipients, %d bytes", len(r.req.SessionIds), proto.Size(r.req))
			}
			total += len(r.req.SessionIds)
		}
		if len(b) > gateway.MaxGroupsPerBatch || proto.Size(req) > gateway.MaxEnvelopeBytes || expansion > gateway.MaxBatchExpansionBytes {
			t.Fatalf("batch exceeds bounds: %d groups, %d bytes, %d expansion", len(b), proto.Size(req), expansion)
		}
	}
	if total != want {
		t.Fatalf("recipients %d, want %d", total, want)
	}
}

// DeliveryFrameBoundsTest: 1024 recipients with 128-byte ids and a near-envelope
// event split into requests that each fit one frame.
func TestChunkNearEnvelopeEvent(t *testing.T) {
	ev := bigEvent(gateway.MaxEnvelopeBytes - 64*1024)
	ids := sessions(1024, 128)
	reqs, err := chunkRecipients(ev, proto.Size(ev), ids)
	if err != nil {
		t.Fatal(err)
	}
	if len(reqs) < 2 {
		t.Fatalf("want a split, got %d requests", len(reqs))
	}
	batches := batchRequests(reqs)
	if len(batches) != len(reqs) {
		t.Fatalf("near-envelope groups must travel alone: %d batches for %d groups", len(batches), len(reqs))
	}
	checkBatches(t, batches, 1024)
}

// Small events pack many recipients per request and many requests per batch.
func TestChunkRecipientCountBound(t *testing.T) {
	ev := bigEvent(16)
	ids := sessions(3000, 128)
	reqs, err := chunkRecipients(ev, proto.Size(ev), ids)
	if err != nil {
		t.Fatal(err)
	}
	if len(reqs) != 3 || len(reqs[0].req.SessionIds) != gateway.MaxRecipients {
		t.Fatalf("requests %d", len(reqs))
	}
	checkBatches(t, batchRequests(reqs), 3000)
}

// InboxByteAdmissionTest: recipient expansion splits batches at 64 MiB.
func TestBatchExpansionBound(t *testing.T) {
	ev := bigEvent(1 << 20) // 1 MiB event: ~2 MiB expansion per recipient
	ids := sessions(100, 16)
	reqs, err := chunkRecipients(ev, proto.Size(ev), ids)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range reqs {
		if r.expansion > gateway.MaxBatchExpansionBytes {
			t.Fatalf("request expansion %d", r.expansion)
		}
	}
	checkBatches(t, batchRequests(reqs), 100)
}

// A single recipient that cannot fit one frame is a permanent failure.
func TestChunkUnfittableRecipient(t *testing.T) {
	ev := bigEvent(gateway.MaxEnvelopeBytes)
	if _, err := chunkRecipients(ev, proto.Size(ev), sessions(1, 16)); !errors.As(err, &errFrame{}) {
		t.Fatalf("got %v", err)
	}
}

func TestBackoff(t *testing.T) {
	for attempts, want := range map[int32]int64{0: 100, 1: 200, 3: 800, 8: 25_600, 9: 25_600, 50: 25_600} {
		if got := backoff(attempts); got != want {
			t.Fatalf("backoff(%d) = %d, want %d", attempts, got, want)
		}
	}
}
