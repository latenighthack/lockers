package delivery

import (
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
	"github.com/latenighthack/lockers/go/internal/gateway"
	"github.com/latenighthack/lockers/go/internal/store"
)

// routed is one PostEventRequest with its durable expansion cost.
type routed struct {
	req       *sessionv1.PostEventRequest
	expansion int64
}

// errFrame is returned when a single recipient cannot fit a protocol frame.
type errFrame struct{}

func (errFrame) Error() string { return "delivery recipient cannot fit the gateway protocol frame" }

// chunkRecipients splits one event's recipients into complete protocol-sized
// PostEventRequests (DeliveryWorker: at most MAX_RECIPIENTS sessions, one
// envelope of bytes, and 64 MiB of recipient expansion each).
func chunkRecipients(ev *commonv1.Event, eventBytes int, sessions []store.SessionID) ([]routed, error) {
	base := int64(proto.Size(&sessionv1.PostEventRequest{Event: ev})) + 16
	budget := int64(gateway.MaxEnvelopeBytes)
	var out []routed
	var chunk []*commonv1.SessionId
	bytes, expansion := base, int64(0)
	for _, sid := range sessions {
		id := &commonv1.SessionId{RawValue: sid}
		encoded := proto.Size(id)
		sessionBytes := int64(encoded) + 8
		cost := store.RecipientExpansionBytes(eventBytes, encoded)
		if base+sessionBytes > budget || cost > gateway.MaxBatchExpansionBytes {
			return nil, errFrame{}
		}
		if len(chunk) > 0 && (len(chunk) == gateway.MaxRecipients || bytes+sessionBytes > budget || expansion+cost > gateway.MaxBatchExpansionBytes) {
			out = append(out, routed{&sessionv1.PostEventRequest{SessionIds: chunk, Event: ev}, expansion})
			chunk, bytes, expansion = nil, base, 0
		}
		chunk = append(chunk, id)
		bytes += sessionBytes
		expansion += cost
	}
	if len(chunk) > 0 {
		out = append(out, routed{&sessionv1.PostEventRequest{SessionIds: chunk, Event: ev}, expansion})
	}
	return out, nil
}

// batchRequests packs routed requests into PostEvents batches of at most 64
// groups, one envelope and 64 MiB of expansion.
func batchRequests(items []routed) [][]routed {
	var batches [][]routed
	var bytes int
	var expansion int64
	for _, it := range items {
		size := proto.Size(it.req) + 16
		if len(batches) == 0 || len(batches[len(batches)-1]) == gateway.MaxGroupsPerBatch ||
			bytes+size > gateway.MaxEnvelopeBytes || expansion+it.expansion > gateway.MaxBatchExpansionBytes {
			batches = append(batches, nil)
			bytes, expansion = 0, 0
		}
		batches[len(batches)-1] = append(batches[len(batches)-1], it)
		bytes += size
		expansion += it.expansion
	}
	return batches
}
