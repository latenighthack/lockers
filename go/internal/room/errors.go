package room

import (
	"errors"


	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/latenighthack/lockers/go/internal/store"
)

func invalidArgument(msg string) error { return status.Error(codes.InvalidArgument, msg) }

// protocolCapacityExceeded is Kotlin protocolCapacityExceeded (OUT_OF_RANGE).
func protocolCapacityExceeded(msg string) error { return status.Error(codes.OutOfRange, msg) }

// namespaceExhausted is Kotlin namespaceExhausted (FAILED_PRECONDITION).
func namespaceExhausted(msg string) error { return status.Error(codes.FailedPrecondition, msg) }

func resourceExhausted(msg string) error { return status.Error(codes.ResourceExhausted, msg) }

func dataLoss(msg string) error { return status.Error(codes.DataLoss, msg) }

const (
	msgEnvelope              = "Complete response exceeds transport envelope"
	msgLockerNamespace       = "Permanent locker namespace exhausted"
	msgRoomLockerNamespace   = "Room locker namespace exhausted"
	msgLockNamespace         = "Permanent lock history namespace exhausted"
	msgHistoricalLocks       = "Historical room lock set exceeds finite capacity"
	msgHistoricalSubs        = "Historical subscription set exceeds finite capacity"
	msgSubscriptionCapacity  = "Subscription capacity exhausted"
	msgIntentNamespace       = "Subscription intent identity namespace exhausted; replace the session or perform trusted namespace maintenance"
	msgIntentReused          = "Subscription intent revision reused for a different desired state"
	msgSnapshotLease         = "Snapshot lease capacity exhausted"
	msgRoomDeliveryCapacity  = "Room delivery capacity exceeded"
	msgGlobalDeliveryCapcity = "Global delivery capacity exceeded"
	msgClaimNamespace        = "Permanent room claim namespace exhausted"
)

// rejected carries a response out of a store transaction so the transaction
// rolls back (Kotlin BatchRejected).
type rejected struct{ response any }

func (rejected) Error() string { return "room: request rejected" }

func reject(resp any) error { return rejected{response: resp} }

// asRejected extracts a rejected response.
func asRejected(err error) (any, bool) {
	var r rejected
	if errors.As(err, &r) {
		return r.response, true
	}
	return nil, false
}

// storeStatus maps store errors that escape a room operation to the Kotlin wire
// status. Callers handle ownership, conflicts and replay themselves.
func storeStatus(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	var q *store.QuotaError
	if errors.As(err, &q) {
		switch q.Limit {
		case "lockers":
			return namespaceExhausted(msgLockerNamespace)
		case "lockers per room":
			return namespaceExhausted(msgRoomLockerNamespace)
		case "locks", "locks per room":
			return namespaceExhausted(msgLockNamespace)
		case "historical room lock set":
			return protocolCapacityExceeded(msgHistoricalLocks)
		case "historical room subscription set", "historical session subscription set":
			return protocolCapacityExceeded(msgHistoricalSubs)
		case "subscriptions":
			return resourceExhausted(msgSubscriptionCapacity)
		case "subscription intents":
			return namespaceExhausted(msgIntentNamespace)
		case "snapshot leases":
			return resourceExhausted(msgSnapshotLease)
		case "retained work per lane":
			// Kotlin check() → IllegalStateException → INTERNAL on the wire.
			return status.Error(codes.Internal, msgRoomDeliveryCapacity)
		case "retained work":
			return status.Error(codes.Internal, msgGlobalDeliveryCapcity)
		}
		return status.Error(codes.ResourceExhausted, "Capacity exhausted")
	}
	switch {
	case errors.Is(err, store.ErrNotMember):
		return status.Error(codes.PermissionDenied, "Not a room member")
	case errors.Is(err, store.ErrCommitUncertain):
		return status.Error(codes.Unavailable, "Write outcome uncertain; reconcile by write request identity")
	}
	return status.Error(codes.Internal, "Internal server error")
}
