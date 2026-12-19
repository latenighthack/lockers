package push

import (
	"context"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	"github.com/latenighthack/lockers/go/internal/store"
)

// OfflineDelivery describes sessions that just had an event accepted into their
// inbox and should also receive a vendor push.
type OfflineDelivery struct {
	// Sessions are the recipients whose inbox acceptance is part of tx.
	Sessions []store.SessionID
	// DeliveryID is the stable upstream event identity. With it a replayed
	// delivery enqueues no second push. Empty means "fire and forget".
	DeliveryID []byte
	// Push is the generic notification text (nil = nothing to send).
	Push *commonv1.Push
	// Cause is a short non-secret label ("room", "broadcast").
	Cause string
	Now   store.UnixMillis
}

// PushPolicy is what the delivery/session layer calls from inside its delivery
// transaction. The returned wake func must be called after the transaction
// commits (nil when nothing was enqueued); push never wakes its workers before
// the work is durable. Service implements it.
type PushPolicy interface {
	OnOfflineDelivery(ctx context.Context, tx store.Tx, d OfflineDelivery) (wake func(), err error)
}

// InboxNotifier lets the session layer announce freshly accepted inbox rows to
// live streams. Broadcast calls it after commit; nil means no live fan-out.
type InboxNotifier interface {
	NotifyInbox(sessions []store.SessionID)
}
