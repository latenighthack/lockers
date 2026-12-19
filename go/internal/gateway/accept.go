// Package gateway ports the session-gateway side of Kotlin delivery:
// SessionServiceImpl.postEvents/postEvent/enqueueEvent (durable inbox
// acceptance, then live notification and push hand-off), the SessionGateway
// service and its admission bounds, and the RemoteGateway seam used to reach
// peers.
package gateway

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
	"github.com/latenighthack/lockers/go/internal/push"
	"github.com/latenighthack/lockers/go/internal/session"
	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/store"
)

// Protocol bounds (Kotlin ProtocolValidation / InboxAdmission).
const (
	MaxRecipients          = 1024
	MaxEnvelopeBytes       = 8 * 1024 * 1024
	MaxGroupsPerBatch      = 64
	MaxBatchExpansionBytes = 64 << 20
	maxNotificationBytes   = 64 * 1024
	maxPushTitleBytes      = 512
	maxPushBodyBytes       = 4096
)

// Result is a PostEventResponse result.
type Result = sessionv1.PostEventResponse_Result

const (
	ResultOK                = sessionv1.PostEventResponse_OK
	ResultRetryRouting      = sessionv1.PostEventResponse_RETRY_ROUTING
	ResultInvalid           = sessionv1.PostEventResponse_INVALID
	ResultUnknownSession    = sessionv1.PostEventResponse_UNKNOWN_SESSION
	ResultResourceExhausted = sessionv1.PostEventResponse_RESOURCE_EXHAUSTED
	ResultUnknownError      = sessionv1.PostEventResponse_UNKNOWN_ERROR
)

// PushPolicy is the push hook of the delivery path (push.PushPolicy,
// implemented by push.Service). AcceptTx calls OnOfflineDelivery inside the
// inbox acceptance transaction, after the inbox rows are written, for the newly
// inserted recipients without a live stream on this node; durable push work
// thus commits atomically with the inbox rows it notifies about (Kotlin
// pushDelivery.outbox.commit inside the session-authority transaction). The
// returned wake runs from Outcome.AfterCommit.
//
// The policy is applied independently of the delivery outcome: an error is
// counted and dropped and never fails or rolls back the inbox write (store
// operations are individually atomic, so a failed one leaves nothing behind).
type PushPolicy = push.PushPolicy

// Acceptor accepts events into session inboxes on this node.
type Acceptor struct {
	Hub     *session.Hub
	Metrics session.Metrics
	Logger  *slog.Logger
	push    atomic.Pointer[pushHolder]
}

type pushHolder struct{ p PushPolicy }

// SetPush installs (or, with nil, removes) the push policy. Safe to call while
// the acceptor serves.
func (a *Acceptor) SetPush(p PushPolicy) {
	if p == nil {
		a.push.Store(nil)
		return
	}
	a.push.Store(&pushHolder{p})
}

// NotifyInbox implements push.InboxNotifier: rows accepted outside this
// package (broadcast) wake the sessions' live streams, which replay them from
// the durable inbox.
func (a *Acceptor) NotifyInbox(sessions []store.SessionID) {
	if a.Hub == nil {
		return
	}
	for _, sid := range sessions {
		a.Hub.CatchUp(sid)
	}
}

var _ push.InboxNotifier = (*Acceptor)(nil)

// DeliveryID is the stable push identity of a room event: the room
// (length-prefixed) and event id, so a retried delivery enqueues no second
// push while equal event ids in different rooms stay distinct.
func DeliveryID(room store.RoomID, event store.EventID) []byte {
	out := make([]byte, 0, 2+len(room)+len(event))
	out = append(out, byte(len(room)>>8), byte(len(room)))
	out = append(out, room...)
	return append(out, event...)
}

// Outcome is the result of AcceptTx.
type Outcome struct {
	Result Result
	// Accepted are the distinct, live recipients (newly inserted or already
	// pending/received); revoked sessions and non-members are discarded.
	Accepted []store.SessionID
	// Inserted are the recipients whose inbox row was created now.
	Inserted []store.SessionID
	entry    store.InboxEntry
	dups     []store.SessionID
	hub      *session.Hub
	wake     func()
	metrics  session.Metrics
}

// MetricMisses counts recipients a delivery could not hand to a live stream:
// reason offline (accepted into the durable inbox for a session with no
// stream on this node), unreachable (peer gateway connect failed), busy (the
// destination's call slots were exhausted) or call_failed (PostEvents
// failed). Inbox rows stay durable in every case. Never labelled by session.
const MetricMisses = "lockers.gateway.misses"

// AfterCommit hands the committed rows to live streams. Call it only after
// the transaction that ran AcceptTx committed.
func (o *Outcome) AfterCommit() {
	if o == nil {
		return
	}
	if o.wake != nil {
		o.wake()
	}
	if o.hub == nil {
		return
	}
	misses := 0
	for _, sid := range o.Inserted {
		e := o.entry
		e.Session = sid
		if !o.hub.Live(sid) {
			misses++
		}
		o.hub.Deliver(sid, e)
	}
	if misses > 0 && o.metrics != nil {
		for range misses {
			o.metrics.Inc(MetricMisses, "reason", "offline")
		}
	}
	for _, sid := range o.dups {
		o.hub.CatchUp(sid)
	}
}

// Encode is the canonical inbox payload of an event.
func Encode(ev *commonv1.Event) ([]byte, error) {
	return proto.MarshalOptions{Deterministic: true}.Marshal(ev)
}

// ValidNotification is ProtocolValidation.notification.
func ValidNotification(n *commonv1.Notification) bool {
	return n == nil || proto.Size(n) <= maxNotificationBytes &&
		len(n.GetPush().GetTitle()) <= maxPushTitleBytes && len(n.GetPush().GetBody()) <= maxPushBodyBytes
}

// ValidEvent is ProtocolValidation.event. Divergence: Kotlin additionally
// checks LockerEnvelope.isSupported for the embedded locker; envelope
// validation belongs to the room write path, which already validated it.
func ValidEvent(ev *commonv1.Event) bool {
	if ev == nil || !signing.ValidIdentity(ev.GetEventId().GetRawValue()) || ev.GetRoomId() == nil || ev.GetRoomSequence() < 0 ||
		proto.Size(ev) > MaxEnvelopeBytes-16*1024 || !ValidNotification(ev.GetNotification()) {
		return false
	}
	if room := ev.GetRoomId().GetRawValue(); len(room) > 0 && !signing.ValidRoom(room) {
		return false
	}
	if l := ev.GetLocker(); l != nil {
		return signing.ValidIdentity(l.GetLockerId().GetRawValue()) && l.GetVersion() >= 0
	}
	return true
}

// ValidRecipients checks a recipient list's count and identities.
func ValidRecipients(ids []*commonv1.SessionId) bool {
	if len(ids) > MaxRecipients {
		return false
	}
	for _, id := range ids {
		if !signing.ValidIdentity(id.GetRawValue()) {
			return false
		}
	}
	return true
}

// Distinct returns the recipients' raw ids with aliases (equal raw value,
// different unknown fields) collapsed, in first-seen order.
func Distinct(ids []*commonv1.SessionId) []store.SessionID {
	seen := map[string]bool{}
	out := make([]store.SessionID, 0, len(ids))
	for _, id := range ids {
		raw := id.GetRawValue()
		if !seen[string(raw)] {
			seen[string(raw)] = true
			out = append(out, append(store.SessionID{}, raw...))
		}
	}
	return out
}

// AcceptTx is SessionServiceImpl.enqueueEvent's durable part: fan one event
// into each recipient's inbox inside tx, atomically for the group. Unknown
// recipients reject the whole group; revoked recipients are an accepted
// discard. A retried identity with the same bytes is a duplicate (never
// re-inserted, even after ACK, and never re-pushed); with different bytes it
// is INVALID. Rejections are reported in Outcome.Result with a nil error and
// leave tx usable; a non-nil error is a storage failure.
func (a *Acceptor) AcceptTx(ctx context.Context, tx store.Tx, now store.UnixMillis, sessions []store.SessionID, ev *commonv1.Event, encoded []byte) (*Outcome, error) {
	outs, err := a.AcceptManyTx(ctx, tx, now, []Delivery{{Event: ev, Encoded: encoded, Sessions: sessions}})
	if err != nil {
		return nil, err
	}
	return outs[0], nil
}

// Delivery is one event and its recipients for AcceptManyTx.
type Delivery struct {
	Event    *commonv1.Event
	Encoded  []byte // Encode(Event); computed when nil
	Sessions []store.SessionID
}

// AcceptManyTx is AcceptTx for several events in one inbox batch (one
// AcceptInboxBatch call): the whole batch is accepted or rejected together,
// so a rejection reports the same non-OK Result on every outcome. Outcomes
// are in delivery order; run their AfterCommit in that order so each
// session's live stream sees the events in the order given.
func (a *Acceptor) AcceptManyTx(ctx context.Context, tx store.Tx, now store.UnixMillis, ds []Delivery) ([]*Outcome, error) {
	outs := make([]*Outcome, len(ds))
	type span struct{ from, to int }
	spans := make([]span, len(ds))
	var items []store.InboxItem
	reject := func(r Result) []*Outcome {
		for i := range outs {
			outs[i] = &Outcome{Result: r, hub: a.Hub, metrics: a.metrics()}
		}
		return outs
	}
	for i, d := range ds {
		outs[i] = &Outcome{Result: ResultOK, hub: a.Hub, metrics: a.metrics()}
		if len(d.Sessions) == 0 {
			spans[i] = span{len(items), len(items)}
			continue
		}
		if d.Encoded == nil {
			enc, err := Encode(d.Event)
			if err != nil {
				return reject(ResultInvalid), nil
			}
			ds[i].Encoded = enc
		}
		ev := d.Event
		room := store.RoomID(ev.GetRoomId().GetRawValue())
		seq := store.RoomSeq(ev.GetRoomSequence())
		eid := store.EventID(ev.GetEventId().GetRawValue())
		from := len(items)
		for _, sid := range d.Sessions {
			items = append(items, store.InboxItem{Session: sid, Event: eid, Room: room, Seq: seq, Payload: ds[i].Encoded})
		}
		spans[i] = span{from, len(items)}
	}
	if len(items) == 0 {
		return outs, nil
	}
	res, err := tx.AcceptInboxBatch(items, now)
	switch {
	case err == nil:
	case errors.Is(err, store.ErrUnknownSession):
		return reject(ResultUnknownSession), nil
	case errors.Is(err, store.ErrIdentityReuse), errors.Is(err, store.ErrInvalid):
		return reject(ResultInvalid), nil
	case errors.Is(err, store.ErrQuota):
		return reject(ResultResourceExhausted), nil
	default:
		return nil, err
	}
	owner := make([]int, len(items))
	for i, sp := range spans {
		for j := sp.from; j < sp.to; j++ {
			owner[j] = i
		}
	}
	for _, j := range res.Accepted {
		o := outs[owner[j]]
		o.Inserted = append(o.Inserted, items[j].Session)
		o.Accepted = append(o.Accepted, items[j].Session)
	}
	for _, j := range res.Duplicates {
		o := outs[owner[j]]
		o.dups = append(o.dups, items[j].Session)
		o.Accepted = append(o.Accepted, items[j].Session)
	}
	h := a.push.Load()
	for i, d := range ds {
		out, ev := outs[i], d.Event
		if spans[i].from == spans[i].to {
			continue
		}
		room := store.RoomID(ev.GetRoomId().GetRawValue())
		eid := store.EventID(ev.GetEventId().GetRawValue())
		out.entry = store.InboxEntry{Event: eid, Room: room, Seq: store.RoomSeq(ev.GetRoomSequence()), Payload: d.Encoded, AcceptedAt: now}
		if h != nil && len(out.Inserted) > 0 && ev.GetNotification().GetPush() != nil {
			var offline []store.SessionID
			for _, sid := range out.Inserted {
				if a.Hub == nil || !a.Hub.Live(sid) {
					offline = append(offline, sid)
				}
			}
			if len(offline) > 0 {
				wake, err := h.p.OnOfflineDelivery(ctx, tx, push.OfflineDelivery{Sessions: offline, DeliveryID: DeliveryID(room, eid),
					Push: ev.GetNotification().GetPush(), Cause: "room", Now: now})
				if err != nil {
					a.metrics().Inc("lockers.session.push.enqueue.failures")
					a.logger().Warn("push enqueue failed after durable inbox acceptance", "error", err)
				}
				out.wake = wake
			}
		}
		a.metrics().Observe("lockers.session.inbox.saves", float64(len(out.Inserted)))
	}
	return outs, nil
}

func (a *Acceptor) metrics() session.Metrics {
	if a.Metrics == nil {
		return session.NoopMetrics
	}
	return a.Metrics
}

func (a *Acceptor) logger() *slog.Logger {
	if a.Logger == nil {
		return slog.Default()
	}
	return a.Logger
}

// Client is a session gateway as seen by the delivery worker: this node's
// Service, or a peer reached over the privileged RPC surface.
type Client interface {
	PostEvents(ctx context.Context, req *sessionv1.PostEventsRequest) (*sessionv1.PostEventsResponse, error)
	PostEvent(ctx context.Context, req *sessionv1.PostEventRequest) (*sessionv1.PostEventResponse, error)
}

// RemoteGateway connects to a peer node's gateway (Kotlin RemoteGateway).
// Cluster mode supplies an HTTP implementation with the peer token; it
// returns nil when the node is unreachable.
type RemoteGateway interface {
	Connect(ctx context.Context, node, addr string) (Client, error)
}
