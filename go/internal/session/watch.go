package session

import (
	"context"
	"errors"
	"io"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/store"
)

// watch is one attached WatchSession stream. Only run's goroutine sends.
type watch struct {
	s      *Service
	stream sessionv1.Session_WatchSessionServer
	l      *live
	sid    store.SessionID
	// delivered holds identities sent on this stream and not yet ACKed
	// (Kotlin pendingDelivered). An old unacknowledged event must never be
	// re-sent after newer events are ACKed, so entries leave only on ACK or
	// when proven no longer pending.
	delivered map[string]struct{}

	// inflight is the delivery window: events sent on this stream and not yet
	// acknowledged, with the frames and bytes they occupy. When it is full,
	// events stay in the durable inbox (backlog) and are sent as acks arrive.
	inflight     map[string]*inflightEvent
	frames       int
	inflightSize int
	// backlog: the inbox may hold rows not yet sent because the window was
	// full. resume is a cursor before which everything is sent or skipped
	// (nil: rescan from the start).
	backlog bool
	resume  *store.InboxCursor
}

type inflightEvent struct {
	frame *inflightFrame
	size  int
}

type inflightFrame struct{ remaining int }

func (w *watch) full() bool {
	f := w.s.cfg.InFlight
	return w.frames >= f.Frames || len(w.inflight) >= f.Events || w.inflightSize >= f.Bytes
}

// release removes id from the window.
func (w *watch) release(id string) {
	ev, ok := w.inflight[id]
	if !ok {
		return
	}
	delete(w.inflight, id)
	w.inflightSize -= ev.size
	if ev.frame.remaining--; ev.frame.remaining == 0 {
		w.frames--
	}
}

var (
	errInvalidAck   = status.Error(codes.InvalidArgument, "Invalid session acknowledgement frame")
	errEventTooBig  = status.Error(codes.OutOfRange, "Inbox event exceeds envelope capacity")
	errTrackingFull = status.Error(codes.ResourceExhausted, "Pending stream delivery tracking exceeds inbox capacity")
)

func (w *watch) run(ctx context.Context, open *sessionv1.WatchSessionResponse_Open) error {
	reqs := make(chan *sessionv1.WatchSessionRequest)
	recvErr := make(chan error, 1)
	quit := make(chan struct{})
	defer close(quit)
	go func() {
		for {
			m, err := w.stream.Recv()
			if err != nil {
				recvErr <- err
				return
			}
			select {
			case reqs <- m:
			case <-quit:
				return
			}
		}
	}()

	// The opening snapshot precedes every other response, including pongs.
	if err := w.replay(ctx, open); err != nil {
		return err
	}
	for {
		select {
		case <-w.l.done:
			// Destroyed (here or on another node), superseded by a newer
			// stream, or host shutdown.
			return nil
		case <-ctx.Done():
			return context.Cause(ctx)
		case err := <-recvErr:
			if errors.Is(err, io.EOF) {
				// Half-close: the client sends no more requests; live
				// delivery continues until the socket closes.
				reqs, recvErr = nil, nil
				continue
			}
			return err
		case m := <-reqs:
			done, err := w.handle(ctx, m)
			if done || err != nil {
				return err
			}
		case <-w.l.signal:
			entries, replay := w.l.take()
			var err error
			if replay {
				// A full live queue or a duplicate that may name an
				// undelivered row: recover from the durable inbox.
				w.resume = nil
				err = w.replay(ctx, nil)
			} else {
				err = w.sendLive(ctx, entries)
			}
			if err != nil {
				return err
			}
		}
	}
}

func (w *watch) handle(ctx context.Context, m *sessionv1.WatchSessionRequest) (done bool, err error) {
	switch r := m.GetRequest().(type) {
	case *sessionv1.WatchSessionRequest_Ping_:
		return false, w.stream.Send(&sessionv1.WatchSessionResponse{Response: &sessionv1.WatchSessionResponse_Pong_{Pong: &sessionv1.WatchSessionResponse_Pong{}}})
	case *sessionv1.WatchSessionRequest_Ack_:
		return false, w.ack(ctx, m, r.Ack)
	default:
		// Create/Open after initialisation, or an empty frame: close.
		return true, nil
	}
}

func (w *watch) ack(ctx context.Context, m *sessionv1.WatchSessionRequest, ack *sessionv1.WatchSessionRequest_Ack) error {
	acks := ack.GetAcks()
	if len(acks) > MaxAcksPerFrame || proto.Size(m) > MaxAckFrameBytes {
		return errInvalidAck
	}
	ids := make([]store.EventID, 0, len(acks))
	seen := map[string]bool{}
	for _, a := range acks {
		id := a.GetEventId().GetRawValue()
		if !signing.ValidIdentity(id) || a.GetRoomId() == nil || len(a.GetRoomId().GetRawValue()) > signing.MaxIDBytes {
			return errInvalidAck
		}
		if !seen[string(id)] {
			seen[string(id)] = true
			ids = append(ids, store.EventID(id))
		}
	}
	if err := w.s.cfg.Store.InTx(ctx, func(tx store.Tx) error {
		_, err := tx.Ack(w.sid, ids)
		return err
	}); err != nil {
		if errors.Is(err, store.ErrInvalid) {
			return errInvalidAck
		}
		w.s.cfg.Logger.Warn("session ack failed", "error", err)
		return status.Error(codes.Unavailable, "session acknowledgement failed")
	}
	for _, id := range ids {
		delete(w.delivered, string(id))
		w.release(string(id))
	}
	w.s.cfg.Metrics.Observe("lockers.session.inbox.deletes", float64(len(ids)))
	confirmed := make([]*sessionv1.EventAck, 0, len(acks))
	for _, a := range acks {
		confirmed = append(confirmed, &sessionv1.EventAck{RoomId: a.GetRoomId(), EventId: a.GetEventId()})
	}
	if err := w.stream.Send(&sessionv1.WatchSessionResponse{Response: &sessionv1.WatchSessionResponse_Ack_{
		Ack: &sessionv1.WatchSessionResponse_Ack{ConfirmedAcks: confirmed}}}); err != nil {
		return err
	}
	if w.backlog && !w.full() {
		return w.replay(ctx, nil)
	}
	return nil
}

// replay sends every pending inbox row up to the high-water mark at the time
// of the call, in (room seq, event id) order, in pages of at most 64 events
// and one envelope, skipping rows already delivered on this stream. With
// open != nil the first page rides on the Open response, which is sent even
// when the inbox is empty.
func (w *watch) replay(ctx context.Context, open *sessionv1.WatchSessionResponse_Open) error {
	var through *store.InboxCursor
	if err := w.s.cfg.Store.View(ctx, func(tx store.ReadTx) error {
		var err error
		through, err = tx.InboxHighWater(w.sid)
		return err
	}); err != nil {
		return w.storageError(err)
	}
	after := w.resume
	w.backlog, w.resume = false, nil
	for through != nil {
		if open == nil && w.full() {
			// Window full: the rest stays in the inbox until acks free room.
			w.backlog, w.resume = true, after
			return nil
		}
		var page store.InboxPage
		if err := w.s.cfg.Store.View(ctx, func(tx store.ReadTx) error {
			var err error
			page, err = tx.ReplayInbox(w.sid, after, through, ReplayPageSize, MaxEnvelopeBytes-replayOverhead)
			return err
		}); err != nil {
			return w.storageError(err)
		}
		fresh := make([]store.InboxEntry, 0, len(page.Entries))
		for _, e := range page.Entries {
			if _, ok := w.delivered[string(e.Event)]; !ok {
				fresh = append(fresh, e)
			}
		}
		fresh, err := w.withholdOwnerOnly(ctx, fresh)
		if err != nil {
			return err
		}
		if len(fresh) > 0 || open != nil {
			events, err := w.remember(ctx, fresh)
			if err != nil {
				return err
			}
			if open != nil {
				open.QueuedEvents = events
				if err := sendOpen(w.stream, open); err != nil {
					return err
				}
				open = nil
				w.s.cfg.Metrics.Observe("lockers.session.events.delivered", float64(len(events)), "delivery_type", "queued")
			} else if len(events) > 0 {
				if err := w.sendEvents(events); err != nil {
					return err
				}
				w.s.cfg.Metrics.Observe("lockers.session.events.delivered", float64(len(events)), "delivery_type", "catchup")
			}
		}
		if page.Next == nil {
			break
		}
		after = page.Next
	}
	if open != nil {
		return sendOpen(w.stream, open)
	}
	return nil
}

// sendLive sends rows handed over by the gateway after their commit.
func (w *watch) sendLive(ctx context.Context, entries []store.InboxEntry) error {
	if w.backlog {
		// Older rows are still waiting for window room; sending these first
		// would reorder. They are durable, so only make sure the resume
		// cursor does not skip past them.
		for _, e := range entries {
			if c := e.Cursor(); w.resume != nil && c.Compare(*w.resume) <= 0 {
				w.resume = nil
			}
		}
		return nil
	}
	fresh := entries[:0:0]
	seen := map[string]bool{}
	for _, e := range entries {
		if _, ok := w.delivered[string(e.Event)]; ok || seen[string(e.Event)] {
			continue
		}
		seen[string(e.Event)] = true
		fresh = append(fresh, e)
	}
	fresh, err := w.withholdOwnerOnly(ctx, fresh)
	if err != nil {
		return err
	}
	// Bounded frames: at most a page of events and one envelope each.
	for len(fresh) > 0 {
		if w.full() {
			w.backlog, w.resume = true, nil
			return nil
		}
		n, used := 0, replayOverhead
		for n < len(fresh) && n < ReplayPageSize {
			size := len(fresh[n].Payload) + perEventOverhead
			if size+replayOverhead > MaxEnvelopeBytes {
				return errEventTooBig
			}
			if n > 0 && used+size > MaxEnvelopeBytes {
				break
			}
			used += size
			n++
		}
		events, err := w.remember(ctx, fresh[:n])
		if err != nil {
			return err
		}
		if err := w.sendEvents(events); err != nil {
			return err
		}
		w.s.cfg.Metrics.Observe("lockers.session.events.delivered", float64(len(events)), "delivery_type", "live")
		fresh = fresh[n:]
	}
	return nil
}

func (w *watch) sendEvents(events []*commonv1.Event) error {
	return w.stream.Send(&sessionv1.WatchSessionResponse{Response: &sessionv1.WatchSessionResponse_Events_{
		Events: &sessionv1.WatchSessionResponse_Events{Event: events}}})
}

// remember decodes rows for sending and records their identities as
// delivered-but-unacknowledged.
func (w *watch) remember(ctx context.Context, entries []store.InboxEntry) ([]*commonv1.Event, error) {
	events := make([]*commonv1.Event, 0, len(entries))
	sent := make([]store.InboxEntry, 0, len(entries))
	for _, e := range entries {
		ev, err := DecodeEntry(e)
		if err != nil {
			// Stored payloads are written by the gateway from validated
			// events; an undecodable row is skipped rather than wedging the
			// stream. Never log its bytes.
			w.s.cfg.Metrics.Inc("lockers.session.inbox.undecodable")
			continue
		}
		events = append(events, ev)
		sent = append(sent, e)
	}
	limit := int(w.s.cfg.Limits.MaxInboxEventsPerSess)
	if limit <= 0 {
		limit = int(store.DefaultLimits().MaxInboxEventsPerSess)
	}
	if len(w.delivered)+len(entries) > limit {
		if err := w.prune(ctx); err != nil {
			return nil, err
		}
		if len(w.delivered)+len(entries) > limit {
			return nil, errTrackingFull
		}
	}
	for _, e := range entries {
		w.delivered[string(e.Event)] = struct{}{}
	}
	if len(sent) > 0 {
		frame := &inflightFrame{remaining: len(sent)}
		w.frames++
		for _, e := range sent {
			size := len(e.Payload) + perEventOverhead
			w.inflight[string(e.Event)] = &inflightEvent{frame: frame, size: size}
			w.inflightSize += size
		}
	}
	return events, nil
}

// prune drops delivered identities that are no longer pending in the inbox
// (removed by a membership purge, or acknowledged on another stream).
func (w *watch) prune(ctx context.Context) error {
	pending := map[string]struct{}{}
	var after *store.InboxCursor
	for {
		var page store.InboxPage
		if err := w.s.cfg.Store.View(ctx, func(tx store.ReadTx) error {
			var err error
			page, err = tx.ReplayInbox(w.sid, after, nil, ReplayPageSize, MaxEnvelopeBytes)
			return err
		}); err != nil {
			return w.storageError(err)
		}
		for _, e := range page.Entries {
			pending[string(e.Event)] = struct{}{}
		}
		if page.Next == nil {
			break
		}
		after = page.Next
	}
	for id := range w.delivered {
		if _, ok := pending[id]; !ok {
			delete(w.delivered, id)
			w.release(id)
		}
	}
	return nil
}

func (w *watch) storageError(err error) error {
	if errors.Is(err, store.ErrQuota) {
		return errEventTooBig
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	w.s.cfg.Logger.Warn("session inbox read failed", "error", err)
	return status.Error(codes.Unavailable, "session inbox read failed")
}
