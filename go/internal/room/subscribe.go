package room

import (
	"context"
	"errors"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/store"
)

// withProof is AuthorizedRoomServer: session-proof precheck, then proof
// consumption and the mutation in one transaction. A proof rejection answers
// rejected; any mutation error rolls the proof consumption back.
func (s *Service) withProof(ctx context.Context, op string, req proto.Message, now store.UnixMillis,
	rejectedFn func() error, mutation func(tx store.Tx) error) error {
	ok, err := s.proofPrecheck(op, req, now)
	if err != nil {
		return err
	}
	if !ok {
		return rejectedFn()
	}
	accepted := false
	err = s.inTx(ctx, func(tx store.Tx) error {
		ok, err := s.authorizeProof(ctx, tx, op, req, now)
		if err != nil || !ok {
			return err
		}
		accepted = true
		return mutation(tx)
	})
	if err != nil {
		return err
	}
	if !accepted {
		return rejectedFn()
	}
	return nil
}

// intentStatus maps ApplyIntent/ObserveIntent errors.
func intentStatus(err error) (unknown bool, mapped error) {
	switch {
	case errors.Is(err, store.ErrIdentityReuse):
		return false, namespaceExhausted(msgIntentReused)
	case errors.Is(err, store.ErrUnknownSession), errors.Is(err, store.ErrRevoked):
		return true, nil
	}
	return false, err
}

func (s *Service) Subscription(ctx context.Context, req *roomv1.SubscriptionRequest) (*roomv1.SubscriptionResponse, error) {
	unknown := &roomv1.SubscriptionResponse{Result: roomv1.SubscriptionResponse_UNKNOWN_ERROR}
	now := s.now()
	var out *roomv1.SubscriptionResponse
	err := s.withProof(ctx, signing.OpSubscription, req, now, func() error { out = unknown; return nil }, func(tx store.Tx) error {
		if req.RoomId == nil || req.SessionId == nil {
			out = unknown
			return nil
		}
		if !validRoom(req.RoomId) {
			return invalidArgument("Invalid subscription room identity")
		}
		if req.IntentRevision < 0 {
			return invalidArgument("Negative subscription intent revision")
		}
		var subscribed bool
		switch req.Kind.(type) {
		case *roomv1.SubscriptionRequest_Subscribe_:
			subscribed = true
		case *roomv1.SubscriptionRequest_Unsubscribe_:
		default:
			out = unknown
			return nil
		}
		if !validIdentity(req.SessionId.RawValue) {
			return invalidArgument("Invalid subscription intent identity")
		}
		// A subscription is room-wide: an optional whole-room owner attestation
		// marks it owner-verified; otherwise owner-only events are withheld.
		owner := false
		if subscribed && req.OwnerAttestation != nil && s.policy().Enabled() {
			var err error
			if owner, err = s.ownerSignatureValid(ctx, tx, req.RoomId.RawValue, wholeRoom, req.SessionId,
				req.Proof.GetNonce(), req.OwnerAttestation); err != nil {
				return err
			}
		}
		res, err := tx.ApplyIntent(store.SubscriptionIntent{Session: store.SessionID(req.SessionId.RawValue),
			Room: store.RoomID(req.RoomId.RawValue), Revision: req.IntentRevision, Subscribed: subscribed,
			Owner: wholeRoom.verification(owner)}, now)
		if err != nil {
			if isUnknown, mapped := intentStatus(err); isUnknown {
				return reject(unknown)
			} else {
				return mapped
			}
		}
		if res.Stale {
			out = &roomv1.SubscriptionResponse{Result: roomv1.SubscriptionResponse_STALE_INTENT, CurrentRevision: res.Revision}
		} else {
			out = &roomv1.SubscriptionResponse{Result: roomv1.SubscriptionResponse_OK, CurrentRevision: res.Revision}
		}
		return nil
	})
	if resp, ok := asRejected(err); ok {
		return resp.(*roomv1.SubscriptionResponse), nil
	}
	if err != nil {
		return nil, storeStatus(err)
	}
	return out, nil
}

func (s *Service) SubscribeAndSnapshot(ctx context.Context, req *roomv1.SubscribeAndSnapshotRequest) (*roomv1.SubscribeAndSnapshotResponse, error) {
	unknown := &roomv1.SubscribeAndSnapshotResponse{Result: roomv1.SubscriptionResponse_UNKNOWN_ERROR}
	now := s.now()
	values := make([]int64, len(req.Keyspaces))
	for i, k := range req.Keyspaces {
		values[i] = k.Value
	}
	sc := scopeOfKeyspaces(distinctSpaces(values))
	// A single owner-only keyspace needs its owner; every failure, including
	// a rejected proof, is the same denial.
	restricted := req.RoomId != nil && !sc.whole && s.ownerOnly(req.RoomId.RawValue, sc.keyspace)
	var out *roomv1.SubscribeAndSnapshotResponse
	rejected := func() error { out = unknown; return nil }
	if restricted {
		rejected = func() error { return errOwnerDenied }
	}
	err := s.withProof(ctx, signing.OpSnapshot, req, now, rejected, func(tx store.Tx) error {
		owner := false
		if req.RoomId != nil && (restricted || (sc.whole && req.OwnerAttestation != nil && s.policy().Enabled())) {
			var err error
			if owner, err = s.ownerSignatureValid(ctx, tx, req.RoomId.RawValue, sc, req.SessionId, req.Proof.GetNonce(),
				req.OwnerAttestation); err != nil {
				return err
			}
			if restricted && !owner {
				return errOwnerDenied
			}
		}
		var err error
		out, err = s.subscribeAndSnapshot(tx, req, now, sc, owner)
		return err
	})
	if resp, ok := asRejected(err); ok {
		return resp.(*roomv1.SubscribeAndSnapshotResponse), nil
	}
	if err != nil {
		return nil, storeStatus(err)
	}
	return out, nil
}

func (s *Service) subscribeAndSnapshot(tx store.Tx, req *roomv1.SubscribeAndSnapshotRequest, now store.UnixMillis,
	sc readScope, owner bool) (*roomv1.SubscribeAndSnapshotResponse, error) {
	op := snapshotOp(snapshotSubscribe, owner)
	if len(req.Keyspaces) > 64 || proto.Size(req) > maxEnvelopeBytes || req.SessionId == nil || !validIdentity(req.SessionId.RawValue) {
		return nil, invalidArgument("Invalid snapshot request")
	}
	if req.RoomId == nil {
		return nil, invalidArgument("Missing room identity")
	}
	room, session := req.RoomId.RawValue, req.SessionId.RawValue
	if err := s.validateRead(req.RoomId); err != nil {
		return nil, err
	}
	if err := validateSnapshotPaging(req.PageSize, req.PageToken); err != nil {
		return nil, err
	}
	values := make([]int64, len(req.Keyspaces))
	for i, k := range req.Keyspaces {
		values[i] = k.Value
	}
	spaces := distinctSpaces(values)
	if req.IntentRevision < 0 {
		return nil, invalidArgument("Negative subscription intent revision")
	}
	stale := func(rev int64) *roomv1.SubscribeAndSnapshotResponse {
		return &roomv1.SubscribeAndSnapshotResponse{Result: roomv1.SubscriptionResponse_STALE_INTENT, CurrentRevision: rev}
	}
	if len(req.PageToken) != 0 {
		observed, err := tx.ObserveIntent(store.SessionID(session), store.RoomID(room), req.IntentRevision)
		if err != nil {
			return nil, err
		}
		if observed.Stale {
			return stale(observed.Revision), nil
		}
		page, err := s.snapshotNext(tx, op, room, session, spaces, req.PageSize, req.PageToken, req.IntentRevision, now)
		if err != nil {
			return nil, err
		}
		return &roomv1.SubscribeAndSnapshotResponse{Lockers: page.Lockers, RoomSequence: page.RoomSequence,
			NextPageToken: page.NextPageToken, CurrentRevision: observed.Revision}, nil
	}
	if s.cfg.DisableDeliveryOutbox {
		return nil, errors.New("room: delivery outbox disabled")
	}
	// The intent, the subscription (Since = this room sequence) and the
	// snapshot share the transaction, so the snapshot and the delivery cursor
	// meet exactly.
	res, err := tx.ApplyIntent(store.SubscriptionIntent{Session: store.SessionID(session), Room: store.RoomID(room),
		Revision: req.IntentRevision, Subscribed: true, Owner: sc.verification(owner)}, now)
	if err != nil {
		if isUnknown, mapped := intentStatus(err); isUnknown {
			return nil, reject(&roomv1.SubscribeAndSnapshotResponse{Result: roomv1.SubscriptionResponse_UNKNOWN_ERROR})
		} else {
			return nil, mapped
		}
	}
	if res.Stale {
		return stale(res.Revision), nil
	}
	locks := newLockView(tx, nil, room)
	reads, err := s.captureSnapshot(tx, locks, store.Actor{Session: store.SessionID(session)}, room, spaces, s.hideFor(room, owner))
	if err != nil {
		return nil, err
	}
	for _, r := range reads {
		if !r.valid {
			// Rolls back the subscription (Kotlin keeps the intent row).
			return nil, reject(&roomv1.SubscribeAndSnapshotResponse{Result: roomv1.SubscriptionResponse_INVALID_DATA,
				Lockers: []*commonv1.IdentifiedLocker{r.value}, CurrentRevision: res.Revision})
		}
	}
	seq, err := tx.RoomSeq(store.RoomID(room))
	if err != nil {
		return nil, err
	}
	lockers := make([]*commonv1.IdentifiedLocker, len(reads))
	for i, r := range reads {
		lockers[i] = r.value
	}
	page, err := s.snapshotCreate(tx, op, room, session, spaces, req.PageSize, int64(seq), lockers, req.IntentRevision, now)
	if err != nil {
		return nil, err
	}
	return &roomv1.SubscribeAndSnapshotResponse{Lockers: page.Lockers, RoomSequence: page.RoomSequence,
		NextPageToken: page.NextPageToken, CurrentRevision: res.Revision}, nil
}
