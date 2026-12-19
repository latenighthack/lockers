package room

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	"github.com/latenighthack/lockers/go/internal/access"
	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/store"
)

// Owner-only read policy (Go-only; docs/go/OWNER-ONLY.md).
//
// A read scope is one keyspace or the whole room. Reads of an owner-only
// keyspace scope need a valid owner attestation and are otherwise denied with
// errOwnerDenied, the same status and message for every failure (no room,
// no lock, unlocked scope, missing/expired/replayed proof, wrong key), so the
// answer is no existence oracle. Whole-room reads never fail on the policy:
// a valid whole-room attestation (by the ROOM lock key) gives the owner view;
// anything else gives the non-owner view, which omits owner-only keyspaces.

const msgOwnerOnly = "Owner attestation required"

var errOwnerDenied = status.Error(codes.PermissionDenied, msgOwnerOnly)

// readScope is the scope an owner attestation covers.
type readScope struct {
	whole    bool
	keyspace int64
}

var wholeRoom = readScope{whole: true}

func (sc readScope) preimageKeyspace() int32 {
	if sc.whole {
		return signing.OwnerReadWholeRoom
	}
	return int32(sc.keyspace)
}

// verification is what a verified scope records on a subscription.
func (sc readScope) verification(owner bool) store.OwnerVerification {
	if !owner {
		return store.OwnerVerification{}
	}
	if sc.whole {
		return store.OwnerVerification{Verified: true, WholeRoom: true}
	}
	return store.OwnerVerification{Verified: true, Keyspace: sc.keyspace}
}

// scopeOfKeyspaces is the scope of a request touching these distinct
// keyspaces: the keyspace when there is exactly one, else the whole room.
func scopeOfKeyspaces(spaces []int64) readScope {
	if len(spaces) == 1 {
		return readScope{keyspace: spaces[0]}
	}
	return wholeRoom
}

// SetAccessPolicy installs the owner-only policy (the host resolves
// extension policies at Open). nil makes every scope open.
func (s *Service) SetAccessPolicy(p access.Policy) { s.access.Store(&p) }

func (s *Service) policy() access.Policy {
	if p := s.access.Load(); p != nil {
		return *p
	}
	return nil
}

func (s *Service) ownerOnly(room []byte, keyspace int64) bool {
	return s.policy().OwnerOnly(room, keyspace)
}

// hideFor returns the snapshot filter of a non-owner view (nil when nothing
// can be hidden).
func (s *Service) hideFor(room []byte, owner bool) func(int64) bool {
	p := s.policy()
	if owner || !p.Enabled() {
		return nil
	}
	return func(keyspace int64) bool { return p.OwnerOnly(room, keyspace) }
}

// ownerSignatureValid checks the attestation of an already authorized
// session proof (nonce) against the scope's effective lock key.
func (s *Service) ownerSignatureValid(ctx context.Context, tx store.ReadTx, room []byte, sc readScope,
	session *commonv1.SessionId, nonce []byte, att *commonv1.OwnerAttestation) (bool, error) {
	sig := att.GetSignature()
	if sig == nil || session == nil || len(nonce) == 0 || len(sig.Signature) != signing.SignatureLength ||
		sig.SigningVersion < 0 || sig.SigningVersion > 2 {
		return false, nil
	}
	lv := &signing.LockVerifier{Store: newLockView(tx, nil, room)}
	lock, err := lv.ResolveReadAuthority(ctx, room, sc.keyspace, sc.whole)
	if err != nil {
		return false, err
	}
	return signing.VerifyOwnerRead(lock, room, sc.preimageKeyspace(), session.RawValue, nonce, sig.Signature), nil
}

// verifyOwnerRead authorizes a unary read's session proof (op) and then its
// attestation, inside tx. The proof is consumed only when the read proceeds:
// a denial returns an error, which rolls tx back.
func (s *Service) verifyOwnerRead(ctx context.Context, tx store.Tx, op string, req proto.Message, room []byte, sc readScope,
	session *commonv1.SessionId, proof *commonv1.SessionProof, att *commonv1.OwnerAttestation, now store.UnixMillis) (bool, error) {
	if att == nil || proof == nil || session == nil {
		return false, nil
	}
	ok, err := s.authorizeProof(ctx, tx, op, req, now)
	if err != nil || !ok {
		return false, err
	}
	return s.ownerSignatureValid(ctx, tx, room, sc, session, proof.Nonce, att)
}

// ownerRead runs read inside the transaction that verified the caller as the
// owner of an owner-only scope, or returns errOwnerDenied.
func (s *Service) ownerRead(ctx context.Context, op string, req proto.Message, room []byte, sc readScope,
	session *commonv1.SessionId, proof *commonv1.SessionProof, att *commonv1.OwnerAttestation, read func(store.Tx) error) error {
	now := s.now()
	if att == nil || proof == nil || session == nil {
		return errOwnerDenied
	}
	ok, err := s.proofPrecheck(op, req, now)
	if err != nil {
		return err
	}
	if !ok {
		return errOwnerDenied
	}
	return s.inTx(ctx, func(tx store.Tx) error {
		ok, err := s.verifyOwnerRead(ctx, tx, op, req, room, sc, session, proof, att, now)
		if err != nil {
			return err
		}
		if !ok {
			return errOwnerDenied
		}
		return read(tx)
	})
}

// optionalOwnerRead runs read for a whole-room read: in the owner view when
// the request carries a valid whole-room attestation, else in the non-owner
// view. Without an attestation (or with no policy) nothing is verified and
// no proof is consumed, and read runs in plain's transaction; otherwise it
// runs in the read-write transaction that consumed the proof (a store.Tx).
func (s *Service) optionalOwnerRead(ctx context.Context, op string, req proto.Message, room []byte,
	session *commonv1.SessionId, proof *commonv1.SessionProof, att *commonv1.OwnerAttestation,
	plain func(read func(store.ReadTx) error) error, read func(tx store.ReadTx, owner bool) error) error {
	if !s.policy().Enabled() || att == nil || proof == nil || session == nil {
		return plain(func(tx store.ReadTx) error { return read(tx, false) })
	}
	now := s.now()
	ok, err := s.proofPrecheck(op, req, now)
	if err != nil {
		return err
	}
	if !ok {
		return plain(func(tx store.ReadTx) error { return read(tx, false) })
	}
	return s.inTx(ctx, func(tx store.Tx) error {
		owner, err := s.verifyOwnerRead(ctx, tx, op, req, room, wholeRoom, session, proof, att, now)
		if err != nil {
			return err
		}
		return read(tx, owner)
	})
}

// snapshotOp keeps owner and non-owner snapshot pages apart: an owner view's
// continuation pages are bound to the owner view, so a non-owner request can
// never page through them.
func snapshotOp(op int32, owner bool) int32 {
	if owner {
		return op + 2
	}
	return op
}
