package session

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/store"
)

// ErrProofCapacity is returned (wrapped in a RESOURCE_EXHAUSTED status) when
// accepting a valid proof would exceed outstanding-proof capacity. The caller
// must abort its transaction.
var ErrProofCapacity = status.Error(codes.ResourceExhausted, "Outstanding session proof capacity exhausted")

// DecodeProof builds the signing.ProofRequest for a proof-guarded request
// message (room SubscriptionRequest / SubscribeAndSnapshotRequest, push
// Register/UnregisterSessionRequest, DestroySessionRequest). It re-encodes the
// decoded message; signing.DecodeProofRequest then canonicalises it the way
// ktbuf's toByteArray does, so field order of the Go encoding does not matter.
func DecodeProof(operation string, request proto.Message) (signing.ProofRequest, error) {
	wire, err := proto.Marshal(request)
	if err != nil {
		return signing.ProofRequest{}, err
	}
	return signing.DecodeProofRequest(operation, wire)
}

// AuthorizeProof ports SessionProofVerifier.authorize up to the guarded
// mutation. It must run inside the transaction that performs the mutation
// (Kotlin's "lockers.session-authority" transaction): on acceptance the proof
// identity is consumed in tx, and the caller then mutates in the same tx.
//
// A rejected proof returns (false, nil). ErrProofCapacity is returned when the
// proof verified but capacity is exhausted; any other error is a storage
// failure.
//
// Divergence: Kotlin looks up the used identity before verifying the
// signature; here the store's ConsumeProof checks replay after verification.
// The outcome is the same (any replayed or invalid proof is rejected), and the
// precheck window (issued_at >= now-60s) means an identity can only be
// re-presented while its row is unexpired.
func AuthorizeProof(tx store.Tx, req signing.ProofRequest, now store.UnixMillis) (bool, error) {
	if !signing.ProofPrecheck(req, int64(now)) {
		return false, nil
	}
	sid := store.SessionID(req.SessionID.Raw)
	var key []byte
	s, err := tx.GetSession(sid)
	if err != nil {
		return false, err
	}
	if s != nil {
		key = s.AuthorizedPublicKey
	} else if req.Operation == signing.OpDestroy {
		// A destroyed session's last authorized key may only confirm destruction.
		if key, err = tx.RevokedKey(sid); err != nil {
			return false, err
		}
	}
	if key == nil || !signing.ValidPublicKey(key) || !signing.VerifyProofSignature(req, key) {
		return false, nil
	}
	identity := signing.ProofIdentity(req.SessionID, req.Proof.Nonce)
	err = tx.ConsumeProof(store.ProofUse{Identity: identity[:], Session: sid,
		ExpiresAt: store.UnixMillis(signing.ProofExpiry(req.Proof.IssuedAtMs))}, now)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, store.ErrProofReplayed):
		return false, nil
	case errors.Is(err, store.ErrQuota):
		return false, ErrProofCapacity
	}
	return false, err
}
