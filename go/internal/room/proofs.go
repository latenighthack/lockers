package room

import (
	"context"
	"errors"

	"google.golang.org/protobuf/proto"

	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/store"
)

// proofStore adapts store.Tx to signing.ProofStore. The store keeps proof
// identities with their owner and expiry and enforces the outstanding-proof
// quotas itself (ConsumeProof), so the separate used/prune/count steps of the
// Kotlin verifier collapse into RecordProof.
type proofStore struct {
	tx  store.Tx
	now store.UnixMillis
}

// errProofReplayed is surfaced by RecordProof and turned into a rejection.
var errProofReplayed = errors.New("room: proof replayed")

func (p proofStore) AuthorizedKey(_ context.Context, id []byte) ([]byte, error) {
	s, err := p.tx.GetSession(store.SessionID(id))
	if err != nil || s == nil {
		return nil, err
	}
	return s.AuthorizedPublicKey, nil
}

func (p proofStore) RevokedKey(_ context.Context, id []byte) ([]byte, error) {
	return p.tx.RevokedKey(store.SessionID(id))
}

// ProofUsed is answered by ConsumeProof at RecordProof time. An expired row can
// never be replayed: its issue time is already outside the freshness window.
func (proofStore) ProofUsed(context.Context, [32]byte) (bool, error) { return false, nil }

// PruneExpired is a no-op: the store counts only unexpired proofs and the daily
// retention sweep removes expired rows.
func (proofStore) PruneExpired(context.Context, int64) error { return nil }

func (proofStore) ProofCounts(context.Context, []byte) (int64, int64, int64, error) {
	return 0, 0, 0, nil
}

func (p proofStore) RecordProof(_ context.Context, identity [32]byte, id []byte, expires int64) error {
	err := p.tx.ConsumeProof(store.ProofUse{Identity: identity[:], Session: store.SessionID(id), ExpiresAt: store.UnixMillis(expires)}, p.now)
	switch {
	case errors.Is(err, store.ErrProofReplayed):
		return errProofReplayed
	case errors.Is(err, store.ErrQuota):
		return signing.ErrProofCapacityExhausted
	}
	return err
}

// authorizeProof runs SessionProofVerifier.authorize inside tx. It returns
// accepted=false for every rejection the Kotlin verifier answers with the
// operation's rejected() response. The request digest uses
// signing.DecodeProofRequest over the protobuf encoding of the decoded request,
// which reproduces Kotlin's re-encoding (declaration order, oneofs first).
func (s *Service) authorizeProof(ctx context.Context, tx store.Tx, op string, req proto.Message, now store.UnixMillis) (bool, error) {
	wire, err := proto.Marshal(req)
	if err != nil {
		return false, nil
	}
	pr, err := signing.DecodeProofRequest(op, wire)
	if err != nil {
		return false, nil
	}
	decision, err := signing.Authorize(ctx, proofStore{tx: tx, now: now}, pr, int64(now), signing.DefaultProofLimits)
	switch {
	case errors.Is(err, errProofReplayed):
		return false, nil
	case errors.Is(err, signing.ErrProofCapacityExhausted):
		return false, resourceExhausted("Outstanding session proof capacity exhausted")
	case err != nil:
		return false, err
	}
	return decision.Accepted, nil
}

// proofPrecheck runs the checks Kotlin performs before CPU admission and the
// transaction, and charges CPU admission for accepted shapes.
func (s *Service) proofPrecheck(op string, req proto.Message, now store.UnixMillis) (bool, error) {
	wire, err := proto.Marshal(req)
	if err != nil {
		return false, nil
	}
	pr, err := signing.DecodeProofRequest(op, wire)
	if err != nil || !signing.ProofPrecheck(pr, int64(now)) {
		return false, nil
	}
	if err := s.cpu.require(len(pr.EncodedRequest), 3); err != nil {
		return false, err
	}
	return true, nil
}
