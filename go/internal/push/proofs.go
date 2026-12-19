package push

import (
	"context"
	"errors"

	"google.golang.org/protobuf/proto"

	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/store"
)

// ProofAuthorizer verifies the session proof of a proof-guarded Push request
// (Kotlin AuthorizedPushServer / SessionProofVerifier.authorize). It runs in the
// caller's transaction so a consumed proof and the guarded mutation commit
// together.
type ProofAuthorizer interface {
	// Authorize returns false (not an error) for any rejected proof. op is
	// signing.OpRegisterPush or signing.OpUnregisterPush; req carries its
	// proof field. An error means capacity exhaustion or a store failure.
	Authorize(ctx context.Context, tx store.Tx, op string, req proto.Message, nowMs int64) (bool, error)
}

type storeAuthorizer struct{}

func (storeAuthorizer) Authorize(_ context.Context, tx store.Tx, op string, req proto.Message, nowMs int64) (bool, error) {
	wire, err := proto.Marshal(req)
	if err != nil {
		return false, nil
	}
	// DecodeProofRequest re-encodes in ktbuf field order with the proof removed,
	// so the digest does not depend on protobuf-go's marshalling order.
	pr, err := signing.DecodeProofRequest(op, wire)
	if err != nil || !signing.ProofPrecheck(pr, nowMs) {
		return false, nil
	}
	sess, err := tx.GetSession(store.SessionID(pr.SessionID.Raw))
	if err != nil || sess == nil {
		return false, err
	}
	if !signing.ValidPublicKey(sess.AuthorizedPublicKey) || !signing.VerifyProofSignature(pr, sess.AuthorizedPublicKey) {
		return false, nil
	}
	id := signing.ProofIdentity(pr.SessionID, pr.Proof.Nonce)
	err = tx.ConsumeProof(store.ProofUse{Identity: id[:], Session: pr.SessionID.Raw,
		ExpiresAt: store.UnixMillis(signing.ProofExpiry(pr.Proof.IssuedAtMs))}, store.UnixMillis(nowMs))
	switch {
	case errors.Is(err, store.ErrProofReplayed):
		return false, nil
	case err != nil:
		return false, err
	}
	return true, nil
}
