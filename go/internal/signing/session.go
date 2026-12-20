package signing

import (
	"context"
	"crypto/sha256"
	"errors"
)

// Session proof replay window (SessionProofVerifier companion constants).
const (
	ProofWindowMs     int64 = 60_000
	ProofFutureSkewMs int64 = 5_000
)

// ErrProofCapacityExhausted corresponds to Kotlin's RESOURCE_EXHAUSTED
// RpcResponseException ("Outstanding session proof capacity exhausted"). It is raised
// only after the proof verified, and aborts the transaction.
var ErrProofCapacityExhausted = errors.New("signing: outstanding session proof capacity exhausted")

// ProofLimits are the ServerResourceLimits fields used by proof admission.
type ProofLimits struct {
	MaxOutstandingProofs           int64 // default 1_000_000
	MaxOutstandingProofsPerSession int64 // default 4096
}

// DefaultProofLimits are the Kotlin ServerResourceLimits defaults.
var DefaultProofLimits = ProofLimits{MaxOutstandingProofs: 1_000_000, MaxOutstandingProofsPerSession: 4096}

// ProofStore is the transactional state behind session proofs. Authorize calls it from
// inside the caller's transaction (Kotlin "lockers.session-authority"), and the caller
// runs the guarded mutation in that same transaction when the proof is accepted.
type ProofStore interface {
	// AuthorizedKey returns the live session's authorized public key, or nil when the
	// session does not exist.
	AuthorizedKey(ctx context.Context, sessionID []byte) ([]byte, error)
	// RevokedKey returns the key remembered for a destroyed (revoked) session, or nil.
	// It is consulted only for OpDestroy when no live session exists.
	RevokedKey(ctx context.Context, sessionID []byte) ([]byte, error)
	// ProofUsed reports whether identity is recorded, regardless of its expiry.
	ProofUsed(ctx context.Context, identity [32]byte) (bool, error)
	// PruneExpired deletes recorded proofs (and owners) whose expiresAt < now. Kotlin
	// deletes at most 256 expired rows from each table per call (deleteBatch limit 256),
	// so capacity counts can still include expired rows when more than 256 are due.
	PruneExpired(ctx context.Context, nowMs int64) error
	// ProofCounts returns the recorded proof rows, the rows with a known owner, and the
	// owned rows belonging to sessionID.
	ProofCounts(ctx context.Context, sessionID []byte) (total, owned, perSession int64, err error)
	// RecordProof stores identity with its owner session and expiry.
	RecordProof(ctx context.Context, identity [32]byte, sessionID []byte, expiresAtMs int64) error
}

// ProofRequest is one unary call guarded by a session proof.
type ProofRequest struct {
	Operation string
	SessionID *SessionID    // nil when the request has no session_id
	Proof     *SessionProof // nil when the request has no proof
	// EncodedRequest is the request message encoded by ktbuf with its proof field absent
	// (Kotlin: request.copy(proof = null).toByteArray()).
	EncodedRequest []byte
}

// ProofDecision is the result of Authorize.
type ProofDecision struct {
	Accepted  bool
	Identity  [32]byte
	ExpiresAt int64
}

// ProofPrecheck holds SessionProofVerifier.authorize's checks that run before any
// storage access: identifier and proof shape, encoded sizes, and the freshness window
// [now - 60s, now + 5s] (inclusive).
func ProofPrecheck(req ProofRequest, nowMs int64) bool {
	sid, proof := req.SessionID, req.Proof
	if sid == nil || len(sid.Raw) < 1 || len(sid.Raw) > MaxIDBytes || proof == nil ||
		len(proof.Nonce) != SessionNonceLength || proof.Signature == nil || proof.Signature.Version != 2 ||
		proof.EncodedSize > MaxSessionProofBytes || !SignatureShape(proof.Signature, true) ||
		len(req.EncodedRequest) > MaxEnvelopeBytes {
		return false
	}
	return proof.IssuedAtMs >= nowMs-ProofWindowMs && proof.IssuedAtMs <= nowMs+ProofFutureSkewMs
}

// ProofIdentity is the replay identity: SHA-256(encoded SessionId ‖ nonce). It does not
// depend on the operation, request or issue time.
func ProofIdentity(sessionID *SessionID, nonce []byte) [32]byte {
	return sha256.Sum256(append(append([]byte{}, sessionID.Encoded...), nonce...))
}

// ProofExpiry is the time after which a recorded identity may be pruned.
func ProofExpiry(issuedAtMs int64) int64 { return issuedAtMs + ProofWindowMs + ProofFutureSkewMs }

// VerifyProofSignature checks the proof signature over SessionContext.
func VerifyProofSignature(req ProofRequest, verificationKey []byte) bool {
	digest := sha256.Sum256(req.EncodedRequest)
	message := SessionContext(req.Operation, req.SessionID.Raw, digest[:], req.Proof.IssuedAtMs, req.Proof.Nonce)
	return VerifyP256(verificationKey, message, req.Proof.Signature.Bytes)
}

// ProofCapacityExhausted is SessionProofVerifier.enforceProofCapacity's rule, applied to
// counts taken after pruning. Rows without a recorded owner are charged to every session.
func ProofCapacityExhausted(total, owned, perSession int64, limits ProofLimits) bool {
	unknown := total - owned
	if unknown < 0 {
		unknown = 0
	}
	return total >= limits.MaxOutstandingProofs || perSession+unknown >= limits.MaxOutstandingProofsPerSession
}

// Authorize ports SessionProofVerifier.authorize up to (not including) the guarded
// mutation. A rejected proof yields Accepted=false and a nil error; on acceptance the
// identity has been recorded and the caller must run its mutation in the same
// transaction. nowMs is the injected clock. Kotlin also charges CpuAdmission (encoded
// request size, 3 crypto operations) between the precheck and the transaction; that
// admission control belongs to the protocol layer.
func Authorize(ctx context.Context, store ProofStore, req ProofRequest, nowMs int64, limits ProofLimits) (ProofDecision, error) {
	if !ProofPrecheck(req, nowMs) {
		return ProofDecision{}, nil
	}
	identity := ProofIdentity(req.SessionID, req.Proof.Nonce)
	key, err := store.AuthorizedKey(ctx, req.SessionID.Raw)
	if err != nil {
		return ProofDecision{}, err
	}
	if key == nil && req.Operation == OpDestroy {
		if key, err = store.RevokedKey(ctx, req.SessionID.Raw); err != nil {
			return ProofDecision{}, err
		}
	}
	if key == nil {
		return ProofDecision{}, nil
	}
	used, err := store.ProofUsed(ctx, identity)
	if err != nil || used {
		return ProofDecision{}, err
	}
	if !ValidPublicKey(key) || !VerifyProofSignature(req, key) {
		return ProofDecision{}, nil
	}
	if err := store.PruneExpired(ctx, nowMs); err != nil {
		return ProofDecision{}, err
	}
	total, owned, perSession, err := store.ProofCounts(ctx, req.SessionID.Raw)
	if err != nil {
		return ProofDecision{}, err
	}
	if ProofCapacityExhausted(total, owned, perSession, limits) {
		return ProofDecision{}, ErrProofCapacityExhausted
	}
	expires := ProofExpiry(req.Proof.IssuedAtMs)
	if err := store.RecordProof(ctx, identity, req.SessionID.Raw, expires); err != nil {
		return ProofDecision{}, err
	}
	return ProofDecision{Accepted: true, Identity: identity, ExpiresAt: expires}, nil
}

// OpenSignatureShape is the WatchSession Open precheck on sequence_key_signature:
// exactly 64 signature bytes and a valid required-signature shape. Failure maps to
// INVALID_SEQUENCE.
func OpenSignatureShape(sig *Signature) bool {
	return sig != nil && len(sig.Bytes) == SignatureLength && SignatureShape(sig, true)
}

// VerifySequenceSignature is the WatchSession Open challenge check: the session's
// authorized key must sign WatchChallengeContext(sessionID, nextKeyMaterial). A
// signature over the raw next_key_material (what the Kotlin server verifies, and
// what connectors that predate challenge negotiation send) is rejected. Kotlin maps
// an invalid stored key to INVALID_PUBLIC_KEY before this.
func VerifySequenceSignature(authorizedPublicKey, sessionID, nextKeyMaterial []byte, sig *Signature) bool {
	return VerifyP256(authorizedPublicKey, WatchChallengeContext(sessionID, nextKeyMaterial), sig.Bytes)
}

// VerifyRawSequenceSignature is the Kotlin server's (and challenge version 0's) Open
// check over the raw next_key_material, with no domain separation. The Go server
// never accepts it; it exists for fixtures and tests.
func VerifyRawSequenceSignature(authorizedPublicKey, nextKeyMaterial []byte, sig *Signature) bool {
	return VerifyP256(authorizedPublicKey, nextKeyMaterial, sig.Bytes)
}
