package store

import (
	"errors"
	"fmt"
)

// Sentinel errors. Use errors.Is; typed errors below wrap them with detail.
// Error messages never contain payload bytes.
var (
	// ErrInvalid: a request violates shape or bounds (ids, page sizes, batch sizes).
	ErrInvalid = errors.New("store: invalid request")
	// ErrVersionConflict: a locker or lock CAS precondition failed.
	ErrVersionConflict = errors.New("store: version conflict")
	// ErrNotOwner: another node validly owns the partition.
	ErrNotOwner = errors.New("store: not partition owner")
	// ErrEpochStale: the fence's epoch is no longer current (handoff or expiry).
	ErrEpochStale = errors.New("store: ownership epoch stale")
	// ErrNotMember: the actor is not a member of a membership-enforcing room.
	ErrNotMember = errors.New("store: not a room member")
	// ErrLockHeld: establishing a lock on a scope that is already locked.
	ErrLockHeld = errors.New("store: lock held")
	// ErrIdentityReuse: an identity (op, event, work, intent revision) was
	// reused with different content.
	ErrIdentityReuse = errors.New("store: identity reused with different content")
	// ErrQuota: a capacity limit would be exceeded.
	ErrQuota = errors.New("store: quota exceeded")
	// ErrUnknownSession: the session does not exist (and is not revoked).
	ErrUnknownSession = errors.New("store: unknown session")
	// ErrRevoked: the session identity has been permanently destroyed.
	ErrRevoked = errors.New("store: session revoked")
	// ErrLeaseLost: the work claim's lease token is no longer current.
	ErrLeaseLost = errors.New("store: work lease lost")
	// ErrNotFound: the named row does not exist.
	ErrNotFound = errors.New("store: not found")
	// ErrProofReplayed: a session proof identity was already consumed.
	ErrProofReplayed = errors.New("store: session proof replayed")
	// ErrCommitUncertain: the commit outcome is unknown (connection lost during
	// COMMIT, or an injected fault). Reconcile by operation identity.
	ErrCommitUncertain = errors.New("store: commit outcome uncertain")
	// ErrTxDone: a Tx handle was used after its InTx callback returned.
	ErrTxDone = errors.New("store: transaction already finished")
)

// ConflictKind says which CAS failed.
type ConflictKind int8

const (
	ConflictLocker ConflictKind = iota + 1
	ConflictLock
)

// ConflictError details a version conflict. Current is the stored version
// (0 when absent).
type ConflictError struct {
	Kind    ConflictKind
	Locker  LockerKey
	Scope   LockScope
	Current Version
	Index   int // index in CommitBatch.Writes / Locks / Guards
}

func (e *ConflictError) Error() string {
	if e.Kind == ConflictLock {
		return fmt.Sprintf("store: lock version conflict (scope kind %d, current %d)", e.Scope.Kind, e.Current)
	}
	return fmt.Sprintf("store: locker version conflict (%s, current %d)", e.Locker, e.Current)
}
func (e *ConflictError) Unwrap() error { return ErrVersionConflict }

// OwnerError carries the current owner for redirects. It wraps ErrNotOwner or
// ErrEpochStale.
type OwnerError struct {
	Err   error
	Owner *Owner // nil when the partition has never been claimed
}

func (e *OwnerError) Error() string { return e.Err.Error() }
func (e *OwnerError) Unwrap() error { return e.Err }

// QuotaError names the exhausted limit.
type QuotaError struct {
	Limit string
}

func (e *QuotaError) Error() string { return "store: quota exceeded: " + e.Limit }
func (e *QuotaError) Unwrap() error { return ErrQuota }

// LockHeldError carries the current lock row.
type LockHeldError struct {
	Lock  Lock
	Index int
}

func (e *LockHeldError) Error() string { return "store: lock held" }
func (e *LockHeldError) Unwrap() error { return ErrLockHeld }

// Invalid returns an ErrInvalid with a reason.
func Invalid(reason string) error { return fmt.Errorf("%w: %s", ErrInvalid, reason) }

// Quota returns a QuotaError for the named limit.
func Quota(limit string) error { return &QuotaError{Limit: limit} }
