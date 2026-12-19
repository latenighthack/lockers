package store

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
)

// Limits bounds every stored namespace. Defaults mirror Kotlin
// ServerResourceLimits and OutboxPolicy.
type Limits struct {
	MaxSessions             int64
	MaxReservedSessionIDs   int64 // live + revoked
	MaxProofs               int64
	MaxProofsPerSession     int64
	MaxLockers              int64
	MaxLockersPerRoom       int64
	MaxLocks                int64
	MaxLocksPerRoom         int64
	MaxSubscriptions        int64
	MaxSubscriptionsPerSess int64
	MaxSubscriptionsPerRoom int64
	MaxIntents              int64
	MaxIntentsPerSession    int64
	MaxInboxEvents          int64
	MaxInboxEventsPerSess   int64
	MaxInboxBytes           int64
	MaxInboxBytesPerSess    int64
	MaxInboxReceipts        int64
	MaxInboxReceiptsPerSess int64
	MaxPartitions           int64
	// MaxRetainedWorkPerLane / MaxRetainedWork bound undelivered + parked work
	// (Kotlin retainedPerRoom / retainedGlobal and the agent journal caps).
	MaxRetainedWorkPerLane int64
	MaxRetainedWork        int64
	MaxSnapshotLeases      int64
	MaxSnapshotLeasesRoom  int64
	MaxSnapshotBytes       int64

	// DeliveryRetryWindow is the deadline given to delivery work (ms).
	DeliveryRetryWindow int64
	// OutcomeRetention is how long write outcomes stay replayable (ms).
	OutcomeRetention int64
	// ReceiptRetention is how long inbox receipts outlive acceptance (ms).
	ReceiptRetention int64
}

const day = int64(24 * 60 * 60 * 1000)

// DefaultLimits returns the Kotlin defaults.
func DefaultLimits() Limits {
	return Limits{
		MaxSessions:             100_000,
		MaxReservedSessionIDs:   1_000_000,
		MaxProofs:               1_000_000,
		MaxProofsPerSession:     4096,
		MaxLockers:              1_000_000,
		MaxLockersPerRoom:       100_000,
		MaxLocks:                1_000_000,
		MaxLocksPerRoom:         10_000,
		MaxSubscriptions:        1_000_000,
		MaxSubscriptionsPerSess: 10_000,
		MaxSubscriptionsPerRoom: 1024,
		MaxIntents:              1_000_000,
		MaxIntentsPerSession:    10_000,
		MaxInboxEvents:          1_000_000,
		MaxInboxEventsPerSess:   10_000,
		MaxInboxBytes:           1 << 30,
		MaxInboxBytesPerSess:    64 << 20,
		MaxInboxReceipts:        10_000_000,
		MaxInboxReceiptsPerSess: 1_000_000,
		MaxPartitions:           1_000_000,
		MaxRetainedWorkPerLane:  4096,
		MaxRetainedWork:         1_000_000,
		MaxSnapshotLeases:       128,
		MaxSnapshotLeasesRoom:   4,
		MaxSnapshotBytes:        256 << 20,
		DeliveryRetryWindow:     30 * day,
		OutcomeRetention:        31 * day,
		ReceiptRetention:        31 * day,
	}
}

// Config configures a store instance.
type Config struct {
	Limits Limits
	// AllowUnfenced accepts Fence{Epoch: 0} (single-node deployments). A
	// clustered host must leave it false.
	AllowUnfenced bool
}

// DefaultConfig is a single-node configuration with default limits.
func DefaultConfig() Config { return Config{Limits: DefaultLimits(), AllowUnfenced: true} }

// Store is a transactional domain store.
type Store interface {
	// InTx runs fn in one serializable read-write transaction. If fn returns
	// an error the transaction rolls back and InTx returns that error. A
	// commit whose outcome is unknown returns an error wrapping
	// ErrCommitUncertain; callers reconcile by operation identity
	// (ReadTx.GetWriteOutcome, or by replaying CommitBatch with the same Op).
	// Implementations may retry fn on serialization failure, so fn must be
	// free of external side effects.
	InTx(ctx context.Context, fn func(Tx) error) error
	// View runs fn in a read-only transaction.
	View(ctx context.Context, fn func(ReadTx) error) error
	Close() error
}

// FaultInjector is implemented by every store so the conformance suite can
// model commit uncertainty without dialect-specific hooks.
type FaultInjector interface {
	// InjectCommitFault makes the next InTx commit return ErrCommitUncertain.
	// With applied=true the transaction is durably committed first (crash
	// after commit); with applied=false it is rolled back (crash before).
	InjectCommitFault(applied bool)
}

// ReadTx exposes the read operations. Every read is consistent with the
// enclosing transaction's snapshot.
type ReadTx interface {
	// Sessions
	GetSession(id SessionID) (*Session, error)
	IsRevoked(id SessionID) (bool, error)
	// RevokedKey returns the destroyed session's last authorized public key
	// (for confirming an already-destroyed identity), or nil.
	RevokedKey(id SessionID) ([]byte, error)

	// Lockers. Membership is enforced against actor.
	GetLockers(actor Actor, room RoomID, keys []LockerKey) ([]Locker, error)
	// ListLockers pages a room's lockers (tombstones included) in
	// (keyspace, id) order after the exclusive cursor. keyspace nil = all.
	ListLockers(actor Actor, room RoomID, keyspace *int64, after *LockerKey, limit int) ([]Locker, *LockerKey, error)
	GetLocks(room RoomID) ([]Lock, error)
	RoomSeq(room RoomID) (RoomSeq, error)
	GetWriteOutcome(room RoomID, op OpID) (*WriteOutcome, error)

	// Subscriptions and membership
	ListSubscribers(room RoomID) ([]Subscription, error)
	ListSubscriptions(session SessionID) ([]Subscription, error)
	ObserveIntent(session SessionID, room RoomID, revision int64) (IntentResult, error)
	IsMember(room RoomID, session SessionID) (bool, error)
	Authorize(actor Actor, room RoomID) error

	// Inbox
	ReplayInbox(session SessionID, after, through *InboxCursor, limit int, maxBytes int64) (InboxPage, error)
	InboxHighWater(session SessionID) (*InboxCursor, error)
	GetInboxReceipt(session SessionID, event EventID) (*InboxReceipt, error)

	// Work
	GetWork(kind string, id WorkID) (*WorkItem, error)
	ListParked(kind string, after WorkID, limit int) ([]WorkItem, error)
	// NextDue returns the earliest due time among claimable lane heads of the
	// partition (possibly <= now: work is due immediately). ok=false: none.
	NextDue(partition string, kinds []string) (due UnixMillis, ok bool, err error)

	// Ownership and directory
	LookupPartition(partition string) (*Owner, error)
	LookupGateway(session SessionID, now UnixMillis) (*GatewayEntry, error)

	// Push
	GetPushRegistrations(session SessionID) ([]PushRegistration, error)

	// Snapshots: page index >= 1.
	GetSnapshotPage(token []byte, index int, binding []byte, now UnixMillis) ([]byte, error)

	// NextExpiry is the earliest retention expiry of any expiring row.
	NextExpiry() (at UnixMillis, ok bool, err error)
}

// Tx is a read-write transaction handle. Every domain operation is atomic:
// one that returns an error has made no changes, and the Tx stays usable.
type Tx interface {
	ReadTx

	// ---- sessions ----
	AdmitSession(s Session) (Admission, error)
	// RotateSession replaces the session row only if it still equals expected.
	RotateSession(expected, next Session) (bool, error)
	// DestroySession reserves the identity forever and erases its authority,
	// subscriptions, intents, memberships, inbox, push state, push work,
	// snapshots and gateway row.
	DestroySession(id SessionID, now UnixMillis) error
	// ConsumeProof records a proof identity; ErrProofReplayed if unexpired
	// and already present.
	ConsumeProof(p ProofUse, now UnixMillis) error

	// ---- room write path ----
	CommitBatch(b CommitBatch) (CommitResult, error)
	// ReplaceWriteOutcome rewrites a committed outcome (agent completion).
	ReplaceWriteOutcome(room RoomID, op OpID, fence Fence, outcome []byte, now UnixMillis) error

	// ---- subscriptions and membership ----
	ApplyIntent(in SubscriptionIntent, now UnixMillis) (IntentResult, error)
	SetRoomPolicy(room RoomID, p RoomPolicy) error
	AddMember(room RoomID, session SessionID) error
	// RemoveMember revokes membership, deletes the subscription and purges
	// the session's pending inbox rows for the room.
	RemoveMember(room RoomID, session SessionID) error

	// ---- inbox ----
	AcceptInboxBatch(items []InboxItem, now UnixMillis) (AcceptResult, error)
	// Ack removes acknowledged rows (receipts are retained). Unknown ids are
	// ignored. At most 256 ids.
	Ack(session SessionID, events []EventID) (int, error)

	// ---- work ----
	EnqueueWork(spec WorkSpec, now UnixMillis) (WorkItem, error)
	ClaimDue(req ClaimRequest) ([]Claim, error)
	RenewWork(c Claim, now UnixMillis, leaseFor int64) error
	CompleteWork(c Claim, now UnixMillis) error
	// CompleteWorks settles up to MaxBatchItems claims at once, all or
	// nothing: every claim must still hold its lease (ErrLeaseLost
	// otherwise, and nothing is settled). Each lane changes once, so a
	// worker that delivered a run of one lane settles it in a bounded
	// number of statements.
	CompleteWorks(cs []Claim, now UnixMillis) error
	RetryWork(c Claim, at UnixMillis, reason string) error
	ParkWork(c Claim, reason string, now UnixMillis) error
	// ReleaseWork hands back a claim that was never started (a lane follower
	// whose predecessor retried, or a claim given up at shutdown): the item
	// returns to pending with its lease cleared and the claim's attempt
	// uncounted; not_before, cursor and order are unchanged. It requires the
	// current token (ErrLeaseLost otherwise).
	ReleaseWork(c Claim) error
	AdvanceWork(c Claim, cursor []byte) error
	ResolveGroups(req ResolveRequest) (Resolution, error)
	// ReplayParked returns a parked item to pending, due at now, with its
	// attempts reset and a fresh deadline (0 keeps none).
	ReplayParked(kind string, id WorkID, now UnixMillis, deadline UnixMillis) error
	// DiscardParked settles a parked item without running it.
	DiscardParked(kind string, id WorkID, now UnixMillis) error

	// ---- ownership and directory ----
	// ClaimPartition takes a free or expired partition (a new epoch) or
	// extends the caller's own live claim. Taking a new epoch voids every
	// work lease on the partition in the same transaction: leased items
	// return to pending with their token cleared (the attempt stays
	// counted), so the new owner claims them at once instead of waiting
	// out a prior owner's lease, and a deposed owner's late Complete,
	// Retry, Renew or Advance fails with ErrLeaseLost.
	ClaimPartition(partition, node, addr string, now UnixMillis, ttl int64) (Owner, error)
	RenewPartitions(node string, now UnixMillis, ttl int64) ([]string, error)
	ReleasePartition(partition, node string) error
	PutGateway(e GatewayEntry) error
	RenewGateways(node string, now UnixMillis, ttl int64) ([]SessionID, error)
	DeleteGateway(session SessionID, node, attachment string) error

	// ---- push ----
	ApplyPushCredential(session SessionID, backend int32, registration []byte, revision int64) (bool, error)
	InvalidatePushCredential(session SessionID, backend int32, registration []byte) (bool, error)

	// ---- snapshots ----
	PutSnapshot(l SnapshotLease, now UnixMillis) error

	// ---- maintenance ----
	// PruneExpired removes up to limit expired rows (receipts, settled work,
	// outcomes, proofs, snapshots). Returns how many it removed.
	PruneExpired(now UnixMillis, limit int) (int, error)
}

// InboxDigest is the identity digest of an inbox event: SHA-256 over a
// length-framed (room, seq, payload).
func InboxDigest(room RoomID, seq RoomSeq, payload []byte) []byte {
	h := sha256.New()
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(len(room)))
	h.Write(n[:])
	h.Write(room)
	binary.BigEndian.PutUint64(n[:], uint64(seq))
	h.Write(n[:])
	binary.BigEndian.PutUint64(n[:], uint64(len(payload)))
	h.Write(n[:])
	h.Write(payload)
	return h.Sum(nil)
}

// PayloadDigest is the SHA-256 of b (work identity dedup).
func PayloadDigest(b []byte) []byte {
	s := sha256.Sum256(b)
	return s[:]
}

// InboxRowBytes is the byte-ledger charge of one inbox row.
func InboxRowBytes(it InboxItem) int64 {
	return int64(len(it.Payload)+len(it.Session)+len(it.Event)+len(it.Room)) + 64
}
