// Package store defines the storage/domain layer of the Go Lockers server.
//
// The package is dialect-free: it declares domain types, errors and the
// transactional Store/Tx contract. Implementations live in subpackages
// (memstore, sqlite, postgres) and must pass storetest.Run. SQL types never
// appear in this API.
//
// Storage is blind: locker values, event payloads, lock states, outcomes and
// work payloads are opaque bytes that the store never parses or logs.
//
// Time is explicit. Every time-dependent operation takes a UnixMillis "now"
// from the caller's clock so that the in-memory double and the conformance
// suite are deterministic. See docs/go/STORE-DESIGN.md for the clock-authority
// rules in cluster mode.
package store

import (
	"bytes"
	"fmt"
)

// Identity types. All are opaque bytes; the store validates only their length.
type (
	SessionID []byte
	RoomID    []byte
	EventID   []byte
	LockerID  []byte
	// OpID is a client write request identity (write_request_id).
	OpID []byte
	// WorkID identifies a work item within its kind.
	WorkID []byte
)

// Distinct counters. They are deliberately different named types: a locker
// version is never a room sequence, an epoch is never a version.
type (
	// Version is a per-locker or per-lock-scope optimistic concurrency token.
	// 0 means "absent"; the first write produces 1.
	Version int64
	// RoomSeq orders a room's committed events. It increases by one per event
	// and is independent of any locker's version.
	RoomSeq int64
	// Epoch is the fencing token of a partition owner.
	Epoch int64
	// UnixMillis is wall-clock milliseconds since the Unix epoch.
	UnixMillis int64
)

// Identity length bounds (mirrors Kotlin ProtocolValidation.identity / op ids).
const (
	MaxIDBytes    = 128
	MinOpIDBytes  = 16
	MaxOpIDBytes  = 64
	DigestBytes   = 32
	MaxBatchItems = 1024
)

// ValidID reports whether b is a valid opaque identity (1..128 bytes).
func ValidID(b []byte) bool { return len(b) >= 1 && len(b) <= MaxIDBytes }

// ValidOpID reports whether b is a valid write request identity (16..64 bytes).
func ValidOpID(b []byte) bool { return len(b) >= MinOpIDBytes && len(b) <= MaxOpIDBytes }

// Actor is who performs an operation, for membership checks. System actors
// (server agents, delivery workers, operators) bypass membership.
type Actor struct {
	Session SessionID
	System  bool
}

// SystemActor is the actor for trusted in-process work.
var SystemActor = Actor{System: true}

// ---------- lockers and locks ----------

// LockerKey identifies a locker within a room.
type LockerKey struct {
	Keyspace int64
	ID       LockerID
}

func (k LockerKey) String() string { return fmt.Sprintf("%d/%x", k.Keyspace, []byte(k.ID)) }

// Compare orders keys by (keyspace, id bytes).
func (k LockerKey) Compare(o LockerKey) int {
	switch {
	case k.Keyspace < o.Keyspace:
		return -1
	case k.Keyspace > o.Keyspace:
		return 1
	}
	return bytes.Compare(k.ID, o.ID)
}

// Locker is a stored locker row. Deleted rows are tombstones: Value is empty
// and Version keeps advancing (a delete is a write). Rows are never removed,
// so a locker's version namespace is permanent.
type Locker struct {
	Room    RoomID
	Key     LockerKey
	Value   []byte
	Version Version
	Deleted bool
	// Seq is the room sequence after the commit that last wrote this row.
	Seq RoomSeq
}

// ScopeKind is the breadth of a lock. Values match Kotlin's scope_kind.
type ScopeKind int8

const (
	ScopeLocker   ScopeKind = 0
	ScopeKeyspace ScopeKind = 1
	ScopeRoom     ScopeKind = 2
)

// LockScope names one lockable scope of a room. Normalised form: room scopes
// have Keyspace 0 and nil Locker; keyspace scopes have nil Locker.
type LockScope struct {
	Kind     ScopeKind
	Keyspace int64
	Locker   LockerID
}

// Normalize returns the canonical form of s.
func (s LockScope) Normalize() LockScope {
	switch s.Kind {
	case ScopeRoom:
		return LockScope{Kind: ScopeRoom}
	case ScopeKeyspace:
		return LockScope{Kind: ScopeKeyspace, Keyspace: s.Keyspace}
	}
	return s
}

// Lock is the persisted state of one scope. Rows are never deleted: unlocking
// retires the scope by advancing Version, so stale authority stays rejectable.
// State is an opaque serialized common.v1.LockState; Locked mirrors its
// "locked" bit so the store can enforce LockHeld without parsing State.
type Lock struct {
	Room    RoomID
	Scope   LockScope
	Version Version
	Locked  bool
	State   []byte
}

// ---------- write path ----------

// Fence binds a mutation to the partition owner that admitted it. It is
// checked inside the commit. Epoch 0 means "unfenced" and is only accepted
// when the store is configured with Config.AllowUnfenced (single node).
type Fence struct {
	Partition string
	Node      string
	Epoch     Epoch
}

// LockerWrite is one compare-and-set locker mutation. ExpectedVersion 0 means
// "must not exist". The resulting version is ExpectedVersion+1.
type LockerWrite struct {
	Key             LockerKey
	ExpectedVersion Version
	Value           []byte
	Delete          bool
}

// LockPut sets a lock scope's state with CAS on its version. The resulting
// version is ExpectedVersion+1. Establish requires the scope to be currently
// unlocked (ErrLockHeld otherwise).
type LockPut struct {
	Scope           LockScope
	ExpectedVersion Version
	Locked          bool
	State           []byte
	Establish       bool
}

// LockGuard asserts that a scope's version is unchanged since the caller
// verified authority against it (0 = absent).
type LockGuard struct {
	Scope   LockScope
	Version Version
}

// EventSpec is an event to deliver to the room's subscribers. Payload is the
// opaque encoded event without its room sequence; the store assigns the
// sequence and stores it alongside.
type EventSpec struct {
	ID      EventID
	Payload []byte
}

// CommitBatch is everything one room mutation commits atomically.
type CommitBatch struct {
	Room RoomID
	// Partition is the owner partition used to index the batch's work.
	Partition string
	Fence     Fence
	Actor     Actor
	// Op is the write request identity. Nil means "no replay record".
	Op OpID
	// RequestDigest is the SHA-256 of the canonical request; required with Op.
	RequestDigest []byte
	// Outcome is the encoded response persisted for replay/GetWriteOutcome.
	Outcome []byte
	Writes  []LockerWrite
	Locks   []LockPut
	Guards  []LockGuard
	Events  []EventSpec
	// Work is extra durable work committed with the batch (e.g. an agent
	// journal entry). Lane defaults to the room; Partition defaults to the
	// batch partition.
	Work []WorkSpec
	Now  UnixMillis
}

// CommitResult reports the committed effect, or the replayed outcome.
type CommitResult struct {
	// Replayed is true when Op had already committed with the same digest;
	// nothing was applied and Outcome is the stored outcome.
	Replayed bool
	Outcome  []byte
	// Versions[i] is the new version of Writes[i].
	Versions []Version
	// LockVersions[i] is the new version of Locks[i].
	LockVersions []Version
	// Seqs[i] is the room sequence assigned to Events[i].
	Seqs []RoomSeq
	// RoomSeq is the room's sequence after the commit.
	RoomSeq RoomSeq
}

// WriteOutcome is the durable replay record of a committed operation.
type WriteOutcome struct {
	Room        RoomID
	Op          OpID
	Digest      []byte
	Outcome     []byte
	RoomSeq     RoomSeq
	CommittedAt UnixMillis
	ExpiresAt   UnixMillis
}

// ---------- ownership ----------

// Owner is the current claim row for a partition.
type Owner struct {
	Partition string
	Node      string
	Addr      string
	Epoch     Epoch
	ExpiresAt UnixMillis
}

// GatewayEntry records which node hosts a session's live stream.
type GatewayEntry struct {
	Session    SessionID
	Node       string
	Addr       string
	Attachment string
	ExpiresAt  UnixMillis
}

// ---------- sessions ----------

// Session is a live session's authority row.
type Session struct {
	ID                  SessionID
	NextKeyMaterial     []byte
	AuthorizedPublicKey []byte
}

// Admission is the outcome of AdmitSession.
type Admission int

const (
	AdmissionCreated Admission = iota + 1
	AdmissionExists
	AdmissionExhausted
	AdmissionNamespaceExhausted
)

// ProofUse records one consumed session proof.
type ProofUse struct {
	Identity  []byte // 32-byte digest of the proof
	Session   SessionID
	ExpiresAt UnixMillis
}

// ---------- subscriptions and membership ----------

// SubscriptionIntent is a revisioned desired subscription state.
type SubscriptionIntent struct {
	Session    SessionID
	Room       RoomID
	Revision   int64
	Subscribed bool
	// Owner is the owner verification of a subscribe. ApplyIntent stores it on
	// the active subscription (new or existing) whenever Subscribed is true and
	// the intent is not stale; the zero value means not verified.
	Owner OwnerVerification
}

// OwnerVerification records that a subscribe carried a valid owner
// attestation (owner-only access policies). Whole-room verification covers
// every keyspace; otherwise only Keyspace is covered.
type OwnerVerification struct {
	Verified  bool
	WholeRoom bool
	Keyspace  int64
}

// Covers reports whether delivery of an event in an owner-only keyspace to a
// subscription with this verification is allowed.
func (o OwnerVerification) Covers(keyspace int64) bool {
	return o.Verified && (o.WholeRoom || o.Keyspace == keyspace)
}

// IntentResult reports the authoritative revision after applying or observing
// an intent. Stale means the request was older than the stored revision (or,
// for Observe, not the active one) and nothing changed.
type IntentResult struct {
	Revision int64
	Stale    bool
}

// Subscription is an active (session, room) subscription. Since is the room
// sequence at subscribe time: only events with Seq > Since are delivered.
type Subscription struct {
	Session SessionID
	Room    RoomID
	Since   RoomSeq
	Owner   OwnerVerification
}

// RoomPolicy configures optional membership enforcement for a room. Rooms
// without a policy are open (authority is cryptographic, as in Kotlin).
type RoomPolicy struct {
	EnforceMembership bool
}

// ---------- inbox ----------

// InboxItem is one event offered to one session's inbox.
type InboxItem struct {
	Session SessionID
	Event   EventID
	Room    RoomID // empty for broadcasts
	Seq     RoomSeq
	Payload []byte
}

// AcceptResult classifies each offered item by index.
type AcceptResult struct {
	Accepted   []int
	Duplicates []int
	// Skipped items were not stored: revoked session or not a room member.
	Skipped []int
}

// InboxCursor is a position in a session's replay order (Seq, Event).
type InboxCursor struct {
	Seq   RoomSeq
	Event EventID
}

// Compare orders cursors by (Seq, Event bytes).
func (c InboxCursor) Compare(o InboxCursor) int {
	switch {
	case c.Seq < o.Seq:
		return -1
	case c.Seq > o.Seq:
		return 1
	}
	return bytes.Compare(c.Event, o.Event)
}

// InboxEntry is a pending inbox row.
type InboxEntry struct {
	Session    SessionID
	Event      EventID
	Room       RoomID
	Seq        RoomSeq
	Payload    []byte
	AcceptedAt UnixMillis
}

// Cursor returns the replay position of e.
func (e InboxEntry) Cursor() InboxCursor { return InboxCursor{Seq: e.Seq, Event: e.Event} }

// InboxPage is one bounded replay page. Next is nil when the range is done.
type InboxPage struct {
	Entries []InboxEntry
	Next    *InboxCursor
}

// InboxReceipt survives acknowledgement so a retried delivery with the same
// identity is a no-op and one with different bytes is rejected.
type InboxReceipt struct {
	Session   SessionID
	Event     EventID
	Digest    []byte
	ExpiresAt UnixMillis
}

// ---------- work ----------

// Well-known work kinds. Extensions may use their own kinds.
const (
	KindDelivery     = "delivery"
	KindPushDelivery = "push_delivery"
	KindAgent        = "agent"
	KindPush         = "push"
)

// WorkState is the lifecycle state of a work item.
type WorkState int8

const (
	WorkPending WorkState = iota + 1
	WorkLeased
	WorkDone
	WorkParked
)

func (s WorkState) String() string {
	switch s {
	case WorkPending:
		return "pending"
	case WorkLeased:
		return "leased"
	case WorkDone:
		return "done"
	case WorkParked:
		return "parked"
	}
	return fmt.Sprintf("WorkState(%d)", int(s))
}

// WorkSpec describes durable pending work. Items sharing (Kind, Lane) are
// processed strictly in enqueue order: only the lane head is claimable.
// An empty Lane makes the item its own lane (unordered).
type WorkSpec struct {
	Kind      string
	ID        WorkID
	Partition string
	Lane      []byte
	Room      RoomID
	Seq       RoomSeq
	// Session optionally ties the item to a session so DestroySession purges it.
	Session SessionID
	Payload []byte
	// Cause is a short non-secret label of why the work exists.
	Cause       string
	NotBefore   UnixMillis
	Deadline    UnixMillis // 0 = none
	MaxAttempts int32      // 0 = unlimited
	// RetainFor keeps a Done item (for identity dedup) this long; 0 deletes it.
	RetainFor int64
}

// WorkItem is a stored work item.
type WorkItem struct {
	WorkSpec
	Order        int64
	State        WorkState
	Attempts     int32
	LeaseOwner   string
	LeaseToken   string
	LeaseUntil   UnixMillis
	Cursor       []byte
	ParkedReason string
	// LastError is the reason given to the latest RetryWork (non-secret).
	LastError string
	CreatedAt UnixMillis
	// CompletedAt is when the item settled (Done) or was parked (Parked).
	CompletedAt UnixMillis
}

// DueAt is when the item next becomes claimable if it heads its lane.
func (w WorkItem) DueAt() UnixMillis {
	if w.State == WorkLeased && w.LeaseUntil > w.NotBefore {
		return w.LeaseUntil
	}
	return w.NotBefore
}

// Claim is a leased work item. Token proves the lease.
type Claim struct {
	Item  WorkItem
	Token string
}

// ClaimRequest bounds one ClaimDue drain.
type ClaimRequest struct {
	Partition string
	Kinds     []string // empty = all kinds
	Owner     string
	Now       UnixMillis
	LeaseFor  int64 // ms, 1..30000
	MaxLanes  int   // 1..64
	PerLane   int   // 1..64
	MaxBytes  int64 // payload byte budget across the claim; 0 = 16 MiB
	// Fence (optional; Epoch 0 = unfenced) makes the claim conditional on
	// the caller still holding the partition at that epoch, checked in the
	// claim transaction like a commit fence (NOT_OWNER / EPOCH_STALE). A
	// deposed owner therefore never claims work its successor recovered.
	Fence Fence
}

// ResolveRequest bounds recipient expansion for one delivery claim.
type ResolveRequest struct {
	Claim             Claim
	Now               UnixMillis
	MaxRecipients     int   // 1..1024
	MaxExpansionBytes int64 // 0 = 64 MiB
	// OwnerOnlyKeyspace, when set, restricts recipients to subscriptions whose
	// owner verification covers that keyspace (the event is in an owner-only
	// keyspace).
	OwnerOnlyKeyspace *int64
}

// RecipientGroup is a set of recipients hosted by one gateway node. Node ""
// groups offline sessions (inbox-only delivery).
type RecipientGroup struct {
	Node     string
	Addr     string
	Sessions []SessionID
}

// Resolution is one bounded page of recipients for a delivery.
type Resolution struct {
	Groups []RecipientGroup
	// Cursor is the last session in this page; persist it with AdvanceWork
	// after the page is durably accepted.
	Cursor []byte
	// Done is true when no recipients remain after Cursor.
	Done bool
}

// RecipientExpansionBytes mirrors Kotlin InboxAdmission.recipientExpansionBytes.
func RecipientExpansionBytes(eventBytes, sessionBytes int) int64 {
	return 2*int64(eventBytes) + 2*int64(sessionBytes) + 1024
}

// ---------- push ----------

// PushRegistration is one backend credential of a session.
type PushRegistration struct {
	Backend      int32
	Registration []byte
}

// ---------- snapshots ----------

// SnapshotLease stores the continuation pages of one paged snapshot.
type SnapshotLease struct {
	Token   []byte // 32 bytes
	Binding []byte // 32 bytes
	Room    RoomID
	Session SessionID
	Expiry  UnixMillis
	// Pages[i] is the encoded page with index i+1 (page 0 is returned inline).
	Pages [][]byte
}
