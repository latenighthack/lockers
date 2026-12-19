package room

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"slices"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	"github.com/latenighthack/lockers/go/internal/store"
)

// Snapshot operations bound into page tokens (SnapshotStore operation ids).
const (
	snapshotGetAll    = 0
	snapshotSubscribe = 1
)

// validateSnapshotPaging is SnapshotStore.validate.
func validateSnapshotPaging(pageSize int32, token []byte) error {
	if pageSize < 0 || pageSize > 64 || (len(token) != 0 && (pageSize == 0 || len(token) != 36)) {
		return invalidArgument("Invalid snapshot paging request")
	}
	return nil
}

// snapshotBinding is SnapshotStore.binding (a DataOutputStream layout).
func snapshotBinding(op int32, room, session []byte, spaces []int64, pageSize int32, intentRevision int64) []byte {
	var b []byte
	b = binary.BigEndian.AppendUint32(b, uint32(op))
	b = binary.BigEndian.AppendUint32(b, uint32(pageSize))
	b = binary.BigEndian.AppendUint32(b, uint32(len(room)))
	b = append(b, room...)
	b = binary.BigEndian.AppendUint32(b, uint32(len(session)))
	b = append(b, session...)
	sorted := slices.Clone(spaces)
	slices.Sort(sorted)
	b = binary.BigEndian.AppendUint32(b, uint32(len(sorted)))
	for _, s := range sorted {
		b = binary.BigEndian.AppendUint64(b, uint64(s))
	}
	if intentRevision > 0 { // historical revision-zero bindings are preserved
		b = binary.BigEndian.AppendUint64(b, uint64(intentRevision))
	}
	sum := sha256.Sum256(b)
	return sum[:]
}

func distinctSpaces(values []int64) []int64 {
	out := []int64{}
	seen := map[int64]bool{}
	for _, v := range values {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	return out
}

// snapshotNext is SnapshotStore.next.
func (s *Service) snapshotNext(tx store.ReadTx, op int32, room, session []byte, spaces []int64, pageSize int32, token []byte,
	intentRevision int64, now store.UnixMillis) (*roomv1.GetAllLockersResponse, error) {
	if err := validateSnapshotPaging(pageSize, token); err != nil {
		return nil, err
	}
	index := int(int32(binary.BigEndian.Uint32(token[32:])))
	if index < 1 {
		return nil, invalidArgument("Expired or foreign snapshot page")
	}
	page, err := tx.GetSnapshotPage(token[:32], index, snapshotBinding(op, room, session, spaces, pageSize, intentRevision), now)
	switch {
	case errors.Is(err, store.ErrNotFound):
		return nil, invalidArgument("Unknown snapshot page")
	case errors.Is(err, store.ErrInvalid):
		return nil, invalidArgument("Expired or foreign snapshot page")
	case err != nil:
		return nil, storeStatus(err)
	}
	out := &roomv1.GetAllLockersResponse{}
	if err := proto.Unmarshal(page, out); err != nil {
		return nil, invalidArgument("Unknown snapshot page")
	}
	return out, nil
}

// snapshotCreate is SnapshotStore.create: it returns the first page inline and
// stores the remaining immutable pages under a lease.
func (s *Service) snapshotCreate(tx store.Tx, op int32, room, session []byte, spaces []int64, pageSize int32, sequence int64,
	lockers []*commonv1.IdentifiedLocker, intentRevision int64, now store.UnixMillis) (*roomv1.GetAllLockersResponse, error) {
	if err := validateSnapshotPaging(pageSize, nil); err != nil {
		return nil, err
	}
	var total int64
	var chunks [][]*commonv1.IdentifiedLocker
	var chunk []*commonv1.IdentifiedLocker
	chunkBytes := 1024
	for _, l := range lockers {
		size := proto.Size(l) + 16
		total += int64(size)
		if size+1024 > maxEnvelopeBytes || total > s.limits.MaxSnapshotBytes || len(lockers) > s.limits.MaxSnapshotLockers {
			return nil, protocolCapacityExceeded("Snapshot exceeds capture capacity")
		}
		if pageSize > 0 && (len(chunk) == int(pageSize) || chunkBytes+size > maxEnvelopeBytes) {
			chunks = append(chunks, chunk)
			chunk, chunkBytes = nil, 1024
		}
		chunk = append(chunk, l)
		chunkBytes += size
	}
	if pageSize == 0 {
		if len(lockers) > s.limits.MaxLegacySnapshotLocker || chunkBytes > maxEnvelopeBytes {
			return nil, protocolCapacityExceeded("Complete legacy snapshot exceeds envelope; select paging")
		}
		return &roomv1.GetAllLockersResponse{Lockers: lockers, RoomSequence: sequence}, nil
	}
	if len(chunk) > 0 || len(chunks) == 0 {
		chunks = append(chunks, chunk)
	}
	if len(chunks) == 1 {
		return &roomv1.GetAllLockersResponse{Lockers: chunks[0], RoomSequence: sequence}, nil
	}
	token := make([]byte, 32)
	if _, err := rand.Read(token); err != nil {
		return nil, err
	}
	pageToken := func(i int) []byte { return binary.BigEndian.AppendUint32(slices.Clone(token), uint32(i)) }
	responses := make([]*roomv1.GetAllLockersResponse, len(chunks))
	for i, rows := range chunks {
		r := &roomv1.GetAllLockersResponse{Lockers: rows, RoomSequence: sequence}
		if i+1 < len(chunks) {
			r.NextPageToken = pageToken(i + 1)
		}
		responses[i] = r
	}
	pages := make([][]byte, 0, len(chunks)-1)
	for _, r := range responses[1:] {
		b, err := proto.Marshal(r)
		if err != nil {
			return nil, err
		}
		pages = append(pages, b)
	}
	err := tx.PutSnapshot(store.SnapshotLease{Token: token, Binding: snapshotBinding(op, room, session, spaces, pageSize, intentRevision),
		Room: store.RoomID(room), Session: store.SessionID(session), Expiry: now + store.UnixMillis(s.limits.SnapshotLeaseMillis), Pages: pages}, now)
	if err != nil {
		if errors.Is(err, store.ErrQuota) {
			return nil, resourceExhausted(msgSnapshotLease)
		}
		return nil, storeStatus(err)
	}
	return responses[0], nil
}

// storedRead is RoomServiceImpl.storedRead: a validated read of a stored row.
type storedRead struct {
	value *commonv1.IdentifiedLocker
	valid bool
}

func (s *Service) readStored(locks *lockView, l store.Locker) (storedRead, error) {
	id := &commonv1.LockerId{RawValue: l.Key.ID, Keyspace: &commonv1.LockerKeyspace{Value: l.Key.Keyspace}}
	var body *commonv1.Locker
	if !l.Deleted && wireValid(l.Value) {
		b := &commonv1.Locker{}
		if proto.Unmarshal(l.Value, b) == nil {
			body = b
		}
	}
	valid := l.Deleted || (body != nil && envelopeSupported(body))
	state, err := locks.effectiveState(l.Key.Keyspace, l.Key.ID)
	if err != nil {
		return storedRead{}, err
	}
	out := &commonv1.IdentifiedLocker{LockerId: id, Version: int64(l.Version), LockState: state}
	if valid {
		out.Locker = body
	}
	return storedRead{value: out, valid: valid}, nil
}

// captureSnapshot reads every locker of the room (optionally filtered to
// keyspaces) in (keyspace, id) order, bounded by the capture limits.
// hide, when set, omits lockers of the keyspaces it selects (the non-owner
// view of owner-only keyspaces).
func (s *Service) captureSnapshot(tx store.ReadTx, locks *lockView, actor store.Actor, room []byte, spaces []int64,
	hide func(keyspace int64) bool) ([]storedRead, error) {
	var reads []storedRead
	var bytes int64
	var filter *int64
	if len(spaces) == 1 {
		filter = &spaces[0]
	}
	var after *store.LockerKey
	for {
		rows, next, err := tx.ListLockers(actor, store.RoomID(room), filter, after, store.MaxBatchItems)
		if err != nil {
			return nil, storeStatus(err)
		}
		for _, l := range rows {
			if len(spaces) > 1 && !slices.Contains(spaces, l.Key.Keyspace) {
				continue
			}
			if hide != nil && hide(l.Key.Keyspace) {
				continue
			}
			read, err := s.readStored(locks, l)
			if err != nil {
				return nil, err
			}
			bytes += int64(proto.Size(read.value) + 16)
			if len(reads) == s.limits.MaxSnapshotLockers || bytes > s.limits.MaxSnapshotBytes {
				return nil, protocolCapacityExceeded("Snapshot capture capacity exhausted")
			}
			reads = append(reads, read)
		}
		if next == nil {
			return reads, nil
		}
		after = next
	}
}
