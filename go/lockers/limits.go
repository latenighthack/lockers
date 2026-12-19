package lockers

import (
	"fmt"

	"github.com/latenighthack/lockers/go/internal/room"
	"github.com/latenighthack/lockers/go/internal/store"
)

// DefaultLimits returns the Kotlin defaults (ServerResourceLimits and
// LockersConfig). MaxMessageBytes and MaxLockerPayloadBytes carry their own
// defaults.
func DefaultLimits() Limits {
	return Limits{
		MaxMessageBytes:       defaultMaxMessageBytes,
		MaxLockerPayloadBytes: defaultMaxLockerPayloadBytes,
		RoomWritesPerSecond:   50, RoomWriteBurst: 100,
		RoomReadsPerSecond: 100, RoomReadBurst: 200,
		GlobalReadsPerSecond: 1000, GlobalReadBurst: 2000,
		GlobalCPUUnitsPerSecond: 2000, GlobalCPUBurst: 4000,
		MaxTrackedReadRooms: 4096,
		MaxSnapshotLockers:  10_000, MaxSnapshotBytes: 64 << 20,
		MaxSnapshotLeases: 128, MaxSnapshotLeasesPerRoom: 4,
		MaxSnapshotRetainedBytes: 256 << 20, SnapshotLeaseMillis: 60_000,
		MaxLegacySnapshotLockers: 1024,
		MaxSessions:              100_000, MaxReservedSessionIDs: 1_000_000,
		MaxOutstandingProofs: 1_000_000, MaxOutstandingProofsPerSession: 4096,
		MaxInboxEvents: 1_000_000, MaxInboxEventsPerSession: 10_000,
		MaxInboxBytes: 1 << 30, MaxInboxBytesPerSession: 64 << 20,
		MaxInboxReceipts: 10_000_000, MaxInboxReceiptsPerSession: 1_000_000,
		MaxRoomClaims: 1_000_000, MaxLockers: 1_000_000, MaxLockersPerRoom: 100_000,
		MaxLocks: 1_000_000, MaxLocksPerRoom: 10_000,
		MaxSubscriptions: 1_000_000, MaxSubscriptionsPerSession: 10_000, MaxSubscriptionsPerRoom: 1024,
		MaxSubscriptionIntents: 1_000_000, MaxSubscriptionIntentsPerSession: 10_000,
	}
}

// withDefaults fills every zero field with the Kotlin default. A negative
// RoomWritesPerSecond is kept: it disables the per-room write limiter.
func (l Limits) withDefaults() Limits {
	d := DefaultLimits()
	if l.MaxMessageBytes == 0 {
		l.MaxMessageBytes = d.MaxMessageBytes
	}
	if l.MaxLockerPayloadBytes == 0 {
		l.MaxLockerPayloadBytes = d.MaxLockerPayloadBytes
	}
	for _, f := range []struct{ v, def *int64 }{
		{&l.RoomWritesPerSecond, &d.RoomWritesPerSecond}, {&l.RoomWriteBurst, &d.RoomWriteBurst},
		{&l.RoomReadsPerSecond, &d.RoomReadsPerSecond}, {&l.RoomReadBurst, &d.RoomReadBurst},
		{&l.GlobalReadsPerSecond, &d.GlobalReadsPerSecond}, {&l.GlobalReadBurst, &d.GlobalReadBurst},
		{&l.GlobalCPUUnitsPerSecond, &d.GlobalCPUUnitsPerSecond}, {&l.GlobalCPUBurst, &d.GlobalCPUBurst},
		{&l.MaxTrackedReadRooms, &d.MaxTrackedReadRooms},
		{&l.MaxSnapshotLockers, &d.MaxSnapshotLockers}, {&l.MaxSnapshotBytes, &d.MaxSnapshotBytes},
		{&l.MaxSnapshotLeases, &d.MaxSnapshotLeases}, {&l.MaxSnapshotLeasesPerRoom, &d.MaxSnapshotLeasesPerRoom},
		{&l.MaxSnapshotRetainedBytes, &d.MaxSnapshotRetainedBytes}, {&l.SnapshotLeaseMillis, &d.SnapshotLeaseMillis},
		{&l.MaxLegacySnapshotLockers, &d.MaxLegacySnapshotLockers},
		{&l.MaxSessions, &d.MaxSessions}, {&l.MaxReservedSessionIDs, &d.MaxReservedSessionIDs},
		{&l.MaxOutstandingProofs, &d.MaxOutstandingProofs}, {&l.MaxOutstandingProofsPerSession, &d.MaxOutstandingProofsPerSession},
		{&l.MaxInboxEvents, &d.MaxInboxEvents}, {&l.MaxInboxEventsPerSession, &d.MaxInboxEventsPerSession},
		{&l.MaxInboxBytes, &d.MaxInboxBytes}, {&l.MaxInboxBytesPerSession, &d.MaxInboxBytesPerSession},
		{&l.MaxInboxReceipts, &d.MaxInboxReceipts}, {&l.MaxInboxReceiptsPerSession, &d.MaxInboxReceiptsPerSession},
		{&l.MaxRoomClaims, &d.MaxRoomClaims}, {&l.MaxLockers, &d.MaxLockers}, {&l.MaxLockersPerRoom, &d.MaxLockersPerRoom},
		{&l.MaxLocks, &d.MaxLocks}, {&l.MaxLocksPerRoom, &d.MaxLocksPerRoom},
		{&l.MaxSubscriptions, &d.MaxSubscriptions}, {&l.MaxSubscriptionsPerSession, &d.MaxSubscriptionsPerSession},
		{&l.MaxSubscriptionsPerRoom, &d.MaxSubscriptionsPerRoom},
		{&l.MaxSubscriptionIntents, &d.MaxSubscriptionIntents}, {&l.MaxSubscriptionIntentsPerSession, &d.MaxSubscriptionIntentsPerSession},
	} {
		if *f.v == 0 {
			*f.v = *f.def
		}
	}
	return l
}

// Validate applies the Kotlin defaults and then the ServerResourceLimits
// invariants (its init-block require calls), so a configuration Kotlin would
// refuse at boot is refused here with the offending field named.
func (l Limits) Validate() error {
	l = l.withDefaults()
	type check struct {
		ok   bool
		what string
	}
	positive := func(name string, v int64) check { return check{v > 0, name + " must be positive"} }
	within := func(name string, v, hi int64, hiName string) check {
		return check{v >= 1 && v <= hi, fmt.Sprintf("%s must be in 1..%s (%d)", name, hiName, hi)}
	}
	checks := []check{
		{l.MaxMessageBytes > 0, "MaxMessageBytes must be positive"},
		{l.MaxLockerPayloadBytes > 0, "MaxLockerPayloadBytes must be positive"},
		positive("RoomWriteBurst", l.RoomWriteBurst),
		positive("MaxSessions", l.MaxSessions),
		check{l.MaxReservedSessionIDs >= l.MaxSessions, fmt.Sprintf("MaxReservedSessionIDs must be at least MaxSessions (%d)", l.MaxSessions)},
		positive("MaxOutstandingProofs", l.MaxOutstandingProofs),
		within("MaxOutstandingProofsPerSession", l.MaxOutstandingProofsPerSession, l.MaxOutstandingProofs, "MaxOutstandingProofs"),
		positive("MaxInboxBytes", l.MaxInboxBytes),
		within("MaxInboxBytesPerSession", l.MaxInboxBytesPerSession, l.MaxInboxBytes, "MaxInboxBytes"),
		positive("MaxInboxEvents", l.MaxInboxEvents),
		within("MaxInboxEventsPerSession", l.MaxInboxEventsPerSession, l.MaxInboxEvents, "MaxInboxEvents"),
		positive("MaxInboxReceipts", l.MaxInboxReceipts),
		within("MaxInboxReceiptsPerSession", l.MaxInboxReceiptsPerSession, l.MaxInboxReceipts, "MaxInboxReceipts"),
		positive("MaxRoomClaims", l.MaxRoomClaims),
		positive("MaxLocks", l.MaxLocks),
		within("MaxLocksPerRoom", l.MaxLocksPerRoom, l.MaxLocks, "MaxLocks"),
		positive("MaxSubscriptionIntents", l.MaxSubscriptionIntents),
		within("MaxSubscriptionIntentsPerSession", l.MaxSubscriptionIntentsPerSession, l.MaxSubscriptionIntents, "MaxSubscriptionIntents"),
		positive("MaxSubscriptions", l.MaxSubscriptions),
		within("MaxSubscriptionsPerSession", l.MaxSubscriptionsPerSession, l.MaxSubscriptions, "MaxSubscriptions"),
		within("MaxSubscriptionsPerRoom", l.MaxSubscriptionsPerRoom, 1024, "1024"),
		positive("MaxLockers", l.MaxLockers),
		within("MaxLockersPerRoom", l.MaxLockersPerRoom, l.MaxLockers, "MaxLockers"),
		positive("MaxSnapshotLeasesPerRoom", l.MaxSnapshotLeasesPerRoom),
		positive("MaxSnapshotRetainedBytes", l.MaxSnapshotRetainedBytes),
		positive("MaxSnapshotLockers", l.MaxSnapshotLockers),
		positive("MaxSnapshotBytes", l.MaxSnapshotBytes),
		positive("MaxSnapshotLeases", l.MaxSnapshotLeases),
		positive("GlobalCPUUnitsPerSecond", l.GlobalCPUUnitsPerSecond),
		positive("GlobalCPUBurst", l.GlobalCPUBurst),
		positive("GlobalReadsPerSecond", l.GlobalReadsPerSecond),
		positive("GlobalReadBurst", l.GlobalReadBurst),
		positive("RoomReadsPerSecond", l.RoomReadsPerSecond),
		positive("RoomReadBurst", l.RoomReadBurst),
		positive("MaxTrackedReadRooms", l.MaxTrackedReadRooms),
		check{l.SnapshotLeaseMillis >= 1 && l.SnapshotLeaseMillis <= 3_600_000, "SnapshotLeaseMillis must be in 1..3600000"},
		positive("MaxLegacySnapshotLockers", l.MaxLegacySnapshotLockers),
	}
	for _, c := range checks {
		if !c.ok {
			return fmt.Errorf("lockers: invalid limits: %s", c.what)
		}
	}
	return nil
}

// storeLimits is the storage bound set: Kotlin's configurable fields over the
// Go store defaults for everything Kotlin does not expose.
func (l Limits) storeLimits() store.Limits {
	l = l.withDefaults()
	s := store.DefaultLimits()
	s.MaxSessions, s.MaxReservedSessionIDs = l.MaxSessions, l.MaxReservedSessionIDs
	s.MaxProofs, s.MaxProofsPerSession = l.MaxOutstandingProofs, l.MaxOutstandingProofsPerSession
	s.MaxInboxEvents, s.MaxInboxEventsPerSess = l.MaxInboxEvents, l.MaxInboxEventsPerSession
	s.MaxInboxBytes, s.MaxInboxBytesPerSess = l.MaxInboxBytes, l.MaxInboxBytesPerSession
	s.MaxInboxReceipts, s.MaxInboxReceiptsPerSess = l.MaxInboxReceipts, l.MaxInboxReceiptsPerSession
	s.MaxPartitions = l.MaxRoomClaims
	s.MaxLockers, s.MaxLockersPerRoom = l.MaxLockers, l.MaxLockersPerRoom
	s.MaxLocks, s.MaxLocksPerRoom = l.MaxLocks, l.MaxLocksPerRoom
	s.MaxSubscriptions, s.MaxSubscriptionsPerSess, s.MaxSubscriptionsPerRoom = l.MaxSubscriptions, l.MaxSubscriptionsPerSession, l.MaxSubscriptionsPerRoom
	s.MaxIntents, s.MaxIntentsPerSession = l.MaxSubscriptionIntents, l.MaxSubscriptionIntentsPerSession
	s.MaxSnapshotLeases, s.MaxSnapshotLeasesRoom = l.MaxSnapshotLeases, l.MaxSnapshotLeasesPerRoom
	s.MaxSnapshotBytes = l.MaxSnapshotRetainedBytes
	return s
}

// roomLimits is the room service's admission set.
func (l Limits) roomLimits() room.Limits {
	l = l.withDefaults()
	return room.Limits{
		MaxSnapshotLockers: int(l.MaxSnapshotLockers), MaxSnapshotBytes: l.MaxSnapshotBytes,
		SnapshotLeaseMillis: l.SnapshotLeaseMillis, MaxLegacySnapshotLocker: int(l.MaxLegacySnapshotLockers),
		GlobalCPUUnitsPerSecond: int(l.GlobalCPUUnitsPerSecond), GlobalCPUBurst: int(l.GlobalCPUBurst),
		GlobalReadsPerSecond: int(l.GlobalReadsPerSecond), GlobalReadBurst: int(l.GlobalReadBurst),
		RoomReadsPerSecond: int(l.RoomReadsPerSecond), RoomReadBurst: int(l.RoomReadBurst),
		MaxTrackedReadRooms: int(l.MaxTrackedReadRooms), MaxSubscriptionsPerRoom: int(l.MaxSubscriptionsPerRoom),
	}
}
