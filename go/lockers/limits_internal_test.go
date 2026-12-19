package lockers

import (
	"reflect"
	"strings"
	"testing"

	"github.com/latenighthack/lockers/go/internal/room"
	"github.com/latenighthack/lockers/go/internal/store"
)

// TestZeroLimitsAreKotlinDefaults pins every default to the Kotlin
// ServerResourceLimits / LockersConfig value and proves the mapped store and
// room limits are exactly the Go defaults the host used before the knobs
// existed (so exposing them changes nothing until an operator sets one).
func TestZeroLimitsAreKotlinDefaults(t *testing.T) {
	got := Limits{}.withDefaults()
	want := Limits{
		MaxMessageBytes: 8 << 20, MaxLockerPayloadBytes: 1 << 20,
		RoomWritesPerSecond: 50, RoomWriteBurst: 100,
		RoomReadsPerSecond: 100, RoomReadBurst: 200, GlobalReadsPerSecond: 1000, GlobalReadBurst: 2000,
		GlobalCPUUnitsPerSecond: 2000, GlobalCPUBurst: 4000, MaxTrackedReadRooms: 4096,
		MaxSnapshotLockers: 10_000, MaxSnapshotBytes: 64 << 20, MaxSnapshotLeases: 128, MaxSnapshotLeasesPerRoom: 4,
		MaxSnapshotRetainedBytes: 256 << 20, SnapshotLeaseMillis: 60_000, MaxLegacySnapshotLockers: 1024,
		MaxSessions: 100_000, MaxReservedSessionIDs: 1_000_000, MaxOutstandingProofs: 1_000_000, MaxOutstandingProofsPerSession: 4096,
		MaxInboxEvents: 1_000_000, MaxInboxEventsPerSession: 10_000, MaxInboxBytes: 1 << 30, MaxInboxBytesPerSession: 64 << 20,
		MaxInboxReceipts: 10_000_000, MaxInboxReceiptsPerSession: 1_000_000,
		MaxRoomClaims: 1_000_000, MaxLockers: 1_000_000, MaxLockersPerRoom: 100_000, MaxLocks: 1_000_000, MaxLocksPerRoom: 10_000,
		MaxSubscriptions: 1_000_000, MaxSubscriptionsPerSession: 10_000, MaxSubscriptionsPerRoom: 1024,
		MaxSubscriptionIntents: 1_000_000, MaxSubscriptionIntentsPerSession: 10_000,
	}
	if got != want {
		t.Fatalf("defaults differ from Kotlin:\n got %+v\nwant %+v", got, want)
	}
	if got != DefaultLimits() {
		t.Fatal("DefaultLimits is not the zero Limits with defaults applied")
	}
	// Every field is non-zero by default (no knob silently stays "unset").
	v := reflect.ValueOf(got)
	for i := 0; i < v.NumField(); i++ {
		if v.Field(i).IsZero() {
			t.Errorf("%s has no default", v.Type().Field(i).Name)
		}
	}
	if err := (Limits{}).Validate(); err != nil {
		t.Fatalf("zero limits must validate: %v", err)
	}
	if s := got.storeLimits(); s != store.DefaultLimits() {
		t.Fatalf("store limits drifted from the pre-knob defaults:\n got %+v\nwant %+v", s, store.DefaultLimits())
	}
	if r := got.roomLimits(); r != room.DefaultLimits() {
		t.Fatalf("room limits drifted from the pre-knob defaults:\n got %+v\nwant %+v", r, room.DefaultLimits())
	}
}

func TestLimitsMapToStoreAndRoom(t *testing.T) {
	l := Limits{MaxSessions: 5, MaxReservedSessionIDs: 9, MaxLockersPerRoom: 7, MaxSnapshotRetainedBytes: 1234, MaxSnapshotLeasesPerRoom: 2,
		MaxSnapshotLockers: 11, MaxLegacySnapshotLockers: 3, RoomReadBurst: 5, RoomReadsPerSecond: 4, SnapshotLeaseMillis: 99}
	s, r := l.storeLimits(), l.roomLimits()
	if s.MaxSessions != 5 || s.MaxReservedSessionIDs != 9 || s.MaxLockersPerRoom != 7 || s.MaxSnapshotBytes != 1234 || s.MaxSnapshotLeasesRoom != 2 {
		t.Fatalf("store limits %+v", s)
	}
	if r.MaxSnapshotLockers != 11 || r.MaxLegacySnapshotLocker != 3 || r.RoomReadBurst != 5 || r.RoomReadsPerSecond != 4 || r.SnapshotLeaseMillis != 99 {
		t.Fatalf("room limits %+v", r)
	}
}

// TestLimitsValidate mirrors the require() calls of ServerResourceLimits.init.
func TestLimitsValidate(t *testing.T) {
	for name, tc := range map[string]struct {
		l    Limits
		want string // substring of the error; "" means valid
	}{
		"defaults":                    {Limits{}, ""},
		"raised":                      {Limits{MaxSessions: 5, MaxReservedSessionIDs: 5, RoomWritesPerSecond: 1000, RoomWriteBurst: 2000}, ""},
		"writes disabled":             {Limits{RoomWritesPerSecond: -1}, ""},
		"negative burst":              {Limits{RoomWriteBurst: -1}, "RoomWriteBurst"},
		"negative sessions":           {Limits{MaxSessions: -1}, "MaxSessions"},
		"reserved below sessions":     {Limits{MaxSessions: 10, MaxReservedSessionIDs: 9}, "MaxReservedSessionIDs"},
		"per-session proofs > global": {Limits{MaxOutstandingProofs: 10, MaxOutstandingProofsPerSession: 11}, "MaxOutstandingProofsPerSession"},
		"inbox events per > global":   {Limits{MaxInboxEvents: 10, MaxInboxEventsPerSession: 11}, "MaxInboxEventsPerSession"},
		"inbox bytes per > global":    {Limits{MaxInboxBytes: 10, MaxInboxBytesPerSession: 11}, "MaxInboxBytesPerSession"},
		"receipts per > global":       {Limits{MaxInboxReceipts: 10, MaxInboxReceiptsPerSession: 11}, "MaxInboxReceiptsPerSession"},
		"locks per room > global":     {Limits{MaxLocks: 10, MaxLocksPerRoom: 11}, "MaxLocksPerRoom"},
		"lockers per room > global":   {Limits{MaxLockers: 10, MaxLockersPerRoom: 11}, "MaxLockersPerRoom"},
		"subs per room > 1024":        {Limits{MaxSubscriptionsPerRoom: 1025}, "MaxSubscriptionsPerRoom"},
		"subs per session > global":   {Limits{MaxSubscriptions: 10, MaxSubscriptionsPerSession: 11}, "MaxSubscriptionsPerSession"},
		"intents per session > glob":  {Limits{MaxSubscriptionIntents: 10, MaxSubscriptionIntentsPerSession: 11}, "MaxSubscriptionIntentsPerSession"},
		"lease too long":              {Limits{SnapshotLeaseMillis: 3_600_001}, "SnapshotLeaseMillis"},
		"lease negative":              {Limits{SnapshotLeaseMillis: -5}, "SnapshotLeaseMillis"},
		"negative read rate":          {Limits{RoomReadsPerSecond: -1}, "RoomReadsPerSecond"},
		"negative cpu burst":          {Limits{GlobalCPUBurst: -1}, "GlobalCPUBurst"},
		"negative legacy cap":         {Limits{MaxLegacySnapshotLockers: -1}, "MaxLegacySnapshotLockers"},
	} {
		err := tc.l.Validate()
		switch {
		case tc.want == "" && err != nil:
			t.Errorf("%s: unexpected error %v", name, err)
		case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
			t.Errorf("%s: error %v, want mention of %s", name, err, tc.want)
		}
	}
	if _, err := New(Config{Limits: Limits{MaxSessions: -1}}); err == nil {
		t.Fatal("New must reject invalid limits")
	}
}
