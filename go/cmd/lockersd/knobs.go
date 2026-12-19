package main

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/latenighthack/lockers/go/lockers"
)

// extraConfig is applied to the host configuration in run (resource limits
// and push settings from flags and the Kotlin environment variables).
var extraConfig func(*lockers.Config)

// knob is one resource limit: a flag named after the Kotlin environment
// variable (LOCKERS_MAX_SESSIONS -> --max-sessions). The environment variable
// supplies the value when the flag is absent, as the Kotlin server reads it.
// Zero (the flag default) means the Kotlin default, shown in the usage text.
type knob struct {
	env string
	def int64
	ptr func(*lockers.Limits) *int64
	doc string
}

func (k knob) flagName() string {
	return strings.ReplaceAll(strings.ToLower(strings.TrimPrefix(k.env, "LOCKERS_")), "_", "-")
}

var limitKnobs = []knob{
	{"LOCKERS_ROOM_READS_PER_SEC", 100, func(l *lockers.Limits) *int64 { return &l.RoomReadsPerSecond }, "per-room sustained reads/s"},
	{"LOCKERS_ROOM_READ_BURST", 200, func(l *lockers.Limits) *int64 { return &l.RoomReadBurst }, "per-room read burst"},
	{"LOCKERS_READS_PER_SEC", 1000, func(l *lockers.Limits) *int64 { return &l.GlobalReadsPerSecond }, "global sustained reads/s"},
	{"LOCKERS_READ_BURST", 2000, func(l *lockers.Limits) *int64 { return &l.GlobalReadBurst }, "global read burst"},
	{"LOCKERS_CPU_UNITS_PER_SEC", 2000, func(l *lockers.Limits) *int64 { return &l.GlobalCPUUnitsPerSecond }, "global CPU admission units/s"},
	{"LOCKERS_CPU_BURST", 4000, func(l *lockers.Limits) *int64 { return &l.GlobalCPUBurst }, "global CPU admission burst"},
	{"LOCKERS_MAX_READ_ROOM_BUCKETS", 4096, func(l *lockers.Limits) *int64 { return &l.MaxTrackedReadRooms }, "rooms with a tracked read bucket"},
	{"LOCKERS_MAX_SNAPSHOT_LOCKERS", 10000, func(l *lockers.Limits) *int64 { return &l.MaxSnapshotLockers }, "lockers captured by one snapshot"},
	{"LOCKERS_MAX_SNAPSHOT_BYTES", 64 << 20, func(l *lockers.Limits) *int64 { return &l.MaxSnapshotBytes }, "bytes captured by one snapshot"},
	{"LOCKERS_MAX_SNAPSHOT_LEASES", 128, func(l *lockers.Limits) *int64 { return &l.MaxSnapshotLeases }, "concurrent snapshot leases"},
	{"LOCKERS_MAX_ROOM_SNAPSHOT_LEASES", 4, func(l *lockers.Limits) *int64 { return &l.MaxSnapshotLeasesPerRoom }, "snapshot leases per room"},
	{"LOCKERS_MAX_RETAINED_SNAPSHOT_BYTES", 256 << 20, func(l *lockers.Limits) *int64 { return &l.MaxSnapshotRetainedBytes }, "bytes retained by snapshot leases"},
	{"LOCKERS_SNAPSHOT_LEASE_MS", 60000, func(l *lockers.Limits) *int64 { return &l.SnapshotLeaseMillis }, "snapshot lease lifetime in ms (1..3600000)"},
	{"LOCKERS_MAX_LEGACY_SNAPSHOT_LOCKERS", 1024, func(l *lockers.Limits) *int64 { return &l.MaxLegacySnapshotLockers }, "GetAllLockers cap"},
	{"LOCKERS_MAX_SESSIONS", 100000, func(l *lockers.Limits) *int64 { return &l.MaxSessions }, "live sessions"},
	{"LOCKERS_MAX_RESERVED_SESSION_IDS", 1000000, func(l *lockers.Limits) *int64 { return &l.MaxReservedSessionIDs }, "live plus revoked session ids"},
	{"LOCKERS_MAX_PROOFS", 1000000, func(l *lockers.Limits) *int64 { return &l.MaxOutstandingProofs }, "outstanding session proofs"},
	{"LOCKERS_MAX_SESSION_PROOFS", 4096, func(l *lockers.Limits) *int64 { return &l.MaxOutstandingProofsPerSession }, "outstanding proofs per session"},
	{"LOCKERS_MAX_INBOX_EVENTS", 1000000, func(l *lockers.Limits) *int64 { return &l.MaxInboxEvents }, "inbox events"},
	{"LOCKERS_MAX_SESSION_INBOX_EVENTS", 10000, func(l *lockers.Limits) *int64 { return &l.MaxInboxEventsPerSession }, "inbox events per session"},
	{"LOCKERS_MAX_INBOX_BYTES", 1 << 30, func(l *lockers.Limits) *int64 { return &l.MaxInboxBytes }, "inbox bytes"},
	{"LOCKERS_MAX_SESSION_INBOX_BYTES", 64 << 20, func(l *lockers.Limits) *int64 { return &l.MaxInboxBytesPerSession }, "inbox bytes per session"},
	{"LOCKERS_MAX_INBOX_RECEIPTS", 10000000, func(l *lockers.Limits) *int64 { return &l.MaxInboxReceipts }, "inbox receipts"},
	{"LOCKERS_MAX_SESSION_INBOX_RECEIPTS", 1000000, func(l *lockers.Limits) *int64 { return &l.MaxInboxReceiptsPerSession }, "inbox receipts per session"},
	{"LOCKERS_MAX_ROOM_CLAIMS", 1000000, func(l *lockers.Limits) *int64 { return &l.MaxRoomClaims }, "owned work partitions (Kotlin: room claims)"},
	{"LOCKERS_MAX_STORED_LOCKERS", 1000000, func(l *lockers.Limits) *int64 { return &l.MaxLockers }, "stored lockers"},
	{"LOCKERS_MAX_ROOM_LOCKERS", 100000, func(l *lockers.Limits) *int64 { return &l.MaxLockersPerRoom }, "lockers per room"},
	{"LOCKERS_MAX_LOCK_HISTORY", 1000000, func(l *lockers.Limits) *int64 { return &l.MaxLocks }, "lock history entries"},
	{"LOCKERS_MAX_ROOM_LOCK_HISTORY", 10000, func(l *lockers.Limits) *int64 { return &l.MaxLocksPerRoom }, "lock history entries per room"},
	{"LOCKERS_MAX_SUBSCRIPTIONS", 1000000, func(l *lockers.Limits) *int64 { return &l.MaxSubscriptions }, "subscriptions"},
	{"LOCKERS_MAX_SESSION_SUBSCRIPTIONS", 10000, func(l *lockers.Limits) *int64 { return &l.MaxSubscriptionsPerSession }, "subscriptions per session"},
	{"LOCKERS_MAX_ROOM_SUBSCRIPTIONS", 1024, func(l *lockers.Limits) *int64 { return &l.MaxSubscriptionsPerRoom }, "subscriptions per room (at most 1024)"},
	{"LOCKERS_MAX_SUBSCRIPTION_INTENTS", 1000000, func(l *lockers.Limits) *int64 { return &l.MaxSubscriptionIntents }, "subscription intents"},
	{"LOCKERS_MAX_SESSION_SUBSCRIPTION_INTENTS", 10000, func(l *lockers.Limits) *int64 { return &l.MaxSubscriptionIntentsPerSession }, "subscription intents per session"},
}

// limitFlags registers the resource-limit and push flags on fs and returns a
// function that, after fs.Parse, builds the extra configuration. It reports an
// invalid value (flag or environment variable) and validates the limits as the
// Kotlin server does at boot.
func limitFlags(fs *flag.FlagSet) func() (func(*lockers.Config), error) {
	vals := make([]int64, len(limitKnobs))
	for i, k := range limitKnobs {
		fs.Int64Var(&vals[i], k.flagName(), 0, fmt.Sprintf("%s (%s; default %d)", k.doc, k.env, k.def))
	}
	maxLocker := fs.Int("max-locker-bytes", 0, "max serialized locker payload (LOCKERS_MAX_LOCKER_BYTES; default 1048576)")
	writes := fs.Int64("room-writes-per-sec", 0, "per-room sustained write rate (LOCKERS_ROOM_WRITES_PER_SEC; default 50; a negative value disables)")
	burst := fs.Int64("room-write-burst", 0, "per-room write burst (LOCKERS_ROOM_WRITE_BURST; default 100)")
	pushConc := fs.Int("push-concurrency", 0, "max concurrent sends per push backend (LOCKERS_PUSH_CONCURRENCY; default 32, max 256)")
	pushWorker := fs.Bool("push-worker", true, "run the push queue drain on this node (LOCKERS_PUSH_WORKER_ENABLED)")
	return func() (func(*lockers.Config), error) {
		set := map[string]bool{}
		fs.Visit(func(f *flag.Flag) { set[f.Name] = true })
		envInt := func(name string, set bool, dst *int64) error {
			v, ok := os.LookupEnv(name)
			if set || !ok || strings.TrimSpace(v) == "" {
				return nil
			}
			n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err != nil {
				return fmt.Errorf("invalid %s", name)
			}
			*dst = n
			return nil
		}
		var lim lockers.Limits
		for i, k := range limitKnobs {
			if err := envInt(k.env, set[k.flagName()], &vals[i]); err != nil {
				return nil, err
			}
			*k.ptr(&lim) = vals[i]
		}
		ml := int64(*maxLocker)
		for _, e := range []struct {
			env string
			set bool
			dst *int64
		}{{"LOCKERS_MAX_LOCKER_BYTES", set["max-locker-bytes"], &ml}, {"LOCKERS_ROOM_WRITES_PER_SEC", set["room-writes-per-sec"], writes},
			{"LOCKERS_ROOM_WRITE_BURST", set["room-write-burst"], burst}} {
			if err := envInt(e.env, e.set, e.dst); err != nil {
				return nil, err
			}
		}
		pc := int64(*pushConc)
		if err := envInt("LOCKERS_PUSH_CONCURRENCY", set["push-concurrency"], &pc); err != nil {
			return nil, err
		}
		worker := *pushWorker
		if v, ok := os.LookupEnv("LOCKERS_PUSH_WORKER_ENABLED"); ok && !set["push-worker"] && strings.TrimSpace(v) != "" {
			b, err := strconv.ParseBool(strings.TrimSpace(v))
			if err != nil {
				return nil, fmt.Errorf("invalid LOCKERS_PUSH_WORKER_ENABLED")
			}
			worker = b
		}
		lim.MaxLockerPayloadBytes = int(ml)
		lim.RoomWriteBurst = *burst
		// Kotlin: LOCKERS_ROOM_WRITES_PER_SEC <= 0 disables the limiter. In Go a
		// zero field means "default", so an explicit 0 on the command line or in
		// the environment becomes negative (disabled).
		lim.RoomWritesPerSecond = *writes
		if (set["room-writes-per-sec"] || os.Getenv("LOCKERS_ROOM_WRITES_PER_SEC") != "") && *writes == 0 {
			lim.RoomWritesPerSecond = -1
		}
		if err := lim.Validate(); err != nil {
			return nil, err
		}
		if pc < 0 || pc > 256 {
			return nil, fmt.Errorf("--push-concurrency must be in 0..256")
		}
		return func(c *lockers.Config) {
			c.Limits = lim
			c.Push.SendConcurrencyPerBackend = int(pc)
			c.Push.WorkerDisabled = !worker
			pushFromEnv(&c.Push)
		}, nil
	}
}

// pushFromEnv reads the Kotlin push provider environment variables.
func pushFromEnv(p *lockers.PushConfig) {
	p.APNS.TeamID, p.APNS.KeyID = os.Getenv("APNS_TEAM_ID"), os.Getenv("APNS_KEY_ID")
	p.APNS.KeyPath, p.APNS.Topic = os.Getenv("APNS_KEY_PATH"), os.Getenv("APNS_TOPIC")
	p.FCM.CredentialsPath = os.Getenv("FCM_CREDENTIALS_PATH")
	p.WebPush.VapidPublicKey = os.Getenv("WEBPUSH_VAPID_PUBLIC_KEY")
	p.WebPush.VapidPrivateKey = os.Getenv("WEBPUSH_VAPID_PRIVATE_KEY")
	p.WebPush.Subject = os.Getenv("WEBPUSH_SUBJECT")
	for _, h := range strings.Split(os.Getenv("WEBPUSH_ENDPOINT_HOSTS"), ",") {
		if h = strings.ToLower(strings.TrimSpace(h)); h != "" {
			p.WebPush.EndpointHosts = append(p.WebPush.EndpointHosts, h)
		}
	}
}
