package room

import (
	"container/list"
	"math"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Limits are the ServerResourceLimits fields the room service enforces itself.
// Storage-side namespaces (lockers, locks, subscriptions, leases) are bounded by
// store.Limits.
type Limits struct {
	MaxSnapshotLockers      int   // 10_000
	MaxSnapshotBytes        int64 // 64 MiB (capture budget)
	SnapshotLeaseMillis     int64 // 60_000
	MaxLegacySnapshotLocker int   // 1024
	GlobalCPUUnitsPerSecond int   // 2000
	GlobalCPUBurst          int   // 4000
	GlobalReadsPerSecond    int   // 1000
	GlobalReadBurst         int   // 2000
	RoomReadsPerSecond      int   // 100
	RoomReadBurst           int   // 200
	MaxTrackedReadRooms     int   // 4096
	MaxSubscriptionsPerRoom int   // 1024 (recipient bound, mirrors store)
}

// DefaultLimits are the Kotlin ServerResourceLimits defaults.
func DefaultLimits() Limits {
	return Limits{
		MaxSnapshotLockers:      10_000,
		MaxSnapshotBytes:        64 << 20,
		SnapshotLeaseMillis:     60_000,
		MaxLegacySnapshotLocker: 1024,
		GlobalCPUUnitsPerSecond: 2000,
		GlobalCPUBurst:          4000,
		GlobalReadsPerSecond:    1000,
		GlobalReadBurst:         2000,
		RoomReadsPerSecond:      100,
		RoomReadBurst:           200,
		MaxTrackedReadRooms:     4096,
		MaxSubscriptionsPerRoom: 1024,
	}
}

func (l Limits) withDefaults() Limits {
	d := DefaultLimits()
	set := func(v *int, def int) {
		if *v <= 0 {
			*v = def
		}
	}
	set(&l.MaxSnapshotLockers, d.MaxSnapshotLockers)
	set(&l.MaxLegacySnapshotLocker, d.MaxLegacySnapshotLocker)
	set(&l.GlobalCPUUnitsPerSecond, d.GlobalCPUUnitsPerSecond)
	set(&l.GlobalCPUBurst, d.GlobalCPUBurst)
	set(&l.GlobalReadsPerSecond, d.GlobalReadsPerSecond)
	set(&l.GlobalReadBurst, d.GlobalReadBurst)
	set(&l.RoomReadsPerSecond, d.RoomReadsPerSecond)
	set(&l.RoomReadBurst, d.RoomReadBurst)
	set(&l.MaxTrackedReadRooms, d.MaxTrackedReadRooms)
	set(&l.MaxSubscriptionsPerRoom, d.MaxSubscriptionsPerRoom)
	if l.MaxSnapshotBytes <= 0 {
		l.MaxSnapshotBytes = d.MaxSnapshotBytes
	}
	if l.SnapshotLeaseMillis <= 0 {
		l.SnapshotLeaseMillis = d.SnapshotLeaseMillis
	}
	return l
}

// bucket is a token bucket refilled continuously from a monotonic clock.
type bucket struct {
	tokens float64
	last   time.Duration
}

func (b *bucket) consume(now time.Duration, rate, burst int, cost float64) bool {
	elapsed := now - b.last
	if elapsed < 0 {
		elapsed = 0
	}
	b.tokens = math.Min(float64(burst), b.tokens+elapsed.Seconds()*float64(rate))
	b.last = now
	if b.tokens < cost {
		return false
	}
	b.tokens -= cost
	return true
}

// monotonic returns a monotonic offset; tests replace it.
type monotonic func() time.Duration

func systemMonotonic() monotonic {
	start := time.Now()
	return func() time.Duration { return time.Since(start) }
}

// cpuAdmission ports CpuAdmission: one unit per key/signature operation or per
// started 64 KiB of input.
type cpuAdmission struct {
	mu     sync.Mutex
	limits Limits
	now    monotonic
	b      bucket
}

const cpuByteUnit = 64 * 1024

func newCPUAdmission(l Limits, now monotonic) *cpuAdmission {
	return &cpuAdmission{limits: l, now: now, b: bucket{tokens: float64(l.GlobalCPUBurst), last: now()}}
}

func cpuCost(encodedBytes, ops int) int64 {
	return int64(ops) + (int64(encodedBytes)+cpuByteUnit-1)/cpuByteUnit
}

func (c *cpuAdmission) require(encodedBytes, ops int) error {
	if cpuCost(encodedBytes, ops) > int64(c.limits.GlobalCPUBurst) {
		return status.Error(codes.OutOfRange, "Request exceeds configured verification work capacity")
	}
	c.mu.Lock()
	ok := c.b.consume(c.now(), c.limits.GlobalCPUUnitsPerSecond, c.limits.GlobalCPUBurst, float64(cpuCost(encodedBytes, ops)))
	c.mu.Unlock()
	if !ok {
		return status.Error(codes.ResourceExhausted, "Global verification work admission exhausted")
	}
	return nil
}

// readAdmission ports ReadAdmission: a global bucket plus an LRU of per-room buckets.
type readAdmission struct {
	mu     sync.Mutex
	limits Limits
	now    monotonic
	global bucket
	rooms  map[string]*list.Element
	order  *list.List // front = least recently used
}

type roomBucket struct {
	key string
	b   bucket
}

func newReadAdmission(l Limits, now monotonic) *readAdmission {
	return &readAdmission{limits: l, now: now, global: bucket{tokens: float64(l.GlobalReadBurst), last: now()},
		rooms: map[string]*list.Element{}, order: list.New()}
}

func (r *readAdmission) tryAcquire(room []byte) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	if !r.global.consume(now, r.limits.GlobalReadsPerSecond, r.limits.GlobalReadBurst, 1) {
		return false
	}
	key := string(room)
	el, ok := r.rooms[key]
	if ok {
		r.order.MoveToBack(el)
	} else {
		if len(r.rooms) == r.limits.MaxTrackedReadRooms {
			oldest := r.order.Front()
			r.order.Remove(oldest)
			delete(r.rooms, oldest.Value.(*roomBucket).key)
		}
		el = r.order.PushBack(&roomBucket{key: key, b: bucket{tokens: float64(r.limits.RoomReadBurst), last: now}})
		r.rooms[key] = el
	}
	return el.Value.(*roomBucket).b.consume(now, r.limits.RoomReadsPerSecond, r.limits.RoomReadBurst, 1)
}

func (r *readAdmission) trackedRoomCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.rooms)
}

// rateLimiter ports RoomRateLimiter (per-room write admission). permits <= 0
// disables it.
type rateLimiter struct {
	mu      sync.Mutex
	permits int
	burst   int
	now     monotonic
	rooms   map[string]*list.Element
	order   *list.List
	max     int
}

func newRateLimiter(permits, burst int, now monotonic) *rateLimiter {
	return &rateLimiter{permits: permits, burst: burst, now: now, rooms: map[string]*list.Element{}, order: list.New(), max: 100_000}
}

func (l *rateLimiter) tryAcquire(room []byte) bool {
	if l.permits <= 0 {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	key := string(room)
	el, ok := l.rooms[key]
	if ok {
		l.order.MoveToBack(el)
	} else {
		if len(l.rooms) >= l.max {
			oldest := l.order.Front()
			l.order.Remove(oldest)
			delete(l.rooms, oldest.Value.(*roomBucket).key)
		}
		el = l.order.PushBack(&roomBucket{key: key, b: bucket{tokens: float64(l.burst), last: now}})
		l.rooms[key] = el
	}
	return el.Value.(*roomBucket).b.consume(now, l.permits, l.burst, 1)
}
