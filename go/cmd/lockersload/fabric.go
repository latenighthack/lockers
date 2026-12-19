package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	sessionv1 "github.com/latenighthack/lockers/go/gen/session/v1"
	"github.com/latenighthack/lockers/go/internal/signing"
	"github.com/latenighthack/lockers/go/internal/testkit"
)

// tb lets the testkit helpers (which take testing.TB) run outside go test:
// failures panic and are recovered by the workload runner.
type tb struct{ testing.TB }

func (tb) Helper()                   {}
func (tb) Fatal(a ...any)            { panic(fmt.Sprint(a...)) }
func (tb) Fatalf(f string, a ...any) { panic(fmt.Sprintf(f, a...)) }
func (tb) Errorf(f string, a ...any) { panic(fmt.Sprintf(f, a...)) }
func (tb) Logf(string, ...any)       {}
func (tb) Cleanup(func())            {}
func (tb) Name() string              { return "lockersload" }
func (tb) Failed() bool              { return false }
func (tb) Skipf(f string, a ...any)  { panic(fmt.Sprintf(f, a...)) }

func init() {
	// The default transport keeps two idle connections per host, which turns a
	// concurrent driver into a connection-churn benchmark.
	http.DefaultClient = &http.Client{Transport: &http.Transport{MaxIdleConns: 2048, MaxIdleConnsPerHost: 2048, IdleConnTimeout: 90 * time.Second}}
}

var tbx tb

// byteCount tallies protobuf bytes on the wire (message bodies; HTTP and
// websocket framing excluded).
type byteCount struct{ up, down atomic.Int64 }

var unary byteCount

// rpc makes a ktbuf unary call and counts request/response body bytes.
func rpc(ctx context.Context, base, service, method string, req, resp proto.Message) (string, error) {
	st, err := testkit.Call(ctx, base, service, method, req, resp)
	unary.up.Add(int64(proto.Size(req)))
	if st == "0" && resp != nil {
		unary.down.Add(int64(proto.Size(resp)))
	}
	return st, err
}

// ts payloads: 8 bytes intended-send unix nanos, 1 byte phase marker, padding.
func payload(intended time.Time, marker byte, size int) []byte {
	if size < 9 {
		size = 9
	}
	b := make([]byte, size)
	binary.BigEndian.PutUint64(b, uint64(intended.UnixNano()))
	b[8] = marker
	_, _ = rand.Read(b[9:])
	return b
}

func rid(n int) []byte {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return b
}

func lockerChange(payload []byte) *roomv1.PostLockerChangeRequest {
	return &roomv1.PostLockerChangeRequest{LockerId: &commonv1.LockerId{RawValue: rid(16)}, Locker: testkit.OpenLocker(payload)}
}

// write posts a batch of open lockers (all new) to room, retrying rate-limit
// rejections. It returns the final latency of the successful attempt chain.
func write(ctx context.Context, base string, room []byte, payloads [][]byte, col *switchCollector) (time.Duration, error) {
	req := &roomv1.PostLockerChangesRequest{RoomId: &commonv1.RoomId{RawValue: room}, WriteRequestId: rid(16)}
	for _, p := range payloads {
		req.Changes = append(req.Changes, lockerChange(p))
	}
	for attempt := 0; ; attempt++ {
		resp := &roomv1.PostLockerChangesResponse{}
		t0 := time.Now()
		st, err := rpc(ctx, base, "room.v1.Room", "PostLockerChanges", req, resp)
		last := time.Since(t0)
		if err == nil && st == "0" && resp.Result == roomv1.PostLockerChangesResponse_OK {
			return last, nil
		}
		reason := fmt.Sprintf("grpc-status %s result %v", st, resp.GetResult())
		if err != nil {
			reason = err.Error()
		}
		// 8 = RESOURCE_EXHAUSTED (per-room write limiter); back off and retry the same request id.
		if st == "8" && attempt < maxRetries && ctx.Err() == nil {
			col.add("write_retries", 1)
			backoff(attempt)
			continue
		}
		return last, fmt.Errorf("write: %s", reason)
	}
}

const maxRetries = 400

func backoff(attempt int) { time.Sleep(time.Duration(min(25*(attempt+1), 200)) * time.Millisecond) }

// grpcErr is a non-zero grpc-status from a unary call.
type grpcErr string

func (g grpcErr) Error() string { return "grpc-status " + string(g) }

// retryRead runs fn, retrying the per-room read limiter's RESOURCE_EXHAUSTED
// (status 8) like a connector would; it returns the final attempt's latency.
func retryRead(ctx context.Context, col *collector, fn func() error) (time.Duration, error) {
	for attempt := 0; ; attempt++ {
		t0 := time.Now()
		err := fn()
		d := time.Since(t0)
		if g, ok := err.(grpcErr); ok && g == "8" && attempt < maxRetries && ctx.Err() == nil {
			col.add("read_retries", 1)
			backoff(attempt)
			continue
		}
		return d, err
	}
}

// sess is one connected client session.
type sess struct {
	ws *testkit.WireSession
	w  *testkit.Watch
}

type fabric struct {
	base     string
	sessions []*sess
	rooms    [][]byte
	subs     [][]int // room index → session indexes
	col      switchCollector
	stopRead context.CancelFunc
	readCtx  context.Context
	readers  sync.WaitGroup
	// commits (optional) correlates received events with the time their
	// write was acknowledged (payload bytes 9..12 carry the write's mark).
	commits *commitMarks
}

// commitMarks records, per write mark, when the write returned and when its
// events arrived, for the "delivery after the write committed" series: the
// delivery path alone, without the time a write spent being retried by
// admission control before it committed.
type commitMarks struct {
	mu       sync.Mutex
	commit   map[uint32]time.Time
	arrivals map[uint32][]time.Time
}

func newCommitMarks() *commitMarks {
	return &commitMarks{commit: map[uint32]time.Time{}, arrivals: map[uint32][]time.Time{}}
}

func (m *commitMarks) committed(mark uint32, at time.Time) {
	m.mu.Lock()
	m.commit[mark] = at
	m.mu.Unlock()
}

func (m *commitMarks) arrived(mark uint32, at time.Time) {
	m.mu.Lock()
	m.arrivals[mark] = append(m.arrivals[mark], at)
	m.mu.Unlock()
}

// observe records arrival - commit for every event (0 when the event
// arrived before the client saw the write's response).
func (m *commitMarks) observe(col *collector, series string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for mark, as := range m.arrivals {
		c, ok := m.commit[mark]
		if !ok {
			continue
		}
		for _, a := range as {
			col.obs(series, max(0, a.Sub(c)))
		}
	}
}

// markedPayload is payload with a write mark in bytes 9..12.
func markedPayload(intended time.Time, marker byte, size int, mark uint32) []byte {
	b := payload(intended, marker, max(size, 13))
	binary.BigEndian.PutUint32(b[9:], mark)
	return b
}

// parallel runs fn(i) for i in [0,n) on up to workers goroutines, returning
// the first error.
func parallel(n, workers int, fn func(i int) error) error {
	var wg sync.WaitGroup
	var first error
	var once sync.Once
	ch := make(chan int)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range ch {
				if err := fn(i); err != nil {
					once.Do(func() { first = err })
				}
			}
		}()
	}
	for i := 0; i < n; i++ {
		ch <- i
	}
	close(ch)
	wg.Wait()
	return first
}

func newFabric(base string) *fabric {
	f := &fabric{base: base}
	f.readCtx, f.stopRead = context.WithCancel(context.Background())
	return f
}

// createSessions creates n sessions, each holding an open WatchSession stream.
func (f *fabric) createSessions(ctx context.Context, n int) error {
	f.sessions = make([]*sess, n)
	return parallel(n, 16, func(i int) error {
		ws := testkit.NewWireSession(tbx)
		for attempt := 0; ; attempt++ {
			w, err := ws.Create(ctx, f.base)
			if err == nil {
				f.sessions[i] = &sess{ws: ws, w: w}
				return nil
			}
			// The global CPU admission bucket (shared with writes, e.g. a
			// room seed just before) refuses with RESOURCE_EXHAUSTED; a
			// connector backs off and retries the same identity.
			if strings.Contains(err.Error(), "RESOURCE_EXHAUSTED") && attempt < maxRetries && ctx.Err() == nil {
				backoff(attempt)
				continue
			}
			return fmt.Errorf("create session: %w", err)
		}
	})
}

func (f *fabric) newRooms(m int) {
	f.rooms = make([][]byte, m)
	f.subs = make([][]int, m)
	for i := range f.rooms {
		f.rooms[i] = rid(16)
	}
}

// subscribe subscribes sessions[(r*fan+k) % n] to room r for k<fan.
func (f *fabric) subscribe(ctx context.Context, fan int) error {
	type pair struct{ r, s int }
	var pairs []pair
	for r := range f.rooms {
		for k := 0; k < fan; k++ {
			s := (r*fan + k) % len(f.sessions)
			f.subs[r] = append(f.subs[r], s)
			pairs = append(pairs, pair{r, s})
		}
	}
	return parallel(len(pairs), 16, func(i int) error {
		p := pairs[i]
		var resp *roomv1.SubscribeAndSnapshotResponse
		_, err := retryRead(ctx, newCollector(), func() (err error) {
			resp, err = snapshotPage(ctx, f.base, f.sessions[p.s].ws, f.rooms[p.r], nil, 0)
			return
		})
		if err != nil {
			return fmt.Errorf("subscribe: %w", err)
		}
		_ = resp
		return nil
	})
}

// startReaders pumps every session's stream: records delivery latency of
// every event carrying a driver payload and acknowledges what it receives.
func (f *fabric) startReaders() {
	for _, s := range f.sessions {
		f.readers.Add(1)
		go func(s *sess) {
			defer f.readers.Done()
			f.readStream(f.readCtx, s, nil)
		}(s)
	}
}

// readStream loops until ctx ends, the stream fails, or done (when non-nil) returns true.
func (f *fabric) readStream(ctx context.Context, s *sess, done func() bool) {
	for ctx.Err() == nil && (done == nil || !done()) {
		evs, err := s.w.Events(200 * time.Millisecond)
		if err != nil {
			return
		}
		if len(evs) > 0 {
			f.consume(ctx, s, evs, "delivery")
		}
	}
}

// consume records one received frame of events and acknowledges it. Only
// events carrying the measured-phase marker are accounted; series names the
// latency series for delivery latency ("" skips it).
func (f *fabric) consume(ctx context.Context, s *sess, evs []*commonv1.Event, series string) {
	now := time.Now()
	frame := proto.Size(&sessionv1.WatchSessionResponse{Response: &sessionv1.WatchSessionResponse_Events_{Events: &sessionv1.WatchSessionResponse_Events{Event: evs}}})
	marked := 0
	for _, e := range evs {
		p := e.GetLocker().GetLocker().GetOpen().GetEncodedPayload()
		if len(p) < 9 || p[8] != 1 {
			continue
		}
		marked++
		if series != "" {
			f.col.obs(series, now.Sub(time.Unix(0, int64(binary.BigEndian.Uint64(p)))))
		}
		if f.commits != nil && len(p) >= 13 {
			f.commits.arrived(binary.BigEndian.Uint32(p[9:]), now)
		}
	}
	if marked > 0 {
		f.col.add("event_frame_bytes", int64(frame*marked/len(evs)))
		f.col.add("events_received", int64(marked))
	}
	actx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_ = s.w.Ack(actx, evs...)
}

func (f *fabric) close() {
	f.stopRead()
	for _, s := range f.sessions {
		if s != nil && s.w != nil {
			s.w.Close()
		}
	}
	f.readers.Wait()
}

// snapshotPage requests one SubscribeAndSnapshot page (a fresh proof each time).
func snapshotPage(ctx context.Context, base string, ws *testkit.WireSession, room []byte, token []byte, pageSize int32) (*roomv1.SubscribeAndSnapshotResponse, error) {
	req := &roomv1.SubscribeAndSnapshotRequest{RoomId: &commonv1.RoomId{RawValue: room}, SessionId: ws.SessionID(),
		Keyspaces: []*commonv1.LockerKeyspace{{Value: 0}}, PageSize: pageSize, PageToken: token, IntentRevision: 1}
	req.Proof = ws.Key.Proof(tbx, signing.OpSnapshot, req, time.Now().UnixMilli())
	resp := &roomv1.SubscribeAndSnapshotResponse{}
	st, err := rpc(ctx, base, "room.v1.Room", "SubscribeAndSnapshot", req, resp)
	if err != nil {
		return nil, err
	}
	if st != "0" {
		return nil, grpcErr(st)
	}
	if resp.Result != roomv1.SubscriptionResponse_OK {
		return nil, fmt.Errorf("SubscribeAndSnapshot result %v", resp.Result)
	}
	return resp, nil
}
