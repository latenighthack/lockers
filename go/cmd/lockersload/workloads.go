package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
)

// Params are the workload knobs (flags).
type Params struct {
	Sessions, Rooms, Fanout int
	Rate                    float64
	Duration, Warmup        time.Duration
	Payload                 int
	// catch-up
	CatchupSessions, CatchupRooms, CatchupWrites int
	// batch
	BatchItems, Batches, BatchConc, BatchRooms, BatchFanout int
	// snapshot
	SnapLockers, SnapPage, SnapCount, SnapConc int
	// GetAllLockers probe (shares the snapshot room size and page size)
	GetAllCount int
	GetAllRetry time.Duration
	// idle
	IdleSessions int
	IdleDuration time.Duration
}

// Result is one measured workload on one server.
type Result struct {
	Workload string               `json:"workload"`
	Label    string               `json:"label"`
	Params   map[string]any       `json:"params"`
	Seconds  float64              `json:"seconds"`
	Latency  map[string]Summary   `json:"latency"`
	Counters map[string]int64     `json:"counters"`
	Derived  map[string]float64   `json:"derived"`
	SQL      *SQLStats            `json:"sql"`
	SQLExtra map[string]*SQLStats `json:"sql_extra,omitempty"`
	CPUSec   float64              `json:"server_cpu_seconds"`
	RSSMB    float64              `json:"server_rss_mb_end"`
	Notes    []string             `json:"notes,omitempty"`
	Error    string               `json:"error,omitempty"`
}

type env struct {
	base, label string
	pg          *pgStats
	proc        procSampler
	p           Params
}

// meter brackets a measured phase: SQL statistics reset, CPU and byte baselines.
type meter struct {
	e          *env
	t0         time.Time
	cpu0       time.Duration
	up0, down0 int64
}

func (e *env) begin(ctx context.Context) *meter {
	if err := e.pg.reset(ctx); err != nil {
		fmt.Printf("warning: pg_stat_statements reset: %v\n", err)
	}
	_, cpu, _ := e.proc.sample()
	return &meter{e: e, t0: time.Now(), cpu0: cpu, up0: unary.up.Load(), down0: unary.down.Load()}
}

// end fills the result's SQL, CPU, wall time and unary bytes.
func (m *meter) end(ctx context.Context, r *Result) *SQLStats {
	r.Seconds = time.Since(m.t0).Seconds()
	sql := m.e.pg.read(ctx)
	if rss, cpu, ok := m.e.proc.sample(); ok {
		r.CPUSec = (cpu - m.cpu0).Seconds()
		r.RSSMB = float64(rss) / 1024
	}
	r.Counters["unary_request_bytes"] = unary.up.Load() - m.up0
	r.Counters["unary_response_bytes"] = unary.down.Load() - m.down0
	return sql
}

func (e *env) newResult(name string, params map[string]any) *Result {
	return &Result{Workload: name, Label: e.label, Params: params, Counters: map[string]int64{}, Derived: map[string]float64{}}
}

func (r *Result) finish(c *collector) {
	r.Latency = c.summaries()
	for k, v := range c.counters() {
		r.Counters[k] = v
	}
}

func perEvent(r *Result) {
	if n := r.Counters["events_received"]; n > 0 {
		r.Derived["fanout_event_frame_bytes_per_event"] = float64(r.Counters["event_frame_bytes"]) / float64(n)
	}
	if n := r.Counters["writes_ok"]; n > 0 {
		r.Derived["unary_bytes_per_write"] = float64(r.Counters["unary_request_bytes"]+r.Counters["unary_response_bytes"]) / float64(n)
	}
}

// drain waits until expected events were received, progress stalls for 3s, or max elapses.
func drain(c *collector, expected int64, max time.Duration) {
	deadline := time.Now().Add(max)
	last, lastAt := int64(-1), time.Now()
	for time.Now().Before(deadline) {
		got := c.get("events_received")
		if got >= expected {
			return
		}
		if got != last {
			last, lastAt = got, time.Now()
		} else if time.Since(lastAt) > 3*time.Second {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// ---- (a) fan-out ----

func (e *env) fanoutWorkload(ctx context.Context) *Result {
	p := e.p
	r := e.newResult("fanout", map[string]any{"sessions": p.Sessions, "rooms": p.Rooms, "fanout": p.Fanout, "write_rate_per_s": p.Rate,
		"duration_s": p.Duration.Seconds(), "warmup_s": p.Warmup.Seconds(), "payload_bytes": p.Payload})
	f := newFabric(e.base)
	defer f.close()
	if err := f.createSessions(ctx, p.Sessions); err != nil {
		r.Error = err.Error()
		return r
	}
	f.newRooms(p.Rooms)
	if err := f.subscribe(ctx, p.Fanout); err != nil {
		r.Error = err.Error()
		return r
	}
	f.startReaders()
	if p.Warmup > 0 {
		warm := newCollector()
		e.openLoop(ctx, f, p.Rate, p.Warmup, 0, warm)
		time.Sleep(time.Second)
	}
	col := newCollector()
	f.col.set(col)
	m := e.begin(ctx)
	e.openLoop(ctx, f, p.Rate, p.Duration, 1, col)
	drain(col, col.get("events_expected"), 10*time.Second)
	r.SQL = m.end(ctx, r)
	f.col.set(nil)
	r.finish(col)
	r.Derived["writes_per_s"] = float64(col.get("writes_ok")) / p.Duration.Seconds()
	r.Derived["events_delivered_per_s"] = float64(col.get("events_received")) / r.Seconds
	if x := col.get("events_expected"); x > 0 {
		r.Derived["delivery_ratio"] = float64(col.get("events_received")) / float64(x)
	}
	perEvent(r)
	perOp(r, "writes_ok")
	return r
}

func perOp(r *Result, ops string) {
	n := float64(r.Counters[ops])
	if n == 0 || r.SQL == nil {
		return
	}
	r.Derived["sql_calls_per_write"] = float64(r.SQL.Calls) / n
	r.Derived["sql_calls_excl_tx_per_write"] = float64(r.SQL.CallsNoTx) / n
	r.Derived["sql_rows_per_write"] = float64(r.SQL.Rows) / n
	if ev := float64(r.Counters["events_received"]); ev > 0 {
		r.Derived["sql_calls_per_delivered_event"] = float64(r.SQL.Calls) / ev
	}
}

// openLoop issues single-item writes at rate for dur, round-robin over rooms,
// measuring latency from each write's intended start (no coordinated omission).
func (e *env) openLoop(ctx context.Context, f *fabric, rate float64, dur time.Duration, marker byte, col *collector) {
	n := int(rate * dur.Seconds())
	start := time.Now()
	var wg sync.WaitGroup
	sw := &switchCollector{}
	sw.set(col)
	for i := 0; i < n; i++ {
		intended := start.Add(time.Duration(float64(i) / rate * float64(time.Second)))
		if d := time.Until(intended); d > 0 {
			time.Sleep(d)
		}
		room := i % len(f.rooms)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := write(ctx, f.base, f.rooms[room], [][]byte{payload(intended, marker, e.p.Payload)}, sw)
			if err != nil {
				col.add("write_errors", 1)
				return
			}
			col.obs("write", time.Since(intended))
			col.add("writes_ok", 1)
			col.add("events_expected", int64(len(f.subs[room])))
		}()
	}
	wg.Wait()
}

// ---- (b) offline catch-up ----

func (e *env) catchupWorkload(ctx context.Context) *Result {
	p := e.p
	r := e.newResult("catchup", map[string]any{"sessions": p.CatchupSessions, "rooms": p.CatchupRooms, "queued_events_per_session": p.CatchupWrites, "payload_bytes": p.Payload})
	f := newFabric(e.base)
	defer f.close()
	if err := f.createSessions(ctx, p.CatchupSessions); err != nil {
		r.Error = err.Error()
		return r
	}
	f.newRooms(p.CatchupRooms)
	if err := f.subscribe(ctx, p.CatchupSessions); err != nil { // every session in every room
		r.Error = err.Error()
		return r
	}
	for _, s := range f.sessions {
		s.w.Close() // offline: events go to the durable inbox
	}
	time.Sleep(500 * time.Millisecond)

	col := newCollector()
	f.col.set(col)
	// Phase 1: queue the events.
	m := e.begin(ctx)
	sw := &switchCollector{}
	sw.set(col)
	var next atomic.Int64
	_ = parallel(16, 16, func(int) error {
		for {
			i := int(next.Add(1)) - 1
			if i >= p.CatchupWrites {
				return nil
			}
			t0 := time.Now()
			if _, err := write(ctx, f.base, f.rooms[i%len(f.rooms)], [][]byte{payload(t0, 1, p.Payload)}, sw); err != nil {
				col.add("write_errors", 1)
				continue
			}
			col.obs("write", time.Since(t0))
			col.add("writes_ok", 1)
		}
	})
	settleStart := time.Now()
	e.settle(ctx)
	qr := &Result{Counters: map[string]int64{}}
	queueSQL := m.end(ctx, qr)
	r.Derived["queue_settle_seconds"] = time.Since(settleStart).Seconds()
	r.SQLExtra = map[string]*SQLStats{"queue_phase": queueSQL}
	r.Derived["queue_phase_seconds"] = qr.Seconds
	r.Derived["queue_phase_cpu_seconds"] = qr.CPUSec

	// Phase 2: every session reconnects at once and replays.
	m = e.begin(ctx)
	want := p.CatchupWrites
	var incomplete atomic.Int64
	_ = parallel(len(f.sessions), len(f.sessions), func(i int) error {
		s := f.sessions[i]
		t0 := time.Now()
		w, err := s.ws.Open(ctx, f.base)
		if err != nil {
			col.add("open_errors", 1)
			return nil
		}
		s.w = w
		col.obs("open_reply", time.Since(t0))
		got := 0
		count := func(evs int) { got += evs }
		if len(w.Queued) > 0 {
			f.consume(ctx, s, w.Queued, "")
			count(len(w.Queued))
		}
		col.add("events_in_open_reply", int64(len(w.Queued)))
		deadline := time.Now().Add(60 * time.Second)
		for got < want && time.Now().Before(deadline) {
			evs, err := w.Events(200 * time.Millisecond)
			if err != nil {
				break
			}
			if len(evs) > 0 {
				f.consume(ctx, s, evs, "")
				count(len(evs))
			}
		}
		col.obs("replay_complete", time.Since(t0))
		if got < want {
			incomplete.Add(1)
		}
		return nil
	})
	r.SQL = m.end(ctx, r)
	f.col.set(nil)
	r.finish(col)
	r.Counters["sessions_incomplete"] = incomplete.Load()
	r.Counters["events_expected"] = int64(want * len(f.sessions))
	r.Derived["replay_events_per_s"] = float64(col.get("events_received")) / r.Seconds
	if n := col.get("events_received"); n > 0 {
		r.Derived["replay_frame_bytes_per_event"] = float64(col.get("event_frame_bytes")) / float64(n)
		r.Derived["sql_calls_per_replayed_event"] = float64(r.SQL.Calls) / float64(n)
		r.Derived["sql_rows_per_replayed_event"] = float64(r.SQL.Rows) / float64(n)
	}
	return r
}

// ---- (c) batch writes ----

func (e *env) batchWorkload(ctx context.Context) *Result {
	p := e.p
	r := e.newResult("batch", map[string]any{"items_per_batch": p.BatchItems, "batches": p.Batches, "concurrency": p.BatchConc, "rooms": p.BatchRooms,
		"subscribers_per_room": p.BatchFanout, "payload_bytes": p.Payload})
	f := newFabric(e.base)
	defer f.close()
	sessions := p.BatchRooms * p.BatchFanout
	if err := f.createSessions(ctx, sessions); err != nil {
		r.Error = err.Error()
		return r
	}
	f.newRooms(p.BatchRooms)
	if err := f.subscribe(ctx, p.BatchFanout); err != nil {
		r.Error = err.Error()
		return r
	}
	f.commits = newCommitMarks()
	f.startReaders()
	run := func(batches int, marker byte, col *collector) {
		sw := &switchCollector{}
		sw.set(col)
		var next atomic.Int64
		_ = parallel(p.BatchConc, p.BatchConc, func(int) error {
			for {
				i := int(next.Add(1)) - 1
				if i >= batches {
					return nil
				}
				room := i % len(f.rooms)
				t0 := time.Now()
				pl := make([][]byte, p.BatchItems)
				mark := uint32(i+1) | uint32(marker)<<24
				for k := range pl {
					pl[k] = markedPayload(t0, marker, p.Payload, mark)
				}
				last, err := write(ctx, f.base, f.rooms[room], pl, sw)
				if err != nil {
					col.add("write_errors", 1)
					continue
				}
				f.commits.committed(mark, time.Now())
				col.obs("batch_write", last)
				col.obs("batch_total_with_retries", time.Since(t0))
				col.add("writes_ok", 1)
				col.add("items_ok", int64(p.BatchItems))
				col.add("events_expected", int64(p.BatchItems*len(f.subs[room])))
			}
		})
	}
	if p.Warmup > 0 {
		run(max(p.Batches/5, p.BatchConc), 0, newCollector())
		time.Sleep(time.Second)
	}
	col := newCollector()
	f.col.set(col)
	m := e.begin(ctx)
	run(p.Batches, 1, col)
	drain(col, col.get("events_expected"), 15*time.Second)
	r.SQL = m.end(ctx, r)
	f.col.set(nil)
	f.commits.observe(col, "delivery_after_commit")
	r.finish(col)
	r.Derived["batches_per_s"] = float64(col.get("writes_ok")) / r.Seconds
	r.Derived["items_per_s"] = float64(col.get("items_ok")) / r.Seconds
	r.Derived["events_delivered_per_s"] = float64(col.get("events_received")) / r.Seconds
	if x := col.get("events_expected"); x > 0 {
		r.Derived["delivery_ratio"] = float64(col.get("events_received")) / float64(x)
	}
	perEvent(r)
	perOp(r, "writes_ok")
	if n := col.get("items_ok"); n > 0 {
		r.Derived["sql_calls_per_item"] = float64(r.SQL.Calls) / float64(n)
		r.Derived["sql_rows_per_item"] = float64(r.SQL.Rows) / float64(n)
	}
	return r
}

// ---- (d) large-room snapshot with paging ----

func (e *env) snapshotWorkload(ctx context.Context) []*Result {
	p := e.p
	mk := func(name string, conc int) *Result {
		return e.newResult(name, map[string]any{"lockers": p.SnapLockers, "page_size": p.SnapPage, "snapshots": p.SnapCount, "concurrency": conc, "payload_bytes": p.Payload})
	}
	fail := func(err error) []*Result { r := mk("snapshot", 1); r.Error = err.Error(); return []*Result{r} }
	f := newFabric(e.base)
	defer f.close()
	room := rid(16)
	// Seed (setup, not measured) in full batches.
	sw := &switchCollector{}
	for done := 0; done < p.SnapLockers; {
		n := min(64, p.SnapLockers-done)
		pl := make([][]byte, n)
		for i := range pl {
			pl[i] = payload(time.Now(), 0, p.Payload)
		}
		if _, err := write(ctx, e.base, room, pl, sw); err != nil {
			return fail(fmt.Errorf("seed: %w", err))
		}
		done += n
	}
	total := p.SnapCount * 2 // sequential pass + concurrent pass, a fresh session each
	if err := f.createSessions(ctx, total+p.SnapCount); err != nil {
		return fail(err)
	}
	var used atomic.Int64
	pass := func(name string, conc int) *Result {
		r := mk(name, conc)
		col := newCollector()
		m := e.begin(ctx)
		var next atomic.Int64
		_ = parallel(conc, conc, func(int) error {
			for {
				if int(next.Add(1)) > p.SnapCount {
					return nil
				}
				s := f.sessions[used.Add(1)-1]
				t0 := time.Now()
				got := 0
				var token []byte
				for {
					var resp *roomv1.SubscribeAndSnapshotResponse
					pageLat, err := retryRead(ctx, col, func() (err error) {
						resp, err = snapshotPage(ctx, e.base, s.ws, room, token, int32(p.SnapPage))
						return
					})
					if err != nil {
						col.add("errors", 1)
						r.Notes = append(r.Notes, err.Error())
						break
					}
					col.obs("snapshot_page", pageLat)
					col.add("pages", 1)
					got += len(resp.Lockers)
					if len(resp.NextPageToken) == 0 {
						col.obs("snapshot_total", time.Since(t0))
						col.add("snapshots_ok", 1)
						col.add("lockers_read", int64(got))
						if got != p.SnapLockers {
							col.add("count_mismatch", 1)
						}
						break
					}
					token = resp.NextPageToken
				}
			}
		})
		r.SQL = m.end(ctx, r)
		r.finish(col)
		r.Derived["lockers_per_s"] = float64(col.get("lockers_read")) / r.Seconds
		r.Derived["snapshots_per_s"] = float64(col.get("snapshots_ok")) / r.Seconds
		if n := col.get("pages"); n > 0 {
			r.Derived["sql_calls_per_page"] = float64(r.SQL.Calls) / float64(n)
			r.Derived["sql_rows_per_page"] = float64(r.SQL.Rows) / float64(n)
			r.Derived["response_bytes_per_page"] = float64(r.Counters["unary_response_bytes"]) / float64(n)
		}
		if len(r.Notes) > 5 {
			r.Notes = r.Notes[:5]
		}
		return r
	}
	out := []*Result{pass("snapshot", 1)}
	if p.SnapConc > 1 {
		out = append(out, pass(fmt.Sprintf("snapshot_c%d", p.SnapConc), p.SnapConc))
	}
	return out
}

// ---- idle ----

func (e *env) idleWorkload(ctx context.Context) *Result {
	p := e.p
	r := e.newResult("idle", map[string]any{"sessions": p.IdleSessions, "window_s": p.IdleDuration.Seconds(), "windows": 2})
	f := newFabric(e.base)
	defer f.close()
	if err := f.createSessions(ctx, p.IdleSessions); err != nil {
		r.Error = err.Error()
		return r
	}
	f.newRooms(max(p.IdleSessions/5, 1))
	if err := f.subscribe(ctx, min(5, p.IdleSessions)); err != nil {
		r.Error = err.Error()
		return r
	}
	f.startReaders()
	time.Sleep(3 * time.Second) // let setup work settle
	m := e.begin(ctx)
	time.Sleep(p.IdleDuration)
	r.SQL = m.end(ctx, r)
	r.finish(newCollector())
	// A second window: due-time work left by earlier phases (expiring proofs,
	// receipts, leases) can fire inside the first one; polling would show in both.
	r2 := &Result{Counters: map[string]int64{}}
	m = e.begin(ctx)
	time.Sleep(p.IdleDuration)
	r.SQLExtra = map[string]*SQLStats{"second_window": m.end(ctx, r2)}
	r.Derived["second_window_cpu_seconds"] = r2.CPUSec
	r.Derived["sql_calls_per_s"] = float64(r.SQL.Calls) / r.Seconds
	r.Derived["sql_calls_excl_tx_per_s"] = float64(r.SQL.CallsNoTx) / r.Seconds
	r.Derived["server_cpu_percent"] = 100 * r.CPUSec / r.Seconds
	return r
}

// settle waits until the server has finished the asynchronous work the writes
// started (delivery into the offline inbox): total SQL calls stop moving for
// 1.5 s (up to 90 s). Without --pg-dsn it just waits 3 s.
func (e *env) settle(ctx context.Context) {
	if e.pg == nil {
		time.Sleep(3 * time.Second)
		return
	}
	deadline := time.Now().Add(90 * time.Second)
	last, stable := int64(-1), 0
	for time.Now().Before(deadline) && ctx.Err() == nil {
		s := e.pg.read(ctx)
		if s.Unavailable != "" {
			time.Sleep(3 * time.Second)
			return
		}
		if s.Calls == last {
			if stable++; stable >= 3 {
				return
			}
		} else {
			last, stable = s.Calls, 0
		}
		time.Sleep(500 * time.Millisecond)
	}
}
