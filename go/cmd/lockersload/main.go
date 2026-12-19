// Command lockersload drives a Lockers server (Kotlin or Go) over the real
// wire protocol and measures client-observed latency, throughput, bytes on
// the wire and (with --pg-dsn) SQL calls from pg_stat_statements.
//
//	lockersload run    --target http://127.0.0.1:8080 --label go --out go.json [--pg-dsn URL] [--pid N]
//	lockersload report --kotlin kotlin.json --go go.json --meta meta.txt --out docs/go/PERF.md
//
// Workloads: fanout (N sessions, M rooms, rate R, fan-out F), catchup
// (offline replay), batch (64-item writes), snapshot (large paged room,
// SubscribeAndSnapshot), idle (quiescence).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"time"
)

// Output is one run's JSON file.
type Output struct {
	Label     string    `json:"label"`
	Target    string    `json:"target"`
	StartedAt time.Time `json:"started_at"`
	Results   []*Result `json:"results"`
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: lockersload run|report [flags]")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "run":
		os.Exit(runCmd(os.Args[2:]))
	case "report":
		os.Exit(reportCmd(os.Args[2:]))
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", os.Args[1])
		os.Exit(2)
	}
}

func runCmd(args []string) int {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	target := fs.String("target", "http://127.0.0.1:8080", "server public base URL")
	label := fs.String("label", "server", "label recorded in the output (kotlin|go)")
	out := fs.String("out", "", "JSON output path (stdout summary only when empty)")
	pgDSN := fs.String("pg-dsn", "", "Postgres URL of the cluster (needs pg_stat_statements) for SQL call counts")
	pid := fs.Int("pid", 0, "server process id (CPU time and RSS)")
	suffix := fs.String("suffix", "", "appended to every workload name (_heavy) so two runs of one workload can share a report")
	which := fs.String("workloads", "fanout,catchup,batch,snapshot,getall,idle", "comma-separated workloads")
	var p Params
	fs.IntVar(&p.Sessions, "sessions", 50, "fanout: sessions (N)")
	fs.IntVar(&p.Rooms, "rooms", 20, "fanout: rooms (M)")
	fs.IntVar(&p.Fanout, "fanout", 5, "fanout: subscribers per room (F)")
	fs.Float64Var(&p.Rate, "rate", 100, "fanout: writes per second across all rooms (R)")
	fs.DurationVar(&p.Duration, "duration", 15*time.Second, "fanout: measured duration")
	fs.DurationVar(&p.Warmup, "warmup", 4*time.Second, "fanout warm-up (discarded); batch warms with a fifth of its batches (0 disables)")
	fs.IntVar(&p.Payload, "payload", 256, "locker payload bytes")
	fs.IntVar(&p.CatchupSessions, "catchup-sessions", 20, "catchup: offline sessions")
	fs.IntVar(&p.CatchupRooms, "catchup-rooms", 20, "catchup: rooms (every session subscribes to every room)")
	fs.IntVar(&p.CatchupWrites, "catchup-events", 1000, "catchup: events queued per session")
	fs.IntVar(&p.BatchItems, "batch-items", 64, "batch: items per PostLockerChanges")
	fs.IntVar(&p.Batches, "batches", 80, "batch: batches")
	fs.IntVar(&p.BatchConc, "batch-conc", 8, "batch: concurrent writers")
	fs.IntVar(&p.BatchRooms, "batch-rooms", 40, "batch: rooms")
	fs.IntVar(&p.BatchFanout, "batch-fanout", 1, "batch: subscribers per room")
	fs.IntVar(&p.SnapLockers, "snap-lockers", 2000, "snapshot: lockers in the room")
	fs.IntVar(&p.SnapPage, "snap-page", 64, "snapshot: page size (server cap 64)")
	fs.IntVar(&p.SnapCount, "snap-count", 4, "snapshot: snapshots per pass")
	fs.IntVar(&p.SnapConc, "snap-conc", 1, "snapshot: concurrency of the second pass (1 skips it); the server allows 4 snapshot leases per room per minute")
	fs.IntVar(&p.GetAllCount, "getall-count", 6, "getall: paged whole-room GetAllLockers reads in a row (fresh room of --snap-lockers)")
	fs.DurationVar(&p.GetAllRetry, "getall-retry", 2*time.Second, "getall: how long the first page of a read retries RESOURCE_EXHAUSTED")
	fs.IntVar(&p.IdleSessions, "idle-sessions", 50, "idle: connected sessions")
	fs.DurationVar(&p.IdleDuration, "idle-duration", 20*time.Second, "idle: observation window")
	_ = fs.Parse(args)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	e := &env{base: strings.TrimRight(*target, "/"), label: *label, p: p, proc: procSampler{pid: *pid}}
	if *pgDSN != "" {
		e.pg = &pgStats{dsn: *pgDSN}
	}
	o := &Output{Label: *label, Target: e.base, StartedAt: time.Now().UTC()}
	failed := false
	for _, w := range strings.Split(*which, ",") {
		w = strings.TrimSpace(w)
		fmt.Printf("== %s: %s\n", *label, w)
		var rs []*Result
		func() {
			defer func() {
				if r := recover(); r != nil {
					failed = true
					res := e.newResult(w, nil)
					res.Error = fmt.Sprint("panic: ", r)
					rs = []*Result{res}
				}
			}()
			switch w {
			case "fanout":
				rs = []*Result{e.fanoutWorkload(ctx)}
			case "catchup":
				rs = []*Result{e.catchupWorkload(ctx)}
			case "batch":
				rs = []*Result{e.batchWorkload(ctx)}
			case "snapshot":
				rs = e.snapshotWorkload(ctx)
			case "getall":
				rs = []*Result{e.getAllWorkload(ctx)}
			case "idle":
				rs = []*Result{e.idleWorkload(ctx)}
			default:
				fmt.Fprintf(os.Stderr, "unknown workload %q\n", w)
				failed = true
			}
		}()
		for _, r := range rs {
			if *suffix != "" {
				r.Workload += "_" + *suffix
			}
			o.Results = append(o.Results, r)
			if r.Error != "" {
				failed = true
				fmt.Printf("   %s FAILED: %s\n", r.Workload, r.Error)
				continue
			}
			fmt.Printf("   %-12s %.1fs  sql calls %d  cpu %.1fs  %s\n", r.Workload, r.Seconds, sqlCalls(r), r.CPUSec, headline(r))
		}
	}
	if *out != "" {
		b, _ := json.MarshalIndent(o, "", "  ")
		if err := os.WriteFile(*out, b, 0o644); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}
	if failed {
		return 1
	}
	return 0
}

func sqlCalls(r *Result) int64 {
	if r.SQL == nil {
		return -1
	}
	return r.SQL.Calls
}

func headline(r *Result) string {
	for _, k := range []string{"delivery", "write", "batch_write", "snapshot_total", "replay_complete", "getall_total"} {
		if s, ok := r.Latency[k]; ok && s.Count > 0 {
			return fmt.Sprintf("%s p50 %.1f p95 %.1f p99 %.1f ms (n=%d)", k, s.P50, s.P95, s.P99, s.Count)
		}
	}
	return ""
}
