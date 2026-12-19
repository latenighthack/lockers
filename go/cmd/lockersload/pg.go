package main

import (
	"context"
	"fmt"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// SQLStats is a pg_stat_statements delta over one measured phase, summed over
// every database except the maintenance ones (the server under test owns its
// own database; the cluster is otherwise idle).
type SQLStats struct {
	Calls       int64      `json:"calls"`
	CallsNoTx   int64      `json:"calls_excl_tx_control"`
	Rows        int64      `json:"rows"`
	Top         []SQLQuery `json:"top"`
	Unavailable string     `json:"unavailable,omitempty"`
}

// SQLQuery is one normalized statement.
type SQLQuery struct {
	Query string `json:"query"`
	Calls int64  `json:"calls"`
	Rows  int64  `json:"rows"`
}

type pgStats struct{ dsn string }

func (p *pgStats) conn(ctx context.Context) (*pgx.Conn, error) { return pgx.Connect(ctx, p.dsn) }

func (p *pgStats) reset(ctx context.Context) error {
	if p == nil || p.dsn == "" {
		return nil
	}
	c, err := p.conn(ctx)
	if err != nil {
		return err
	}
	defer c.Close(ctx)
	_, err = c.Exec(ctx, `SELECT pg_stat_statements_reset()`)
	return err
}

func isTxControl(q string) bool {
	u := strings.ToUpper(strings.TrimSpace(q))
	for _, p := range []string{"BEGIN", "COMMIT", "ROLLBACK", "START TRANSACTION", "END", "SAVEPOINT", "RELEASE", "SET ", "LISTEN", "UNLISTEN", "DISCARD", "DEALLOCATE"} {
		if strings.HasPrefix(u, p) {
			return true
		}
	}
	return false
}

// read returns the statistics accumulated since the last reset.
func (p *pgStats) read(ctx context.Context) *SQLStats {
	if p == nil || p.dsn == "" {
		return &SQLStats{Unavailable: "no --pg-dsn"}
	}
	c, err := p.conn(ctx)
	if err != nil {
		return &SQLStats{Unavailable: err.Error()}
	}
	defer c.Close(ctx)
	rows, err := c.Query(ctx, `SELECT s.query, s.calls, s.rows FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
		WHERE d.datname NOT IN ('postgres','template0','template1') AND s.query NOT ILIKE '%pg_stat_statements%'`)
	if err != nil {
		return &SQLStats{Unavailable: err.Error()}
	}
	defer rows.Close()
	agg := map[string]*SQLQuery{}
	for rows.Next() {
		var q string
		var calls, n int64
		if err := rows.Scan(&q, &calls, &n); err != nil {
			return &SQLStats{Unavailable: err.Error()}
		}
		q = strings.Join(strings.Fields(q), " ")
		a := agg[q]
		if a == nil {
			a = &SQLQuery{Query: q}
			agg[q] = a
		}
		a.Calls += calls
		a.Rows += n
	}
	if err := rows.Err(); err != nil {
		return &SQLStats{Unavailable: err.Error()}
	}
	out := &SQLStats{}
	var all []SQLQuery
	for _, a := range agg {
		out.Calls += a.Calls
		out.Rows += a.Rows
		if !isTxControl(a.Query) {
			out.CallsNoTx += a.Calls
		}
		all = append(all, *a)
	}
	sort.Slice(all, func(i, j int) bool { return all[i].Calls > all[j].Calls })
	for i := 0; i < len(all) && i < 6; i++ {
		if len(all[i].Query) > 110 {
			all[i].Query = all[i].Query[:110] + "…"
		}
		out.Top = append(out.Top, all[i])
	}
	return out
}

// procSampler reads RSS and cumulative CPU time of the server process with ps.
type procSampler struct{ pid int }

func (p procSampler) sample() (rssKB int64, cpu time.Duration, ok bool) {
	if p.pid <= 0 {
		return 0, 0, false
	}
	out, err := exec.Command("ps", "-o", "rss=,time=", "-p", strconv.Itoa(p.pid)).Output()
	if err != nil {
		return 0, 0, false
	}
	f := strings.Fields(string(out))
	if len(f) != 2 {
		return 0, 0, false
	}
	rss, _ := strconv.ParseInt(f[0], 10, 64)
	return rss, parseCPU(f[1]), true
}

// parseCPU parses ps TIME ([[dd-]hh:]mm:ss[.ff]).
func parseCPU(s string) time.Duration {
	days := 0
	if i := strings.Index(s, "-"); i >= 0 {
		days, _ = strconv.Atoi(s[:i])
		s = s[i+1:]
	}
	parts := strings.Split(s, ":")
	var secs float64
	for _, part := range parts {
		v, _ := strconv.ParseFloat(part, 64)
		secs = secs*60 + v
	}
	return time.Duration((secs + float64(days)*86400) * float64(time.Second))
}

func (r *Result) String() string { return fmt.Sprintf("%s/%s", r.Label, r.Workload) }
