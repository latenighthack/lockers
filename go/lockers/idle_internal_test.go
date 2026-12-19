package lockers

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/latenighthack/lockers/go/internal/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

// settle waits until the store's statement counter stops moving (startup
// recovery of delivery, push and room partitions finished).
func settle(t *testing.T, h *Host) uint64 {
	t.Helper()
	last, still := h.storeStats().Statements, 0
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
		time.Sleep(50 * time.Millisecond)
		n := h.storeStats().Statements
		if n == last {
			if still++; still == 6 {
				return n
			}
			continue
		}
		last, still = n, 0
	}
	t.Fatalf("store never went idle (%d statements)", last)
	return 0
}

// TestIdleHostIssuesNoSQL is the real-SQL idle-silence check: after startup
// recovery a host with delivery, push (dev sinks) and room running on the
// system clock issues zero statements over an idle window. On Postgres it
// is cross-checked with pg_stat_statements when the server has it.
func TestIdleHostIssuesNoSQL(t *testing.T) {
	window := 2 * time.Second
	if testing.Short() {
		window = 500 * time.Millisecond
	}
	cases := map[string]func(t *testing.T) Config{
		"memory": func(*testing.T) Config { return Config{Storage: StorageMemory} },
		"sqlite": func(t *testing.T) Config {
			return Config{Storage: StorageSQLite, DSN: filepath.Join(t.TempDir(), "idle.db")}
		},
		"postgres": func(t *testing.T) Config { return Config{Storage: StoragePostgres, DSN: pgtest.DSN(t)} },
	}
	for _, name := range []string{"memory", "sqlite", "postgres"} {
		t.Run(name, func(t *testing.T) {
			cfg := cases[name](t)
			cfg.AdminToken, cfg.PeerToken = "a", "p"
			h, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			if err := h.Open(ctx); err != nil {
				t.Fatal(err)
			}
			defer h.Shutdown(ctx)
			if h.pushSvc == nil || h.session.worker == nil {
				t.Fatal("push and delivery workers must be running")
			}
			// Exercise a write so the idle window follows real activity.
			if err := h.db.InTx(ctx, func(tx Tx) error {
				_, err := tx.ExecContext(ctx, `SELECT 1`)
				return err
			}); err != nil {
				t.Fatal(err)
			}

			var pg *sql.DB
			var pgBefore int64
			if cfg.Storage == StoragePostgres && pgtest.StatStatements() {
				if pg, err = sql.Open("pgx", cfg.DSN); err != nil {
					t.Fatal(err)
				}
				defer pg.Close()
			}
			before := settle(t, h)
			if pg != nil {
				pgBefore = pgCalls(t, pg)
			}
			time.Sleep(window)
			if after := h.storeStats().Statements; after != before {
				t.Fatalf("idle host issued %d statements in %v", after-before, window)
			}
			if pg != nil {
				if d := pgCalls(t, pg) - pgBefore; d != 0 {
					t.Fatalf("pg_stat_statements: %d statements from lockers in %v", d, window)
				}
				t.Logf("pg_stat_statements confirms zero lockers statements over %v", window)
			}
			if before == 0 {
				t.Fatal("statement counter never moved: is it wired?")
			}
		})
	}
}

// pgCalls sums pg_stat_statements calls in the test database, excluding
// the monitoring query itself.
func pgCalls(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	var n int64
	if err := db.QueryRow(`SELECT COALESCE(SUM(calls), 0)::bigint FROM pg_stat_statements
		WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
		AND query NOT LIKE '%pg_stat_statements%'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
