package lockerstest_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/latenighthack/lockers/go/internal/pgtest"
	"github.com/latenighthack/lockers/go/lockers"
	"github.com/latenighthack/lockers/go/lockerstest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

// counterExt owns one table with a single counter row.
type counterExt struct{ deps lockers.HostDeps }

func (*counterExt) Name() string { return "counter" }
func (*counterExt) Migrations() []lockers.Migration {
	ddl := `CREATE TABLE counter_rows (id INTEGER PRIMARY KEY, n INTEGER NOT NULL);
INSERT INTO counter_rows (id, n) VALUES (1, 0)`
	return []lockers.Migration{{Version: 1, Name: "counter", SQL: map[lockers.Dialect]string{
		lockers.DialectSQLite: ddl, lockers.DialectPostgres: ddl}}}
}
func (*counterExt) Register(lockers.Registrar) error { return nil }
func (c *counterExt) Start(_ context.Context, d lockers.HostDeps) error {
	c.deps = d
	return nil
}
func (*counterExt) Stop(context.Context) error { return nil }

func storages(t *testing.T) map[string]func(*lockers.Config) {
	return map[string]func(*lockers.Config){
		"memory": func(c *lockers.Config) { c.Storage = lockers.StorageMemory },
		"sqlite": func(c *lockers.Config) {
			c.Storage, c.DSN = lockers.StorageSQLite, filepath.Join(t.TempDir(), "l.db")
		},
		"postgres": func(c *lockers.Config) {
			c.Storage, c.DSN = lockers.StoragePostgres, pgtest.DSN(t)
		},
	}
}

// TestConcurrentInTx: 64 goroutines read-modify-write one row through
// HostDeps.DB.InTx. Writers are serialized (SQLite: one write connection with
// BEGIN IMMEDIATE; Postgres: the row lock), so none fails and no increment
// is lost.
func TestConcurrentInTx(t *testing.T) {
	for _, name := range []string{"memory", "sqlite", "postgres"} {
		t.Run(name, func(t *testing.T) {
			cfg := storages(t)[name]
			ext := &counterExt{}
			lockerstest.Start(t, lockerstest.WithConfig(cfg), lockerstest.WithExtension(ext))
			db := ext.deps.DB
			sel, upd := `SELECT n FROM counter_rows WHERE id = 1`, `UPDATE counter_rows SET n = ? WHERE id = 1`
			if ext.deps.Dialect == lockers.DialectPostgres {
				// READ COMMITTED: the read-modify-write locks its row.
				sel, upd = sel+` FOR UPDATE`, `UPDATE counter_rows SET n = $1 WHERE id = 1`
			}
			const workers, each = 64, 4
			ctx := context.Background()
			var wg sync.WaitGroup
			errs := make(chan error, workers*each)
			for i := 0; i < workers; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for j := 0; j < each; j++ {
						errs <- db.InTx(ctx, func(tx lockers.Tx) error {
							var n int
							if err := tx.QueryRowContext(ctx, sel).Scan(&n); err != nil {
								return fmt.Errorf("read: %w", err)
							}
							_, err := tx.ExecContext(ctx, upd, n+1)
							return err
						})
					}
				}()
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				if err != nil {
					t.Fatal(err)
				}
			}
			var n int
			if err := db.Raw().QueryRowContext(ctx, `SELECT n FROM counter_rows WHERE id = 1`).Scan(&n); err != nil {
				t.Fatal(err)
			}
			if n != workers*each {
				t.Fatalf("count = %d, want %d", n, workers*each)
			}
		})
	}
}

// TestInTxSharesDomainTransaction: a Tx from DB.InTx is a SQLTx whose
// after-commit hooks run only on commit.
func TestInTxSharesDomainTransaction(t *testing.T) {
	for _, name := range []string{"memory", "sqlite", "postgres"} {
		t.Run(name, func(t *testing.T) {
			ext := &counterExt{}
			lockerstest.Start(t, lockerstest.WithConfig(storages(t)[name]), lockerstest.WithExtension(ext))
			ctx := context.Background()
			ran := 0
			if err := ext.deps.DB.InTx(ctx, func(tx lockers.Tx) error {
				s, ok := tx.(lockers.SQLTx)
				if !ok {
					t.Fatal("Tx is not a SQLTx")
				}
				if s.Dialect() != ext.deps.Dialect {
					t.Fatalf("dialect %q, deps %q", s.Dialect(), ext.deps.Dialect)
				}
				s.AfterCommit(func() { ran++ })
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			boom := fmt.Errorf("boom")
			if err := ext.deps.DB.InTx(ctx, func(tx lockers.Tx) error {
				tx.(lockers.SQLTx).AfterCommit(func() { ran += 10 })
				return boom
			}); err != boom {
				t.Fatalf("err = %v", err)
			}
			if ran != 1 {
				t.Fatalf("after-commit ran %d", ran)
			}
		})
	}
}
