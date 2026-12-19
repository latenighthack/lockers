package postgres_test

import (
	"database/sql"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/latenighthack/lockers/go/internal/pgtest"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/postgres"
	"github.com/latenighthack/lockers/go/internal/store/sqlstore"
)

func rawDB(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func collect(t *testing.T, db *sql.DB, prefix, q string) []string {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	var out []string
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		parts := []string{prefix}
		for _, v := range vals {
			parts = append(parts, strings.Join(strings.Fields(v.String), " "))
		}
		out = append(out, strings.Join(parts, "|"))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// schemaOf describes the public schema of the database at dsn: columns,
// indexes, sequences and the recorded migration versions.
func schemaOf(t *testing.T, dsn string) []string {
	t.Helper()
	db := rawDB(t, dsn)
	defer db.Close()
	var out []string
	out = append(out, collect(t, db, "column", `SELECT table_name, column_name, data_type, is_nullable, column_default
		FROM information_schema.columns WHERE table_schema = 'public' ORDER BY table_name, column_name`)...)
	out = append(out, collect(t, db, "index", `SELECT tablename, indexname, indexdef FROM pg_indexes
		WHERE schemaname = 'public' ORDER BY tablename, indexname`)...)
	out = append(out, collect(t, db, "sequence", `SELECT sequence_name, data_type, start_value, increment
		FROM information_schema.sequences WHERE sequence_schema = 'public' ORDER BY sequence_name`)...)
	out = append(out, collect(t, db, "migration", `SELECT extension, version::text, name FROM lockers_migrations ORDER BY extension, version`)...)
	return out
}

func TestUpgradeFromEveryVersionMatchesFreshInstall(t *testing.T) {
	d := postgres.NewDialect("")
	ms := sqlstore.Migrations(d)
	fresh := pgtest.DSN(t)
	s, err := postgres.Open(t.Context(), postgres.Config{DSN: fresh}, store.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	want := schemaOf(t, fresh)
	if len(want) == 0 {
		t.Fatal("empty schema description")
	}
	for k := 1; k < len(ms); k++ {
		dsn := pgtest.DSN(t)
		db := rawDB(t, dsn)
		if err := sqlstore.Migrate(t.Context(), db, d, sqlstore.Component, ms[:k], time.Now); err != nil {
			t.Fatalf("v%d: %v", k, err)
		}
		_ = db.Close()
		s, err := postgres.Open(t.Context(), postgres.Config{DSN: dsn}, store.DefaultConfig())
		if err != nil {
			t.Fatalf("upgrade from v%d: %v", k, err)
		}
		_ = s.Close()
		if got := schemaOf(t, dsn); !reflect.DeepEqual(got, want) {
			t.Fatalf("upgrade from v%d differs from fresh install:\n got %q\nwant %q", k, got, want)
		}
	}
}

func TestNewerSchemaRefusesToOpen(t *testing.T) {
	dsn := pgtest.DSN(t)
	s, err := postgres.Open(t.Context(), postgres.Config{DSN: dsn}, store.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	head := len(sqlstore.Migrations(postgres.NewDialect("")))
	db := rawDB(t, dsn)
	if _, err := db.Exec(`INSERT INTO lockers_migrations (extension, version, name, applied_at) VALUES ('lockers', $1, 'future', 'x')`, head+5); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	_, err = postgres.Open(t.Context(), postgres.Config{DSN: dsn}, store.DefaultConfig())
	if err == nil {
		t.Fatal("newer schema opened")
	}
	for _, want := range []string{`"lockers"`, "at version " + strconv.Itoa(head+5), "only knows up to " + strconv.Itoa(head), "downgrade"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q lacks %q", err, want)
		}
	}
}
