package sqlite_test

import (
	"database/sql"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/sqlite"
	"github.com/latenighthack/lockers/go/internal/store/sqlstore"
)

func rawDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// schemaOf is the normalized sqlite_master plus the recorded versions.
func schemaOf(t *testing.T, path string) []string {
	t.Helper()
	db := rawDB(t, path)
	rows, err := db.Query(`SELECT type, name, tbl_name, COALESCE(sql, '') FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var typ, name, tbl, def string
		if err := rows.Scan(&typ, &name, &tbl, &def); err != nil {
			t.Fatal(err)
		}
		out = append(out, typ+"|"+name+"|"+tbl+"|"+strings.Join(strings.Fields(def), " "))
	}
	vs, err := db.Query(`SELECT extension, version, name FROM lockers_migrations ORDER BY extension, version`)
	if err != nil {
		t.Fatal(err)
	}
	defer vs.Close()
	for vs.Next() {
		var ext, name string
		var v int
		if err := vs.Scan(&ext, &v, &name); err != nil {
			t.Fatal(err)
		}
		out = append(out, "migration|"+ext+"|"+name+"|"+strconv.Itoa(v))
	}
	return out
}

// TestUpgradeFromEveryVersionMatchesFreshInstall: a database migrated by
// each older binary (a prefix of the migrations) and then by this one ends
// with the same schema as a fresh install.
func TestUpgradeFromEveryVersionMatchesFreshInstall(t *testing.T) {
	d := sqlite.NewDialect()
	ms := sqlstore.Migrations(d)
	fresh := filepath.Join(t.TempDir(), "fresh.db")
	s, err := sqlite.Open(t.Context(), sqlite.Config{Path: fresh}, store.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	want := schemaOf(t, fresh)
	for k := 1; k < len(ms); k++ {
		path := filepath.Join(t.TempDir(), "old.db")
		db := rawDB(t, path)
		if err := sqlstore.Migrate(t.Context(), db, d, sqlstore.Component, ms[:k], time.Now); err != nil {
			t.Fatalf("v%d: %v", k, err)
		}
		_ = db.Close()
		s, err := sqlite.Open(t.Context(), sqlite.Config{Path: path}, store.DefaultConfig())
		if err != nil {
			t.Fatalf("upgrade from v%d: %v", k, err)
		}
		_ = s.Close()
		if got := schemaOf(t, path); !reflect.DeepEqual(got, want) {
			t.Fatalf("upgrade from v%d differs from fresh install:\n got %q\nwant %q", k, got, want)
		}
	}
}

// TestNewerSchemaRefusesToOpen: a database written by a newer release fails
// Open instead of running against tables this binary does not understand.
func TestNewerSchemaRefusesToOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "l.db")
	s, err := sqlite.Open(t.Context(), sqlite.Config{Path: path}, store.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	head := len(sqlstore.Migrations(sqlite.NewDialect()))
	db := rawDB(t, path)
	if _, err := db.Exec(`INSERT INTO lockers_migrations (extension, version, name, applied_at) VALUES ('lockers', ?, 'future', 'x')`, head+5); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	_, err = sqlite.Open(t.Context(), sqlite.Config{Path: path}, store.DefaultConfig())
	if err == nil {
		t.Fatal("newer schema opened")
	}
	assertNewer(t, err, head)
}

func assertNewer(t *testing.T, err error, head int) {
	t.Helper()
	for _, want := range []string{`"lockers"`, "at version " + strconv.Itoa(head+5), "only knows up to " + strconv.Itoa(head), "downgrade"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q lacks %q", err, want)
		}
	}
	t.Logf("newer schema: %v", err)
}
