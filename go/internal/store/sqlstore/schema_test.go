package sqlstore

import (
	"strings"
	"testing"
	"testing/fstest"
)

func TestEmbeddedMigrationsLoad(t *testing.T) {
	for _, d := range []*Dialect{{Name: "sqlite"}, {Name: "postgres", Postgres: true}} {
		ms := Migrations(d)
		if len(ms) < 2 || ms[0].Version != 1 || ms[0].Name != "domain schema" {
			t.Fatalf("%s: %+v", d.Name, ms)
		}
	}
	if Migrations(&Dialect{Name: "sqlite"})[0].SQL == Migrations(&Dialect{Postgres: true})[0].SQL {
		t.Fatal("dialects must have their own files")
	}
}

func TestLoadMigrationsRejectsBadSets(t *testing.T) {
	file := func(s string) *fstest.MapFile { return &fstest.MapFile{Data: []byte(s)} }
	cases := map[string]struct {
		fs   fstest.MapFS
		want string
	}{
		"malformed name":  {fstest.MapFS{"m/1_x.sql": file("SELECT 1")}, "NNNN_lower_snake_name"},
		"no name":         {fstest.MapFS{"m/0001.sql": file("SELECT 1")}, "NNNN_lower_snake_name"},
		"wrong extension": {fstest.MapFS{"m/0001_x.txt": file("SELECT 1")}, "NNNN_lower_snake_name"},
		"upper case name": {fstest.MapFS{"m/0001_Init.sql": file("SELECT 1")}, "NNNN_lower_snake_name"},
		"zero version":    {fstest.MapFS{"m/0000_x.sql": file("SELECT 1")}, "invalid version"},
		"duplicate":       {fstest.MapFS{"m/0001_a.sql": file("SELECT 1"), "m/0001_b.sql": file("SELECT 1")}, "duplicate version 1"},
		"gap":             {fstest.MapFS{"m/0001_a.sql": file("SELECT 1"), "m/0003_c.sql": file("SELECT 1")}, "version 2 missing"},
		"not from one":    {fstest.MapFS{"m/0002_b.sql": file("SELECT 1")}, "version 1 missing"},
		"empty file":      {fstest.MapFS{"m/0001_a.sql": file("  \n")}, "empty"},
		"subdirectory":    {fstest.MapFS{"m/0001_a.sql": file("SELECT 1"), "m/x/0002_b.sql": file("SELECT 1")}, "unexpected directory"},
		"no files":        {fstest.MapFS{"m/x/0001_a.sql": file("SELECT 1")}, "unexpected directory"},
	}
	for name, c := range cases {
		_, err := LoadMigrations(c.fs, "m")
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want %q", name, err, c.want)
		}
	}
	ms, err := LoadMigrations(fstest.MapFS{"m/0002_add_index.sql": file("B"), "m/0001_domain_schema.sql": file("A")}, "m")
	if err != nil || len(ms) != 2 || ms[0].SQL != "A" || ms[1].Name != "add index" || ms[1].Version != 2 {
		t.Fatalf("%+v %v", ms, err)
	}
}
