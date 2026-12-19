package sqlstore

import (
	"embed"
	"fmt"
	"io/fs"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// Migration is one versioned, forward-only schema step of a component.
type Migration struct {
	Version int
	Name    string
	SQL     string
}

// Component is the migration namespace of the Lockers domain schema in the
// host's lockers_migrations table.
const Component = "lockers"

// migrationFiles holds the Lockers domain schema, one directory per dialect:
// migrations/{sqlite,postgres}/NNNN_name.sql. Versions start at 1 and are
// contiguous; a file is never edited once released (add a new one instead).
// See docs/go/STORE-DESIGN.md §3 for the meaning of every column.
//
//go:embed migrations/sqlite/*.sql migrations/postgres/*.sql
var migrationFiles embed.FS

// LoadMigrations reads NNNN_name.sql files from dir in fsys. NNNN is the
// version (decimal, at least four digits); name is the rest with underscores
// read as spaces. Versions must be unique and contiguous from 1.
func LoadMigrations(fsys fs.FS, dir string) ([]Migration, error) {
	entries, err := fs.ReadDir(fsys, dir)
	if err != nil {
		return nil, err
	}
	var out []Migration
	for _, e := range entries {
		if e.IsDir() {
			return nil, fmt.Errorf("lockers: migration %s/%s: unexpected directory", dir, e.Name())
		}
		file := e.Name()
		base, ok := strings.CutSuffix(file, ".sql")
		num, name, ok2 := strings.Cut(base, "_")
		if !ok || !ok2 || len(num) < 4 || name == "" || strings.Trim(num, "0123456789") != "" ||
			strings.Trim(name, "abcdefghijklmnopqrstuvwxyz0123456789_") != "" {
			return nil, fmt.Errorf("lockers: migration file %s/%s: want NNNN_lower_snake_name.sql", dir, file)
		}
		v, err := strconv.Atoi(num)
		if err != nil || v <= 0 {
			return nil, fmt.Errorf("lockers: migration file %s/%s: invalid version", dir, file)
		}
		body, err := fs.ReadFile(fsys, path.Join(dir, file))
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(string(body)) == "" {
			return nil, fmt.Errorf("lockers: migration file %s/%s is empty", dir, file)
		}
		out = append(out, Migration{Version: v, Name: strings.ReplaceAll(name, "_", " "), SQL: string(body)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Version < out[j].Version })
	for i, m := range out {
		if m.Version != i+1 {
			if i > 0 && out[i-1].Version == m.Version {
				return nil, fmt.Errorf("lockers: migrations in %s: duplicate version %d", dir, m.Version)
			}
			return nil, fmt.Errorf("lockers: migrations in %s: version %d missing (versions must be contiguous from 1)", dir, i+1)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("lockers: no migrations in %s", dir)
	}
	return out, nil
}

var (
	loadOnce sync.Once
	loaded   map[string][]Migration
	loadErr  error
)

// Migrations returns the Lockers domain schema migrations for d. The files
// are embedded in the binary, so a malformed set is a build defect and
// panics.
func Migrations(d *Dialect) []Migration {
	loadOnce.Do(func() {
		loaded = map[string][]Migration{}
		for _, dir := range []string{"sqlite", "postgres"} {
			ms, err := LoadMigrations(migrationFiles, "migrations/"+dir)
			if err != nil {
				loadErr = err
				return
			}
			loaded[dir] = ms
		}
	})
	if loadErr != nil {
		panic(loadErr)
	}
	dir := "sqlite"
	if d.Postgres {
		dir = "postgres"
	}
	return append([]Migration(nil), loaded[dir]...)
}
