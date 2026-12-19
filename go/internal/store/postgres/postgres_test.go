package postgres_test

import (
	"os"
	"testing"

	"github.com/latenighthack/lockers/go/internal/pgtest"
	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/postgres"
	"github.com/latenighthack/lockers/go/internal/store/sqlstore"
	"github.com/latenighthack/lockers/go/internal/store/storetest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

func open(t *testing.T, cfg store.Config) *sqlstore.Store {
	t.Helper()
	s, err := postgres.Open(t.Context(), postgres.Config{DSN: pgtest.DSN(t)}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestConformance(t *testing.T) {
	storetest.Run(t, func(t *testing.T, cfg store.Config) store.Store { return open(t, cfg) })
}
