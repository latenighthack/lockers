package memstore_test

import (
	"testing"

	"github.com/latenighthack/lockers/go/internal/store"
	"github.com/latenighthack/lockers/go/internal/store/memstore"
	"github.com/latenighthack/lockers/go/internal/store/storetest"
)

func TestConformance(t *testing.T) {
	storetest.Run(t, func(t *testing.T, cfg store.Config) store.Store {
		s := memstore.New(cfg)
		t.Cleanup(func() { _ = s.Close() })
		return s
	})
}
