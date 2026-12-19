package room

import (
	"errors"

	"github.com/latenighthack/lockers/go/internal/store"
)

// Metrics is the host metrics sink (lockers.Metrics): labels are key, value
// pairs and never carry identities.
type Metrics interface {
	Inc(name string, labels ...string)
	Observe(name string, value float64, labels ...string)
}

// MetricStaleOwnership counts room transactions refused by the ownership
// fence at commit. Labels: kind (not_owner|epoch_stale).
const MetricStaleOwnership = "lockers.room.stale_ownership"

func (s *Service) observeOwnership(err error) {
	if err == nil || s.cfg.Metrics == nil {
		return
	}
	switch {
	case errors.Is(err, store.ErrEpochStale):
		s.cfg.Metrics.Inc(MetricStaleOwnership, "kind", "epoch_stale")
	case errors.Is(err, store.ErrNotOwner):
		s.cfg.Metrics.Inc(MetricStaleOwnership, "kind", "not_owner")
	}
}
