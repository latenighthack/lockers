package sched

import "github.com/latenighthack/lockers/go/internal/store"

// Metrics is the host metrics sink (lockers.Metrics): labels are key, value
// pairs and never carry identities.
type Metrics interface {
	Inc(name string, labels ...string)
	Observe(name string, value float64, labels ...string)
}

// Work metric names emitted by WorkDrainer.
const (
	// MetricQueueAge observes, per claimed item, the seconds since it was
	// enqueued (now - created_at): the end-to-end age of the work when a
	// worker picks it up, retries included. Labels: kind, attempt
	// (first|retry).
	MetricQueueAge = "lockers.work.queue_age_seconds"
	// MetricSettled counts handler decisions. Labels: kind, action
	// (complete|retry|park|abandon).
	MetricSettled = "lockers.work.settled"
	// MetricRetries counts persisted retries. Labels: kind.
	MetricRetries = "lockers.work.retries"
	// MetricParked counts items a worker parked. Labels: kind. (Items parked
	// inline by ClaimDue for an exceeded deadline or attempt budget are not
	// observed here.)
	MetricParked = "lockers.work.parked"
)

func actionLabel(a Action) string {
	switch a {
	case Retry:
		return "retry"
	case Park:
		return "park"
	case Abandon:
		return "abandon"
	}
	return "complete"
}

func (d *WorkDrainer) observeClaim(c store.Claim) {
	if d.Metrics == nil {
		return
	}
	age := float64(toMillis(d.Clock.Now())-c.Item.CreatedAt) / 1000
	if age < 0 {
		age = 0
	}
	attempt := "first"
	if c.Item.Attempts > 1 {
		attempt = "retry"
	}
	d.Metrics.Observe(MetricQueueAge, age, "kind", c.Item.Kind, "attempt", attempt)
}

func (d *WorkDrainer) observeSettle(c store.Claim, a Action) {
	if d.Metrics == nil {
		return
	}
	kind := c.Item.Kind
	d.Metrics.Inc(MetricSettled, "kind", kind, "action", actionLabel(a))
	switch a {
	case Retry:
		d.Metrics.Inc(MetricRetries, "kind", kind)
	case Park:
		d.Metrics.Inc(MetricParked, "kind", kind)
	}
}

// MetricWakes counts worker wake events. Labels: worker, cause (the
// WakeCause* constants).
const MetricWakes = "lockers.sched.wakes"

// WakeCounter returns a Config.OnWake that counts wakes of the named worker
// (a bounded name such as delivery, push or host). Nil m returns nil.
func WakeCounter(m Metrics, worker string) func(cause string) {
	if m == nil {
		return nil
	}
	return func(cause string) { m.Inc(MetricWakes, "worker", worker, "cause", cause) }
}
