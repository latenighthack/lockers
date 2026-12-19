package delivery

import (
	"context"
	"sync"
	"time"
)

// destinations bounds concurrent PostEvents per destination gateway so one
// slow or unreachable peer cannot absorb the worker's lanes.
//
// Each destination admits at most limit calls at a time and at most waiting
// lanes queued for a call slot. A lane that finds the queue full, or waits
// longer than one call timeout, gets errBusy and retries with backoff (its
// room stays ordered behind it). So a stuck destination holds at most
// limit+waiting lanes, each for at most two call timeouts, and the rest of
// the partition's lanes keep delivering to other destinations.
type destinations struct {
	limit, waiting int
	wait           time.Duration

	mu sync.Mutex
	m  map[string]*destination
}

type destination struct {
	slots   chan struct{}
	waiting int
	users   int
}

var errBusy = retryError{"session gateway busy"}

func newDestinations(limit, waiting int, wait time.Duration) *destinations {
	return &destinations{limit: limit, waiting: waiting, wait: wait, m: map[string]*destination{}}
}

// acquire takes a call slot for node; release returns it.
func (d *destinations) acquire(ctx context.Context, node string) (release func(), err error) {
	d.mu.Lock()
	dst := d.m[node]
	if dst == nil {
		dst = &destination{slots: make(chan struct{}, d.limit)}
		d.m[node] = dst
	}
	dst.users++
	select {
	case dst.slots <- struct{}{}:
		d.mu.Unlock()
		return func() { d.put(node, dst) }, nil
	default:
	}
	if dst.waiting >= d.waiting {
		d.done(node, dst)
		d.mu.Unlock()
		return nil, errBusy
	}
	dst.waiting++
	d.mu.Unlock()

	timer := time.NewTimer(d.wait)
	defer timer.Stop()
	var got bool
	select {
	case dst.slots <- struct{}{}:
		got = true
	case <-timer.C:
		err = errBusy
	case <-ctx.Done():
		err = ctx.Err()
	}
	d.mu.Lock()
	dst.waiting--
	if !got {
		d.done(node, dst)
	}
	d.mu.Unlock()
	if !got {
		return nil, err
	}
	return func() { d.put(node, dst) }, nil
}

func (d *destinations) put(node string, dst *destination) {
	<-dst.slots
	d.mu.Lock()
	d.done(node, dst)
	d.mu.Unlock()
}

// done drops a user; an idle destination is forgotten. Requires d.mu.
func (d *destinations) done(node string, dst *destination) {
	if dst.users--; dst.users == 0 && d.m[node] == dst {
		delete(d.m, node)
	}
}
