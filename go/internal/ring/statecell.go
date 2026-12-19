package ring

import (
	"context"
	"sync"
)

// StateCell is a conflating observable value (the Go analogue of Kotlin's StateFlow): Watch emits
// the current value immediately and then the latest value after each Set; slow readers skip
// intermediate values but always converge on the newest.
type StateCell[T any] struct {
	mu   sync.Mutex
	v    T
	subs map[*chan T]struct{}
}

func NewStateCell[T any](v T) *StateCell[T] {
	return &StateCell[T]{v: v, subs: map[*chan T]struct{}{}}
}

func (c *StateCell[T]) Value() T {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.v
}

// Set stores v and notifies watchers.
func (c *StateCell[T]) Set(v T) { c.Update(func(T) T { return v }) }

// Update atomically replaces the value with f(old) and notifies watchers.
func (c *StateCell[T]) Update(f func(T) T) T {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.v = f(c.v)
	for s := range c.subs {
		push(*s, c.v)
	}
	return c.v
}

// push delivers v to a cap-1 channel, replacing any undelivered value. Callers hold c.mu, and only
// pushers send, so the final send can never block.
func push[T any](ch chan T, v T) {
	select {
	case ch <- v:
		return
	default:
	}
	select {
	case <-ch:
	default:
	}
	ch <- v
}

// Watch returns a channel that emits the current value then updates, closed when ctx is done.
func (c *StateCell[T]) Watch(ctx context.Context) <-chan T {
	ch := make(chan T, 1)
	c.mu.Lock()
	push(ch, c.v)
	c.subs[&ch] = struct{}{}
	c.mu.Unlock()
	go func() {
		<-ctx.Done()
		c.mu.Lock()
		delete(c.subs, &ch)
		close(ch)
		c.mu.Unlock()
	}()
	return ch
}
