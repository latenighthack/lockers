// Package storetest is the dialect-agnostic conformance suite every
// store.Store implementation must pass (memstore, sqlite, postgres).
//
// Usage from an adapter's tests:
//
//	func TestConformance(t *testing.T) {
//		storetest.Run(t, func(t *testing.T, cfg store.Config) store.Store {
//			s := openFreshDatabase(t, cfg) // empty schema, migrated
//			t.Cleanup(func() { s.Close() })
//			return s
//		})
//	}
//
// open must return an empty, migrated store honouring cfg, and the store must
// implement store.FaultInjector. Every subtest opens its own store.
package storetest

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"

	"github.com/latenighthack/lockers/go/internal/store"
)

// Opener opens a fresh empty store.
type Opener func(t *testing.T, cfg store.Config) store.Store

// Run runs the whole suite.
func Run(t *testing.T, open Opener) {
	groups := []struct {
		name  string
		tests []test
	}{
		{"sessions", sessionTests},
		{"write", writeTests},
		{"fence", fenceTests},
		{"locks", lockTests},
		{"subscriptions", subscriptionTests},
		{"membership", membershipTests},
		{"work", workTests},
		{"delivery", deliveryTests},
		{"inbox", inboxTests},
		{"misc", miscTests},
		{"optional", optionalTests},
	}
	for _, g := range groups {
		t.Run(g.name, func(t *testing.T) {
			for _, tc := range g.tests {
				t.Run(tc.name, func(t *testing.T) { tc.run(t, open) })
			}
		})
	}
}

type test struct {
	name string
	run  func(t *testing.T, open Opener)
}

// h bundles a store with assertion helpers.
type h struct {
	t *testing.T
	s store.Store
}

func newH(t *testing.T, open Opener) h { return newHCfg(t, open, store.DefaultConfig()) }

func newHCfg(t *testing.T, open Opener, cfg store.Config) h {
	t.Helper()
	s := open(t, cfg)
	if _, ok := s.(store.FaultInjector); !ok {
		t.Fatalf("store %T must implement store.FaultInjector", s)
	}
	return h{t: t, s: s}
}

func (x h) tx(fn func(store.Tx) error) error { return x.s.InTx(context.Background(), fn) }

func (x h) must(fn func(store.Tx) error) {
	x.t.Helper()
	if err := x.tx(fn); err != nil {
		x.t.Fatalf("transaction failed: %v", err)
	}
}

func (x h) view(fn func(store.ReadTx) error) {
	x.t.Helper()
	if err := x.s.View(context.Background(), fn); err != nil {
		x.t.Fatalf("view failed: %v", err)
	}
}

func (x h) session(id string) store.SessionID {
	x.t.Helper()
	sid := store.SessionID(id)
	x.must(func(tx store.Tx) error {
		a, err := tx.AdmitSession(store.Session{ID: sid, NextKeyMaterial: []byte("nk-" + id), AuthorizedPublicKey: []byte("pk-" + id)})
		if err != nil {
			return err
		}
		if a != store.AdmissionCreated {
			return fmt.Errorf("admission %v", a)
		}
		return nil
	})
	return sid
}

func (x h) subscribe(session store.SessionID, room store.RoomID) {
	x.t.Helper()
	x.must(func(tx store.Tx) error {
		_, err := tx.ApplyIntent(store.SubscriptionIntent{Session: session, Room: room, Subscribed: true}, 1)
		return err
	})
}

func (x h) commit(b store.CommitBatch) (store.CommitResult, error) {
	var res store.CommitResult
	err := x.tx(func(tx store.Tx) error {
		r, err := tx.CommitBatch(b)
		res = r
		return err
	})
	return res, err
}

func (x h) mustCommit(b store.CommitBatch) store.CommitResult {
	x.t.Helper()
	r, err := x.commit(b)
	if err != nil {
		x.t.Fatalf("commit failed: %v", err)
	}
	return r
}

func (x h) locker(room store.RoomID, k store.LockerKey) *store.Locker {
	x.t.Helper()
	var out *store.Locker
	x.view(func(tx store.ReadTx) error {
		ls, err := tx.GetLockers(store.SystemActor, room, []store.LockerKey{k})
		if err != nil {
			return err
		}
		if len(ls) == 1 {
			out = &ls[0]
		}
		return nil
	})
	return out
}

func (x h) roomSeq(room store.RoomID) store.RoomSeq {
	x.t.Helper()
	var seq store.RoomSeq
	x.view(func(tx store.ReadTx) error {
		var err error
		seq, err = tx.RoomSeq(room)
		return err
	})
	return seq
}

func (x h) claim(req store.ClaimRequest) []store.Claim {
	x.t.Helper()
	var out []store.Claim
	x.must(func(tx store.Tx) error {
		var err error
		out, err = tx.ClaimDue(req)
		return err
	})
	return out
}

func (x h) work(kind string, id []byte) *store.WorkItem {
	x.t.Helper()
	var out *store.WorkItem
	x.view(func(tx store.ReadTx) error {
		var err error
		out, err = tx.GetWork(kind, id)
		return err
	})
	return out
}

func (x h) nextDue(partition string) (store.UnixMillis, bool) {
	x.t.Helper()
	var at store.UnixMillis
	var ok bool
	x.view(func(tx store.ReadTx) error {
		var err error
		at, ok, err = tx.NextDue(partition, nil)
		return err
	})
	return at, ok
}

// ---------- fixtures ----------

func key(id string) store.LockerKey { return store.LockerKey{ID: store.LockerID(id)} }

func op(name string) store.OpID { return store.OpID(fmt.Sprintf("op:%-13s", name)) }

func digest(s string) []byte {
	d := sha256.Sum256([]byte(s))
	return d[:]
}

func write(k store.LockerKey, expected store.Version, value string) store.LockerWrite {
	return store.LockerWrite{Key: k, ExpectedVersion: expected, Value: []byte(value)}
}

func event(id string) store.EventSpec {
	return store.EventSpec{ID: store.EventID(id), Payload: []byte("payload-" + id)}
}

func claimReq(partition string, now store.UnixMillis) store.ClaimRequest {
	return store.ClaimRequest{Partition: partition, Owner: "worker", Now: now, LeaseFor: 1000, MaxLanes: 64, PerLane: 1}
}

// ---------- assertions ----------

func wantErr(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("got error %v, want %v", err, target)
	}
}

func noErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func equal[T comparable](t *testing.T, what string, got, want T) {
	t.Helper()
	if got != want {
		t.Fatalf("%s: got %v, want %v", what, got, want)
	}
}

func ids(claims []store.Claim) []string {
	out := make([]string, len(claims))
	for i, c := range claims {
		out[i] = string(c.Item.ID)
	}
	return out
}

func sameStrings(t *testing.T, what string, got []string, want ...string) {
	t.Helper()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("%s: got %q, want %q", what, got, want)
	}
}
