package storetest

import (
	"testing"

	"github.com/latenighthack/lockers/go/internal/store"
)

// optionalTests cover store.WorkCounter, store.SessionLister and the park
// timestamp. Every adapter in this module implements both interfaces.
var optionalTests = []test{
	{"count work by kind partition session and state", func(t *testing.T, open Opener) {
		x := newH(t, open)
		s := x.session("s")
		x.must(func(tx store.Tx) error {
			for i, spec := range []store.WorkSpec{
				{Kind: store.KindPush, ID: store.WorkID("a"), Partition: "push/1", Session: s, Payload: []byte("x")},
				{Kind: store.KindPush, ID: store.WorkID("b"), Partition: "push/2", Session: s, Payload: []byte("x")},
				{Kind: store.KindPush, ID: store.WorkID("c"), Partition: "other", Payload: []byte("x"), MaxAttempts: 1},
				{Kind: "ext", ID: store.WorkID("d"), Partition: "push/1", Payload: []byte("x")},
			} {
				if _, err := tx.EnqueueWork(spec, store.UnixMillis(i)); err != nil {
					return err
				}
			}
			return nil
		})
		count := func(q store.WorkCountQuery) int64 {
			t.Helper()
			var n int64
			x.view(func(tx store.ReadTx) error {
				wc, ok := tx.(store.WorkCounter)
				if !ok {
					t.Fatalf("%T does not implement store.WorkCounter", tx)
				}
				var err error
				n, err = wc.CountWork(q)
				return err
			})
			return n
		}
		equal(t, "kind", count(store.WorkCountQuery{Kind: store.KindPush}), int64(3))
		equal(t, "partition", count(store.WorkCountQuery{Kind: store.KindPush, Partition: "push/1"}), int64(1))
		equal(t, "prefix", count(store.WorkCountQuery{Kind: store.KindPush, PartitionPrefix: "push/"}), int64(2))
		equal(t, "session", count(store.WorkCountQuery{Kind: store.KindPush, Session: s}), int64(2))
		// Park "c" by exhausting its attempts.
		c := x.claim(store.ClaimRequest{Partition: "other", Owner: "o", Now: 10, LeaseFor: 10, MaxLanes: 1, PerLane: 1})
		equal(t, "claimed", len(c), 1)
		equal(t, "leased counts as queued", count(store.WorkCountQuery{Kind: store.KindPush, Partition: "other"}), int64(1))
		x.claim(store.ClaimRequest{Partition: "other", Owner: "o", Now: 20, LeaseFor: 10, MaxLanes: 1, PerLane: 1})
		equal(t, "parked leaves the queue", count(store.WorkCountQuery{Kind: store.KindPush}), int64(2))
		equal(t, "dead letters", count(store.WorkCountQuery{Kind: store.KindPush, States: []store.WorkState{store.WorkParked}}), int64(1))
		w := x.work(store.KindPush, []byte("c"))
		equal(t, "park time recorded", w.CompletedAt, store.UnixMillis(20))
		x.must(func(tx store.Tx) error { return tx.ReplayParked(store.KindPush, store.WorkID("c"), 30, 0) })
		equal(t, "replay clears park time", x.work(store.KindPush, []byte("c")).CompletedAt, store.UnixMillis(0))
		cl := x.claim(store.ClaimRequest{Partition: "other", Owner: "o", Now: 30, LeaseFor: 10, MaxLanes: 1, PerLane: 1})
		x.must(func(tx store.Tx) error { return tx.ParkWork(cl[0], "operator", 35) })
		equal(t, "explicit park time", x.work(store.KindPush, []byte("c")).CompletedAt, store.UnixMillis(35))
		x.view(func(tx store.ReadTx) error {
			_, err := tx.(store.WorkCounter).CountWork(store.WorkCountQuery{})
			wantErr(t, err, store.ErrInvalid)
			return nil
		})
	}},
	{"list sessions pages live identities", func(t *testing.T, open Opener) {
		x := newH(t, open)
		for _, id := range []string{"c", "a", "e", "b", "d"} {
			x.session(id)
		}
		x.must(func(tx store.Tx) error { return tx.DestroySession(store.SessionID("d"), 1) })
		var got []string
		var after store.SessionID
		for {
			var page []store.SessionID
			x.view(func(tx store.ReadTx) error {
				sl, ok := tx.(store.SessionLister)
				if !ok {
					t.Fatalf("%T does not implement store.SessionLister", tx)
				}
				var err error
				page, err = sl.ListSessions(after, 2)
				return err
			})
			for _, s := range page {
				got = append(got, string(s))
			}
			if len(page) < 2 {
				break
			}
			after = page[len(page)-1]
		}
		sameStrings(t, "live sessions in id order", got, "a", "b", "c", "e")
		x.view(func(tx store.ReadTx) error {
			_, err := tx.(store.SessionLister).ListSessions(nil, 0)
			wantErr(t, err, store.ErrInvalid)
			_, err = tx.(store.SessionLister).ListSessions(nil, store.MaxBatchItems+1)
			wantErr(t, err, store.ErrInvalid)
			return nil
		})
	}},
}
