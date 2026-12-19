package storetest

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/latenighthack/lockers/go/internal/store"
)

func (x h) complete(c store.Claim, now store.UnixMillis) {
	x.t.Helper()
	x.must(func(tx store.Tx) error { return tx.CompleteWork(c, now) })
}

func (x h) events(r store.RoomID, now store.UnixMillis, ids ...string) {
	x.t.Helper()
	var es []store.EventSpec
	for _, id := range ids {
		es = append(es, event(id))
	}
	x.mustCommit(store.CommitBatch{Room: r, Partition: "p", Events: es, Now: now})
}

var workTests = []test{
	{"owner-only events resolve only covering subscriptions", func(t *testing.T, open Opener) {
		x := newH(t, open)
		plain, whole, ks2, ks3 := x.session("a"), x.session("b"), x.session("c"), x.session("d")
		for i, sub := range []struct {
			s store.SessionID
			o store.OwnerVerification
		}{{plain, store.OwnerVerification{}}, {whole, store.OwnerVerification{Verified: true, WholeRoom: true}},
			{ks2, store.OwnerVerification{Verified: true, Keyspace: 2}}, {ks3, store.OwnerVerification{Verified: true, Keyspace: 3}}} {
			_, err := x.intent(store.SubscriptionIntent{Session: sub.s, Room: room, Revision: int64(i + 1), Subscribed: true, Owner: sub.o})
			noErr(t, err)
		}
		x.events(room, 0, "e1")
		cl := x.claim(claimReq("p", 0))[0]
		resolve := func(ks *int64) string {
			var res store.Resolution
			x.must(func(tx store.Tx) error {
				var err error
				res, err = tx.ResolveGroups(store.ResolveRequest{Claim: cl, Now: 5, MaxRecipients: 16, OwnerOnlyKeyspace: ks})
				return err
			})
			var got []store.SessionID
			for _, g := range res.Groups {
				got = append(got, g.Sessions...)
			}
			return fmt.Sprintf("%s", got)
		}
		two := int64(2)
		equal(t, "open keyspace reaches everyone", resolve(nil), "[a b c d]")
		equal(t, "owner-only keyspace 2", resolve(&two), "[b c]")
	}},
	{"per-room ordering", func(t *testing.T, open Opener) {
		x := newH(t, open)
		x.events(room, 0, "e1", "e2", "e3")
		c := x.claim(claimReq("p", 0))
		sameStrings(t, "head only", ids(c), "e1")
		sameStrings(t, "blocked behind leased head", ids(x.claim(claimReq("p", 1))))
		x.complete(c[0], 2)
		c = x.claim(claimReq("p", 2))
		sameStrings(t, "next in order", ids(c), "e2")
		equal(t, "seq carried", c[0].Item.Seq, store.RoomSeq(2))
		equal(t, "payload carried", string(c[0].Item.Payload), "payload-e2")
		x.complete(c[0], 3)
		req := claimReq("p", 3)
		req.PerLane = 8
		x.events(room, 3, "e4", "e5")
		sameStrings(t, "consecutive prefix", ids(x.claim(req)), "e3", "e4", "e5")
	}},
	{"complete a run of claims at once", func(t *testing.T, open Opener) {
		x := newH(t, open)
		other := store.RoomID("room-2")
		x.events(room, 0, "e1", "e2", "e3", "e4")
		x.events(other, 0, "o1", "o2")
		req := claimReq("p", 0)
		req.PerLane = 3
		c := x.claim(req)
		sameStrings(t, "prefixes of both lanes", ids(c), "e1", "e2", "e3", "o1", "o2")
		// One stale token: nothing is settled.
		stale := append([]store.Claim{}, c...)
		stale[1].Token = "stale"
		wantErr(t, x.tx(func(tx store.Tx) error { return tx.CompleteWorks(stale, 1) }), store.ErrLeaseLost)
		wantErr(t, x.tx(func(tx store.Tx) error { return tx.CompleteWorks([]store.Claim{c[0], c[0]}, 1) }), store.ErrInvalid)
		equal(t, "still leased", x.work(store.KindDelivery, []byte("e2")).State, store.WorkLeased)
		x.must(func(tx store.Tx) error { return tx.CompleteWorks(c, 2) })
		for _, id := range []string{"e1", "e2", "e3", "o1", "o2"} {
			if x.work(store.KindDelivery, []byte(id)) != nil {
				t.Fatalf("%s not settled", id)
			}
		}
		next := x.claim(claimReq("p", 3))
		sameStrings(t, "the lane head moved past the run", ids(next), "e4")
		wantErr(t, x.tx(func(tx store.Tx) error { return tx.CompleteWorks(c[:1], 4) }), store.ErrLeaseLost)
		x.must(func(tx store.Tx) error { return tx.CompleteWorks(nil, 4) })
		x.must(func(tx store.Tx) error { return tx.CompleteWorks(next, 4) })
		x.view(func(tx store.ReadTx) error {
			_, ok, err := tx.NextDue("p", []string{store.KindDelivery})
			equal(t, "drained", ok, false)
			return err
		})
	}},
	{"in-flight follower blocks the rest of its lane", func(t *testing.T, open Opener) {
		x := newH(t, open)
		x.events(room, 0, "e1", "e2", "e3")
		req := claimReq("p", 0)
		req.PerLane = 2
		c := x.claim(req)
		sameStrings(t, "prefix", ids(c), "e1", "e2")
		// e1 fails fast and is due again while e2 is still being delivered.
		x.must(func(tx store.Tx) error { return tx.RetryWork(c[0], 10, "x") })
		req = claimReq("p", 10)
		req.PerLane = 8
		sameStrings(t, "e3 must wait behind in-flight e2", ids(x.claim(req)), "e1")
	}},
	{"released followers wait behind a retried head without counting attempts", func(t *testing.T, open Opener) {
		x := newH(t, open)
		x.events(room, 0, "e1", "e2", "e3")
		req := claimReq("p", 0)
		req.PerLane = 3
		c := x.claim(req)
		sameStrings(t, "prefix", ids(c), "e1", "e2", "e3")
		// e1 fails; the drainer hands back e2 and e3 unstarted.
		x.must(func(tx store.Tx) error {
			if err := tx.RetryWork(c[0], 10, "x"); err != nil {
				return err
			}
			if err := tx.ReleaseWork(c[1]); err != nil {
				return err
			}
			return tx.ReleaseWork(c[2])
		})
		w := x.work(store.KindDelivery, []byte("e2"))
		equal(t, "released is pending", w.State, store.WorkPending)
		equal(t, "attempt uncounted", w.Attempts, int32(0))
		equal(t, "lease cleared", w.LeaseToken, "")
		wantErr(t, x.tx(func(tx store.Tx) error { return tx.ReleaseWork(c[1]) }), store.ErrLeaseLost)
		wantErr(t, x.tx(func(tx store.Tx) error { return tx.CompleteWork(c[2], 1) }), store.ErrLeaseLost)
		req = claimReq("p", 5)
		req.PerLane = 8
		sameStrings(t, "released followers stay behind the retried head", ids(x.claim(req)))
		at, ok := x.nextDue("p")
		equal(t, "due is the head's retry", ok, true)
		equal(t, "head retry time", at, store.UnixMillis(10))
		req.Now = 10
		c = x.claim(req)
		sameStrings(t, "lane resumes in order", ids(c), "e1", "e2", "e3")
		equal(t, "head attempts", c[0].Item.Attempts, int32(2))
		equal(t, "follower attempts", c[1].Item.Attempts, int32(1))
	}},
	{"fairness across rooms", func(t *testing.T, open Opener) {
		x := newH(t, open)
		a, b, c := store.RoomID("ra"), store.RoomID("rb"), store.RoomID("rc")
		x.events(a, 0, "a1", "a2", "a3", "a4")
		x.events(b, 1, "b1")
		x.events(c, 2, "c1", "c2")
		req := claimReq("p", 5)
		req.MaxLanes = 2
		req.PerLane = 1
		sameStrings(t, "oldest lanes first, one each", ids(x.claim(req)), "a1", "b1")
		sameStrings(t, "remaining lane", ids(x.claim(req)), "c1")
	}},
	{"retry persists concrete due time", func(t *testing.T, open Opener) {
		x := newH(t, open)
		x.events(room, 100, "e1")
		at, ok := x.nextDue("p")
		equal(t, "due now", ok, true)
		equal(t, "due at enqueue", at, store.UnixMillis(100))
		c := x.claim(claimReq("p", 100))
		at, _ = x.nextDue("p")
		equal(t, "lease is a due time", at, store.UnixMillis(1100))
		x.must(func(tx store.Tx) error { return tx.RetryWork(c[0], 600, "gateway timeout") })
		at, _ = x.nextDue("p")
		equal(t, "retry due", at, store.UnixMillis(600))
		sameStrings(t, "not before due", ids(x.claim(claimReq("p", 599))))
		c = x.claim(claimReq("p", 600))
		sameStrings(t, "at due", ids(c), "e1")
		equal(t, "attempts", c[0].Item.Attempts, int32(2))
		equal(t, "last error", c[0].Item.LastError, "gateway timeout")
		_, ok = x.nextDue("other")
		equal(t, "other partition has nothing", ok, false)
	}},
	{"expired lease is reclaimed and old token is lost", func(t *testing.T, open Opener) {
		x := newH(t, open)
		x.events(room, 0, "e1")
		old := x.claim(claimReq("p", 0))
		sameStrings(t, "still leased", ids(x.claim(claimReq("p", 999))))
		fresh := x.claim(claimReq("p", 1000))
		sameStrings(t, "reclaimed", ids(fresh), "e1")
		wantErr(t, x.tx(func(tx store.Tx) error { return tx.CompleteWork(old[0], 1001) }), store.ErrLeaseLost)
		wantErr(t, x.tx(func(tx store.Tx) error { return tx.RetryWork(old[0], 2000, "x") }), store.ErrLeaseLost)
		x.must(func(tx store.Tx) error { return tx.RenewWork(fresh[0], 1500, 1000) })
		sameStrings(t, "renewed lease holds", ids(x.claim(claimReq("p", 2400))))
		x.complete(fresh[0], 2401)
		if x.work(store.KindDelivery, []byte("e1")) != nil {
			t.Fatal("completed delivery retained without RetainFor")
		}
		_, ok := x.nextDue("p")
		equal(t, "idle", ok, false)
	}},
	{"park on deadline and attempts; later work proceeds; explicit replay", func(t *testing.T, open Opener) {
		cfg := store.DefaultConfig()
		cfg.Limits.DeliveryRetryWindow = 1000
		x := newHCfg(t, open, cfg)
		x.events(room, 0, "e1")
		c := x.claim(claimReq("p", 0))
		x.events(room, 500, "e2")
		x.must(func(tx store.Tx) error { return tx.RetryWork(c[0], 1000, "fail") })
		c = x.claim(claimReq("p", 1000))
		sameStrings(t, "e1 parked at deadline, e2 claimed", ids(c), "e2")
		w := x.work(store.KindDelivery, []byte("e1"))
		equal(t, "parked", w.State, store.WorkParked)
		if w.ParkedReason == "" {
			t.Fatal("parked without reason")
		}
		var parked []store.WorkItem
		x.view(func(tx store.ReadTx) error {
			var err error
			parked, err = tx.ListParked(store.KindDelivery, nil, 10)
			return err
		})
		equal(t, "listed", len(parked), 1)
		x.complete(c[0], 1001)
		x.must(func(tx store.Tx) error { return tx.ReplayParked(store.KindDelivery, store.WorkID("e1"), 2000, 0) })
		c = x.claim(claimReq("p", 2000))
		sameStrings(t, "replayed", ids(c), "e1")
		equal(t, "attempts reset", c[0].Item.Attempts, int32(1))
		x.must(func(tx store.Tx) error { return tx.ParkWork(c[0], "operator", 2001) })
		x.must(func(tx store.Tx) error { return tx.DiscardParked(store.KindDelivery, store.WorkID("e1"), 2002) })
		wantErr(t, x.tx(func(tx store.Tx) error { return tx.ReplayParked(store.KindDelivery, store.WorkID("e1"), 1, 0) }), store.ErrNotFound)

		x.must(func(tx store.Tx) error {
			_, err := tx.EnqueueWork(store.WorkSpec{Kind: "ext", ID: store.WorkID("w"), Partition: "p", MaxAttempts: 1, Payload: []byte("x")}, 0)
			return err
		})
		c = x.claim(store.ClaimRequest{Partition: "p", Kinds: []string{"ext"}, Owner: "o", Now: 0, LeaseFor: 10, MaxLanes: 1, PerLane: 1})
		sameStrings(t, "first attempt", ids(c), "w")
		sameStrings(t, "exhausted attempts park", ids(x.claim(store.ClaimRequest{Partition: "p", Kinds: []string{"ext"}, Owner: "o", Now: 10, LeaseFor: 10, MaxLanes: 1, PerLane: 1})))
		equal(t, "parked", x.work("ext", []byte("w")).State, store.WorkParked)
	}},
	{"byte budget", func(t *testing.T, open Opener) {
		x := newH(t, open)
		for i := range 3 {
			x.must(func(tx store.Tx) error {
				_, err := tx.EnqueueWork(store.WorkSpec{Kind: "b", ID: store.WorkID(fmt.Sprint(i)), Partition: "p", Payload: make([]byte, 40)}, 0)
				return err
			})
		}
		x.must(func(tx store.Tx) error {
			_, err := tx.EnqueueWork(store.WorkSpec{Kind: "b", ID: store.WorkID("huge"), Partition: "p", Payload: make([]byte, 500), NotBefore: 1}, 0)
			return err
		})
		req := store.ClaimRequest{Partition: "p", Owner: "o", Now: 0, LeaseFor: 100, MaxLanes: 64, PerLane: 1, MaxBytes: 100}
		equal(t, "budget-bounded", len(x.claim(req)), 2)
		req.Now = 1
		got := x.claim(req)
		sameStrings(t, "oversize parked, rest claimed", ids(got), "2")
		equal(t, "oversize parked", x.work("b", []byte("huge")).State, store.WorkParked)
	}},
	{"work identity dedup and reuse", func(t *testing.T, open Opener) {
		x := newH(t, open)
		spec := store.WorkSpec{Kind: store.KindPush, ID: store.WorkID("p1"), Partition: "push", Payload: []byte("a"), RetainFor: 100}
		x.must(func(tx store.Tx) error { _, err := tx.EnqueueWork(spec, 0); return err })
		x.must(func(tx store.Tx) error { _, err := tx.EnqueueWork(spec, 1); return err })
		c := x.claim(claimReq("push", 1))
		equal(t, "enqueued once", len(c), 1)
		x.complete(c[0], 5)
		x.must(func(tx store.Tx) error { _, err := tx.EnqueueWork(spec, 6); return err })
		equal(t, "completed identity dedups", len(x.claim(claimReq("push", 6))), 0)
		spec.Payload = []byte("b")
		wantErr(t, x.tx(func(tx store.Tx) error { _, err := tx.EnqueueWork(spec, 7); return err }), store.ErrIdentityReuse)
		equal(t, "done", x.work(store.KindPush, []byte("p1")).State, store.WorkDone)
		x.must(func(tx store.Tx) error {
			at, ok, err := tx.NextExpiry()
			equal(t, "expiry", at, store.UnixMillis(105))
			equal(t, "expiring", ok, true)
			n, err2 := tx.PruneExpired(105, 10)
			equal(t, "pruned", n, 1)
			return errors.Join(err, err2)
		})
		if x.work(store.KindPush, []byte("p1")) != nil {
			t.Fatal("retained work not pruned")
		}
	}},
	{"concurrent claimers never share a lane", func(t *testing.T, open Opener) {
		x := newH(t, open)
		for r := range 8 {
			x.events(store.RoomID(fmt.Sprintf("room-%d", r)), 0, fmt.Sprintf("r%d-a", r), fmt.Sprintf("r%d-b", r))
		}
		var mu sync.Mutex
		seen := map[string]int{}
		var wg sync.WaitGroup
		for w := range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				req := store.ClaimRequest{Partition: "p", Owner: fmt.Sprintf("w%d", w), Now: 0, LeaseFor: 1000, MaxLanes: 2, PerLane: 2}
				for _, c := range x.claim(req) {
					mu.Lock()
					seen[string(c.Item.ID)]++
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		equal(t, "every item claimed", len(seen), 16)
		for id, n := range seen {
			if n != 1 {
				t.Fatalf("%s claimed %d times", id, n)
			}
		}
	}},
	{"claim bounds", func(t *testing.T, open Opener) {
		x := newH(t, open)
		for _, req := range []store.ClaimRequest{
			{Partition: "p", Owner: "", LeaseFor: 1, MaxLanes: 1, PerLane: 1},
			{Partition: "p", Owner: "o", LeaseFor: 0, MaxLanes: 1, PerLane: 1},
			{Partition: "p", Owner: "o", LeaseFor: 30_001, MaxLanes: 1, PerLane: 1},
			{Partition: "p", Owner: "o", LeaseFor: 1, MaxLanes: 65, PerLane: 1},
			{Partition: "p", Owner: "o", LeaseFor: 1, MaxLanes: 1, PerLane: 0},
		} {
			err := x.tx(func(tx store.Tx) error { _, err := tx.ClaimDue(req); return err })
			wantErr(t, err, store.ErrInvalid)
		}
	}},
}

var deliveryTests = []test{
	{"recipients come from authoritative subscriptions at expansion", func(t *testing.T, open Opener) {
		x := newH(t, open)
		a, b, c, d := x.session("a"), x.session("b"), x.session("c"), x.session("d")
		for _, s := range []store.SessionID{a, b, c} {
			x.subscribe(s, room)
		}
		x.events(room, 0, "e1")
		// Between enqueue and expansion: b unsubscribes, c is destroyed, d subscribes late.
		_, err := x.intent(store.SubscriptionIntent{Session: b, Room: room, Subscribed: false})
		noErr(t, err)
		x.must(func(tx store.Tx) error { return tx.DestroySession(c, 1) })
		x.subscribe(d, room)
		x.must(func(tx store.Tx) error {
			return tx.PutGateway(store.GatewayEntry{Session: a, Node: "n1", Addr: "n1:443", ExpiresAt: 1000})
		})
		cl := x.claim(claimReq("p", 0))
		var res store.Resolution
		x.must(func(tx store.Tx) error {
			var err error
			res, err = tx.ResolveGroups(store.ResolveRequest{Claim: cl[0], Now: 5, MaxRecipients: 16})
			return err
		})
		equal(t, "done", res.Done, true)
		equal(t, "groups", len(res.Groups), 1)
		equal(t, "gateway node", res.Groups[0].Node, "n1")
		equal(t, "gateway addr", res.Groups[0].Addr, "n1:443")
		equal(t, "only a", fmt.Sprintf("%s", res.Groups[0].Sessions), "[a]")
	}},
	{"bounded expansion pages with durable progress", func(t *testing.T, open Opener) {
		x := newH(t, open)
		var all []string
		for i := range 5 {
			s := x.session(fmt.Sprintf("s%d", i))
			x.subscribe(s, room)
			all = append(all, string(s))
		}
		x.events(room, 0, "e1")
		cl := x.claim(claimReq("p", 0))[0]
		var got []string
		for range 10 {
			var res store.Resolution
			x.must(func(tx store.Tx) error {
				var err error
				if res, err = tx.ResolveGroups(store.ResolveRequest{Claim: cl, Now: 0, MaxRecipients: 2}); err != nil {
					return err
				}
				var items []store.InboxItem
				for _, g := range res.Groups {
					equal(t, "offline group", g.Node, "")
					for _, s := range g.Sessions {
						got = append(got, string(s))
						items = append(items, store.InboxItem{Session: s, Event: store.EventID("e1"), Room: room, Seq: cl.Item.Seq, Payload: cl.Item.Payload})
					}
				}
				if len(items) > 2 {
					t.Fatalf("page exceeds recipient bound: %d", len(items))
				}
				if _, err := tx.AcceptInboxBatch(items, 0); err != nil {
					return err
				}
				if res.Done {
					return tx.CompleteWork(cl, 0)
				}
				return tx.AdvanceWork(cl, res.Cursor)
			})
			if res.Done {
				break
			}
		}
		sameStrings(t, "every recipient once, in order", got, all...)
		if x.work(store.KindDelivery, []byte("e1")) != nil {
			t.Fatal("delivery not completed")
		}
		cl2 := func() store.Claim {
			x.events(room, 1, "big")
			return x.claim(claimReq("p", 1))[0]
		}()
		err := x.tx(func(tx store.Tx) error {
			_, err := tx.ResolveGroups(store.ResolveRequest{Claim: cl2, Now: 1, MaxRecipients: 16, MaxExpansionBytes: 100})
			return err
		})
		wantErr(t, err, store.ErrQuota)
		err = x.tx(func(tx store.Tx) error {
			_, err := tx.ResolveGroups(store.ResolveRequest{Claim: cl2, Now: 1, MaxRecipients: 0})
			return err
		})
		wantErr(t, err, store.ErrInvalid)
	}},
	{"progress survives lease loss", func(t *testing.T, open Opener) {
		x := newH(t, open)
		for i := range 3 {
			x.subscribe(x.session(fmt.Sprintf("s%d", i)), room)
		}
		x.events(room, 0, "e1")
		cl := x.claim(claimReq("p", 0))[0]
		x.must(func(tx store.Tx) error { return tx.AdvanceWork(cl, []byte("s0")) })
		// Worker dies; the lease expires and another worker resumes after the cursor.
		cl2 := x.claim(claimReq("p", 5000))[0]
		var res store.Resolution
		x.must(func(tx store.Tx) error {
			var err error
			res, err = tx.ResolveGroups(store.ResolveRequest{Claim: cl2, Now: 5000, MaxRecipients: 16})
			return err
		})
		equal(t, "resumes after cursor", fmt.Sprintf("%s", res.Groups[0].Sessions), "[s1 s2]")
		wantErr(t, x.tx(func(tx store.Tx) error {
			_, err := tx.ResolveGroups(store.ResolveRequest{Claim: cl, Now: 5000, MaxRecipients: 16})
			return err
		}), store.ErrLeaseLost)
	}},
}
