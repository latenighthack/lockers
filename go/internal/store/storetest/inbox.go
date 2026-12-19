package storetest

import (
	"fmt"
	"testing"

	"github.com/latenighthack/lockers/go/internal/store"
)

func item(s store.SessionID, ev string, seq store.RoomSeq, payload string) store.InboxItem {
	return store.InboxItem{Session: s, Event: store.EventID(ev), Room: room, Seq: seq, Payload: []byte(payload)}
}

func (x h) accept(items []store.InboxItem, now store.UnixMillis) (store.AcceptResult, error) {
	var r store.AcceptResult
	err := x.tx(func(tx store.Tx) error {
		var err error
		r, err = tx.AcceptInboxBatch(items, now)
		return err
	})
	return r, err
}

func (x h) replayAll(s store.SessionID) []string {
	x.t.Helper()
	var out []string
	var after *store.InboxCursor
	for {
		var page store.InboxPage
		x.view(func(tx store.ReadTx) error {
			var err error
			page, err = tx.ReplayInbox(s, after, nil, 64, 0)
			return err
		})
		for _, e := range page.Entries {
			out = append(out, string(e.Event))
		}
		if page.Next == nil {
			return out
		}
		after = page.Next
	}
}

var inboxTests = []test{
	{"accept dedup and identity reuse", func(t *testing.T, open Opener) {
		x := newH(t, open)
		s := x.session("s")
		r, err := x.accept([]store.InboxItem{item(s, "e1", 1, "a"), item(s, "e2", 2, "b"), item(s, "e1", 1, "a")}, 1)
		noErr(t, err)
		equal(t, "accepted", fmt.Sprint(r.Accepted), "[0 1]")
		equal(t, "in-batch duplicate", fmt.Sprint(r.Duplicates), "[2]")
		r, err = x.accept([]store.InboxItem{item(s, "e1", 1, "a"), item(s, "e3", 3, "c")}, 2)
		noErr(t, err)
		equal(t, "retry with same identity is a no-op", fmt.Sprint(r.Duplicates), "[0]")
		equal(t, "new item", fmt.Sprint(r.Accepted), "[1]")
		_, err = x.accept([]store.InboxItem{item(s, "e4", 4, "d"), item(s, "e1", 1, "DIFFERENT")}, 3)
		wantErr(t, err, store.ErrIdentityReuse)
		sameStrings(t, "reuse rejects the whole batch", x.replayAll(s), "e1", "e2", "e3")
		_, err = x.accept([]store.InboxItem{item(s, "x", 1, "a"), item(s, "x", 1, "b")}, 3)
		wantErr(t, err, store.ErrIdentityReuse)
		_, err = x.accept([]store.InboxItem{item(s, "e9", 9, "z"), item(store.SessionID("ghost"), "e9", 9, "z")}, 3)
		wantErr(t, err, store.ErrUnknownSession)
	}},
	{"receipts survive acknowledgement", func(t *testing.T, open Opener) {
		x := newH(t, open)
		s := x.session("s")
		_, err := x.accept([]store.InboxItem{item(s, "e1", 1, "a"), item(s, "e2", 2, "b")}, 1)
		noErr(t, err)
		var n int
		x.must(func(tx store.Tx) error {
			var err error
			n, err = tx.Ack(s, []store.EventID{store.EventID("e1"), store.EventID("unknown")})
			return err
		})
		equal(t, "removed", n, 1)
		sameStrings(t, "after ack", x.replayAll(s), "e2")
		r, err := x.accept([]store.InboxItem{item(s, "e1", 1, "a")}, 2)
		noErr(t, err)
		equal(t, "redelivery after ack is a duplicate", fmt.Sprint(r.Duplicates), "[0]")
		sameStrings(t, "not resurrected", x.replayAll(s), "e2")
		_, err = x.accept([]store.InboxItem{item(s, "e1", 1, "other")}, 2)
		wantErr(t, err, store.ErrIdentityReuse)
		x.view(func(tx store.ReadTx) error {
			rc, err := tx.GetInboxReceipt(s, store.EventID("e1"))
			noErr(t, err)
			if rc == nil || rc.ExpiresAt != 1+store.UnixMillis(store.DefaultLimits().ReceiptRetention) {
				t.Fatalf("receipt %+v", rc)
			}
			return nil
		})
		x.must(func(tx store.Tx) error {
			_, err := tx.Ack(s, make([]store.EventID, 257))
			wantErr(t, err, store.ErrInvalid)
			return nil
		})
	}},
	{"revoked recipients are skipped", func(t *testing.T, open Opener) {
		x := newH(t, open)
		a, b := x.session("a"), x.session("b")
		x.must(func(tx store.Tx) error { return tx.DestroySession(b, 1) })
		r, err := x.accept([]store.InboxItem{item(a, "e1", 1, "p"), item(b, "e1", 1, "p")}, 2)
		noErr(t, err)
		equal(t, "accepted", fmt.Sprint(r.Accepted), "[0]")
		equal(t, "skipped", fmt.Sprint(r.Skipped), "[1]")
	}},
	{"replay order and paging bounds", func(t *testing.T, open Opener) {
		x := newH(t, open)
		s := x.session("s")
		other := store.RoomID("room-2")
		_, err := x.accept([]store.InboxItem{
			item(s, "c", 3, "p"), item(s, "a", 1, "p"), {Session: s, Event: store.EventID("b0"), Room: other, Seq: 1, Payload: []byte("p")},
			{Session: s, Event: store.EventID("bc"), Seq: 0, Payload: []byte("broadcast")}, item(s, "b", 2, "p"),
		}, 1)
		noErr(t, err)
		sameStrings(t, "order by (seq, event)", x.replayAll(s), "bc", "a", "b0", "b", "c")
		x.view(func(tx store.ReadTx) error {
			for _, limit := range []int{0, 65} {
				_, err := tx.ReplayInbox(s, nil, nil, limit, 0)
				wantErr(t, err, store.ErrInvalid)
			}
			page, err := tx.ReplayInbox(s, nil, nil, 2, 0)
			noErr(t, err)
			equal(t, "page size", len(page.Entries), 2)
			if page.Next == nil || string(page.Next.Event) != "a" {
				t.Fatalf("next %+v", page.Next)
			}
			page, err = tx.ReplayInbox(s, nil, nil, 64, int64(2*(len("p")+16)))
			noErr(t, err)
			equal(t, "byte bounded", len(page.Entries), 1) // "broadcast" is 25 bytes, next would exceed
			hw, err := tx.InboxHighWater(s)
			noErr(t, err)
			equal(t, "high water", string(hw.Event), "c")
			through := &store.InboxCursor{Seq: 1, Event: store.EventID("b0")}
			page, err = tx.ReplayInbox(s, nil, through, 64, 0)
			noErr(t, err)
			equal(t, "through bound", len(page.Entries), 3)
			if page.Next != nil {
				t.Fatal("bounded range should be complete")
			}
			return nil
		})
		big := x.session("big")
		_, err = x.accept([]store.InboxItem{{Session: big, Event: store.EventID("e"), Payload: make([]byte, 100)}}, 1)
		noErr(t, err)
		x.view(func(tx store.ReadTx) error {
			_, err := tx.ReplayInbox(big, nil, nil, 64, 50)
			wantErr(t, err, store.ErrQuota)
			return nil
		})
	}},
	{"inbox quotas", func(t *testing.T, open Opener) {
		cfg := store.DefaultConfig()
		cfg.Limits.MaxInboxEventsPerSess = 2
		cfg.Limits.MaxInboxBytesPerSess = 1000
		x := newHCfg(t, open, cfg)
		s := x.session("s")
		_, err := x.accept([]store.InboxItem{item(s, "e1", 1, "a"), item(s, "e2", 2, "b")}, 1)
		noErr(t, err)
		_, err = x.accept([]store.InboxItem{item(s, "e3", 3, "c")}, 1)
		wantErr(t, err, store.ErrQuota)
		x.must(func(tx store.Tx) error { _, err := tx.Ack(s, []store.EventID{store.EventID("e1")}); return err })
		_, err = x.accept([]store.InboxItem{item(s, "e3", 3, "c")}, 1)
		noErr(t, err)
		t2 := x.session("t")
		_, err = x.accept([]store.InboxItem{{Session: t2, Event: store.EventID("big"), Payload: make([]byte, 2000)}}, 1)
		wantErr(t, err, store.ErrQuota)
		_, err = x.accept(make([]store.InboxItem, store.MaxBatchItems+1), 1)
		wantErr(t, err, store.ErrInvalid)
	}},
}

var miscTests = []test{
	{"view is read-only", func(t *testing.T, open Opener) {
		x := newH(t, open)
		err := x.s.View(t.Context(), func(r store.ReadTx) error {
			tx, ok := r.(store.Tx)
			if !ok {
				return nil
			}
			_, err := tx.CommitBatch(store.CommitBatch{Room: room, Now: 1})
			if err == nil {
				t.Fatal("write succeeded in a read-only view")
			}
			return nil
		})
		noErr(t, err)
	}},
	{"gateway directory", func(t *testing.T, open Opener) {
		x := newH(t, open)
		s := x.session("s")
		x.must(func(tx store.Tx) error {
			return tx.PutGateway(store.GatewayEntry{Session: s, Node: "n1", Addr: "n1:1", Attachment: "att1", ExpiresAt: 100})
		})
		x.must(func(tx store.Tx) error { return tx.DeleteGateway(s, "n1", "other-attachment") })
		x.view(func(tx store.ReadTx) error {
			g, _ := tx.LookupGateway(s, 50)
			if g == nil || g.Node != "n1" {
				t.Fatalf("gateway %+v", g)
			}
			g, _ = tx.LookupGateway(s, 100)
			if g != nil {
				t.Fatal("expired gateway visible")
			}
			return nil
		})
		var renewed []store.SessionID
		x.must(func(tx store.Tx) error { var err error; renewed, err = tx.RenewGateways("n1", 99, 100); return err })
		equal(t, "renewed", len(renewed), 1)
		x.must(func(tx store.Tx) error { return tx.DeleteGateway(s, "n1", "att1") })
		x.view(func(tx store.ReadTx) error {
			g, _ := tx.LookupGateway(s, 100)
			if g != nil {
				t.Fatal("deleted gateway visible")
			}
			return nil
		})
	}},
	{"push credential revisions", func(t *testing.T, open Opener) {
		x := newH(t, open)
		s := x.session("s")
		apply := func(backend int32, reg []byte, rev int64) bool {
			var ok bool
			x.must(func(tx store.Tx) error {
				var err error
				ok, err = tx.ApplyPushCredential(s, backend, reg, rev)
				return err
			})
			return ok
		}
		equal(t, "register", apply(1, []byte("t1"), 2), true)
		equal(t, "same revision same payload", apply(1, []byte("t1"), 2), true)
		equal(t, "same revision different payload", apply(1, []byte("t2"), 2), false)
		equal(t, "older revision", apply(1, []byte("t0"), 1), false)
		equal(t, "legacy revision behind revisioned", apply(1, []byte("t0"), 0), false)
		equal(t, "bad backend", apply(9, []byte("t0"), 5), false)
		equal(t, "unregister", apply(1, nil, 3), true)
		equal(t, "delayed register rejected", apply(1, []byte("t1"), 2), false)
		equal(t, "re-register", apply(1, []byte("t4"), 4), true)
		var ok bool
		x.must(func(tx store.Tx) error {
			var err error
			ok, err = tx.InvalidatePushCredential(s, 1, []byte("t4"))
			return err
		})
		equal(t, "invalidated", ok, true)
		equal(t, "invalidated revision cannot be confirmed", apply(1, []byte("t4"), 4), false)
		x.view(func(tx store.ReadTx) error {
			regs, _ := tx.GetPushRegistrations(s)
			equal(t, "registrations", len(regs), 0)
			return nil
		})
	}},
	{"snapshot leases", func(t *testing.T, open Opener) {
		cfg := store.DefaultConfig()
		cfg.Limits.MaxSnapshotLeasesRoom = 1
		x := newHCfg(t, open, cfg)
		tok, bind := digest("token"), digest("binding")
		lease := store.SnapshotLease{Token: tok, Binding: bind, Room: room, Expiry: 100, Pages: [][]byte{[]byte("p1"), []byte("p2")}}
		x.must(func(tx store.Tx) error { return tx.PutSnapshot(lease, 1) })
		x.view(func(tx store.ReadTx) error {
			p, err := tx.GetSnapshotPage(tok, 2, bind, 50)
			noErr(t, err)
			equal(t, "page", string(p), "p2")
			_, err = tx.GetSnapshotPage(tok, 1, digest("foreign"), 50)
			wantErr(t, err, store.ErrInvalid)
			_, err = tx.GetSnapshotPage(tok, 3, bind, 50)
			wantErr(t, err, store.ErrNotFound)
			_, err = tx.GetSnapshotPage(tok, 1, bind, 100)
			wantErr(t, err, store.ErrNotFound)
			return nil
		})
		second := lease
		second.Token = digest("token2")
		wantErr(t, x.tx(func(tx store.Tx) error { return tx.PutSnapshot(second, 2) }), store.ErrQuota)
		second.Expiry = 300
		x.must(func(tx store.Tx) error { return tx.PutSnapshot(second, 150) }) // the expired lease no longer counts
	}},
	{"retention of receipts and outcomes", func(t *testing.T, open Opener) {
		cfg := store.DefaultConfig()
		cfg.Limits.ReceiptRetention = 100
		cfg.Limits.OutcomeRetention = 200
		x := newHCfg(t, open, cfg)
		s := x.session("s")
		_, err := x.accept([]store.InboxItem{item(s, "e1", 1, "a")}, 10)
		noErr(t, err)
		x.mustCommit(store.CommitBatch{Room: room, Op: op("w"), RequestDigest: digest("w"), Now: 20})
		x.must(func(tx store.Tx) error {
			at, ok, err := tx.NextExpiry()
			equal(t, "next expiry", at, store.UnixMillis(110))
			equal(t, "has expiry", ok, true)
			if err != nil {
				return err
			}
			n, err := tx.PruneExpired(109, 100)
			equal(t, "nothing expired yet", n, 0)
			if err != nil {
				return err
			}
			n, err = tx.PruneExpired(220, 100)
			equal(t, "both expired", n, 2)
			return err
		})
		x.view(func(tx store.ReadTx) error {
			_, ok, _ := tx.NextExpiry()
			equal(t, "idle store has no expiry", ok, false)
			return nil
		})
	}},
	{"pruning is bounded, set-based and releases receipt quotas", func(t *testing.T, open Opener) {
		cfg := store.DefaultConfig()
		cfg.Limits.ReceiptRetention = 100
		cfg.Limits.MaxInboxReceiptsPerSess = 200
		cfg.Limits.MaxInboxReceipts = 400
		x := newHCfg(t, open, cfg)
		a, b := x.session("a"), x.session("b")
		var items []store.InboxItem
		var acks []store.EventID
		for i := range 150 {
			ev := fmt.Sprintf("e%03d", i)
			items = append(items, item(a, ev, store.RoomSeq(i+1), "p"), item(b, ev, store.RoomSeq(i+1), "p"))
			acks = append(acks, store.EventID(ev))
		}
		_, err := x.accept(items, 10)
		noErr(t, err)
		x.must(func(tx store.Tx) error {
			for _, s := range []store.SessionID{a, b} {
				for start := 0; start < len(acks); start += 100 {
					if _, err := tx.Ack(s, acks[start:min(start+100, len(acks))]); err != nil {
						return err
					}
				}
			}
			return nil
		})
		stats, counted := x.s.(store.StatsProvider)
		var before uint64
		if counted {
			before = stats.Stats().Statements
		}
		var first, second int
		x.must(func(tx store.Tx) error {
			var err error
			if first, err = tx.PruneExpired(500, 250); err != nil {
				return err
			}
			second, err = tx.PruneExpired(500, 250)
			return err
		})
		equal(t, "first page is full", first, 250)
		equal(t, "second page is the rest", second, 50)
		if counted {
			// Row-at-a-time pruning would cost several statements per row.
			if d := stats.Stats().Statements - before; d > 40 {
				t.Fatalf("pruning 300 receipts took %d statements; want a bounded, set-based prune", d)
			}
		}
		// The receipts' per-session and global charges were released: a
		// second full set fits under the same caps.
		var again []store.InboxItem
		for i := range 150 {
			ev := fmt.Sprintf("f%03d", i)
			again = append(again, item(a, ev, store.RoomSeq(i+1), "p"), item(b, ev, store.RoomSeq(i+1), "p"))
		}
		_, err = x.accept(again, 600)
		noErr(t, err)
	}},
	{"returned bytes are copies", func(t *testing.T, open Opener) {
		x := newH(t, open)
		val := []byte("value")
		x.mustCommit(store.CommitBatch{Room: room, Writes: []store.LockerWrite{{Key: key("a"), Value: val}}, Now: 1})
		val[0] = 'X'
		l := x.locker(room, key("a"))
		equal(t, "input copied", string(l.Value), "value")
		l.Value[0] = 'Y'
		equal(t, "output copied", string(x.locker(room, key("a")).Value), "value")
	}},
}
