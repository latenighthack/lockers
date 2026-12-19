package storetest

import (
	"bytes"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/latenighthack/lockers/go/internal/store"
)

var room = store.RoomID("room-1")

var sessionTests = []test{
	{"admission and limits", func(t *testing.T, open Opener) {
		cfg := store.DefaultConfig()
		cfg.Limits.MaxSessions = 2
		cfg.Limits.MaxReservedSessionIDs = 3
		x := newHCfg(t, open, cfg)
		admit := func(id string) store.Admission {
			var a store.Admission
			x.must(func(tx store.Tx) error {
				var err error
				a, err = tx.AdmitSession(store.Session{ID: store.SessionID(id)})
				return err
			})
			return a
		}
		equal(t, "first", admit("a"), store.AdmissionCreated)
		equal(t, "again", admit("a"), store.AdmissionExists)
		equal(t, "second", admit("b"), store.AdmissionCreated)
		equal(t, "over live cap", admit("c"), store.AdmissionExhausted)
		x.must(func(tx store.Tx) error { return tx.DestroySession(store.SessionID("b"), 1) })
		equal(t, "revoked id never reused", admit("b"), store.AdmissionExists)
		// live 1 + revoked 1 = 2 < 3
		equal(t, "after destroy", admit("c"), store.AdmissionCreated)
		equal(t, "namespace", admit("d"), store.AdmissionNamespaceExhausted)
		err := x.tx(func(tx store.Tx) error { _, err := tx.AdmitSession(store.Session{}); return err })
		wantErr(t, err, store.ErrInvalid)
	}},
	{"rotate is compare and set", func(t *testing.T, open Opener) {
		x := newH(t, open)
		sid := x.session("s")
		cur := store.Session{ID: sid, NextKeyMaterial: []byte("nk-s"), AuthorizedPublicKey: []byte("pk-s")}
		next := store.Session{ID: sid, NextKeyMaterial: []byte("nk-2"), AuthorizedPublicKey: []byte("pk-2")}
		var ok1, ok2 bool
		x.must(func(tx store.Tx) error {
			var err error
			if ok1, err = tx.RotateSession(cur, next); err != nil {
				return err
			}
			ok2, err = tx.RotateSession(cur, next)
			return err
		})
		equal(t, "first rotate", ok1, true)
		equal(t, "stale rotate", ok2, false)
		x.view(func(tx store.ReadTx) error {
			s, err := tx.GetSession(sid)
			if err != nil {
				return err
			}
			equal(t, "key", string(s.AuthorizedPublicKey), "pk-2")
			return nil
		})
	}},
	{"destroy erases authority and reserves identity", func(t *testing.T, open Opener) {
		x := newH(t, open)
		sid := x.session("s")
		x.subscribe(sid, room)
		x.must(func(tx store.Tx) error {
			_, err := tx.AcceptInboxBatch([]store.InboxItem{{Session: sid, Event: store.EventID("e"), Room: room, Seq: 1, Payload: []byte("p")}}, 1)
			if err != nil {
				return err
			}
			if _, err := tx.ApplyPushCredential(sid, 1, []byte("token"), 1); err != nil {
				return err
			}
			if _, err := tx.EnqueueWork(store.WorkSpec{Kind: store.KindPush, ID: store.WorkID("p1"), Session: sid, Payload: []byte("x")}, 1); err != nil {
				return err
			}
			return tx.PutGateway(store.GatewayEntry{Session: sid, Node: "n1", Addr: "a:1", ExpiresAt: 100})
		})
		x.must(func(tx store.Tx) error { return tx.DestroySession(sid, 2) })
		x.view(func(tx store.ReadTx) error {
			s, _ := tx.GetSession(sid)
			if s != nil {
				t.Fatal("session row survived destroy")
			}
			rev, _ := tx.IsRevoked(sid)
			equal(t, "revoked", rev, true)
			key, _ := tx.RevokedKey(sid)
			equal(t, "revoked key", string(key), "pk-s")
			subs, _ := tx.ListSubscriptions(sid)
			equal(t, "subscriptions", len(subs), 0)
			page, err := tx.ReplayInbox(sid, nil, nil, 64, 0)
			noErr(t, err)
			equal(t, "inbox", len(page.Entries), 0)
			regs, _ := tx.GetPushRegistrations(sid)
			equal(t, "push registrations", len(regs), 0)
			w, _ := tx.GetWork(store.KindPush, store.WorkID("p1"))
			if w != nil {
				t.Fatal("session push work survived destroy")
			}
			g, _ := tx.LookupGateway(sid, 3)
			if g != nil {
				t.Fatal("gateway survived destroy")
			}
			return nil
		})
		err := x.tx(func(tx store.Tx) error {
			_, err := tx.ApplyIntent(store.SubscriptionIntent{Session: sid, Room: room, Subscribed: true}, 3)
			return err
		})
		wantErr(t, err, store.ErrRevoked)
	}},
	{"proof replay", func(t *testing.T, open Opener) {
		x := newH(t, open)
		sid := x.session("s")
		p := store.ProofUse{Identity: digest("proof"), Session: sid, ExpiresAt: 100}
		x.must(func(tx store.Tx) error { return tx.ConsumeProof(p, 10) })
		wantErr(t, x.tx(func(tx store.Tx) error { return tx.ConsumeProof(p, 50) }), store.ErrProofReplayed)
		p.ExpiresAt = 300
		x.must(func(tx store.Tx) error { return tx.ConsumeProof(p, 100) })
	}},
	{"expired unpruned proofs do not count against the global quota", func(t *testing.T, open Opener) {
		cfg := store.DefaultConfig()
		cfg.Limits.MaxProofs = 2
		x := newHCfg(t, open, cfg)
		a, b := x.session("a"), x.session("b")
		x.must(func(tx store.Tx) error {
			return tx.ConsumeProof(store.ProofUse{Identity: digest("p1"), Session: a, ExpiresAt: 100}, 10)
		})
		x.must(func(tx store.Tx) error {
			return tx.ConsumeProof(store.ProofUse{Identity: digest("p2"), Session: b, ExpiresAt: 100}, 10)
		})
		wantErr(t, x.tx(func(tx store.Tx) error {
			return tx.ConsumeProof(store.ProofUse{Identity: digest("p3"), Session: a, ExpiresAt: 100}, 20)
		}), store.ErrQuota)
		// Both proofs have expired but nothing pruned them: admission must
		// not be refused by them, and the quota still holds afterwards.
		x.must(func(tx store.Tx) error {
			return tx.ConsumeProof(store.ProofUse{Identity: digest("p3"), Session: a, ExpiresAt: 400}, 150)
		})
		x.must(func(tx store.Tx) error {
			return tx.ConsumeProof(store.ProofUse{Identity: digest("p4"), Session: b, ExpiresAt: 400}, 150)
		})
		wantErr(t, x.tx(func(tx store.Tx) error {
			return tx.ConsumeProof(store.ProofUse{Identity: digest("p5"), Session: b, ExpiresAt: 400}, 160)
		}), store.ErrQuota)
	}},
}

var writeTests = []test{
	{"create update delete and resurrect", func(t *testing.T, open Opener) {
		x := newH(t, open)
		k := key("a")
		r := x.mustCommit(store.CommitBatch{Room: room, Writes: []store.LockerWrite{write(k, 0, "v1")}, Events: []store.EventSpec{event("e1")}, Now: 1})
		equal(t, "v1 version", r.Versions[0], store.Version(1))
		equal(t, "seq", r.Seqs[0], store.RoomSeq(1))
		r = x.mustCommit(store.CommitBatch{Room: room, Writes: []store.LockerWrite{write(k, 1, "v2")}, Events: []store.EventSpec{event("e2"), event("e3")}, Now: 2})
		equal(t, "v2 version", r.Versions[0], store.Version(2))
		equal(t, "room seq advances per event, not per version", r.RoomSeq, store.RoomSeq(3))
		r = x.mustCommit(store.CommitBatch{Room: room, Writes: []store.LockerWrite{{Key: k, ExpectedVersion: 2, Delete: true}}, Now: 3})
		equal(t, "tombstone version", r.Versions[0], store.Version(3))
		l := x.locker(room, k)
		if l == nil || !l.Deleted || len(l.Value) != 0 || l.Version != 3 {
			t.Fatalf("tombstone row = %+v", l)
		}
		_, err := x.commit(store.CommitBatch{Room: room, Writes: []store.LockerWrite{write(k, 0, "again")}, Now: 4})
		var ce *store.ConflictError
		if !errors.As(err, &ce) || ce.Current != 3 || ce.Kind != store.ConflictLocker {
			t.Fatalf("create over tombstone: %v", err)
		}
		r = x.mustCommit(store.CommitBatch{Room: room, Writes: []store.LockerWrite{write(k, 3, "v4")}, Now: 5})
		equal(t, "resurrected version", r.Versions[0], store.Version(4))
		l = x.locker(room, k)
		equal(t, "resurrected", l.Deleted, false)
		equal(t, "value", string(l.Value), "v4")
	}},
	{"keyspaces are distinct identities", func(t *testing.T, open Opener) {
		x := newH(t, open)
		a := store.LockerKey{Keyspace: 0, ID: store.LockerID("x")}
		b := store.LockerKey{Keyspace: -7, ID: store.LockerID("x")}
		x.mustCommit(store.CommitBatch{Room: room, Writes: []store.LockerWrite{write(a, 0, "a"), write(b, 0, "b")}, Now: 1})
		var page []store.Locker
		x.view(func(tx store.ReadTx) error {
			var err error
			page, _, err = tx.ListLockers(store.SystemActor, room, nil, nil, 10)
			return err
		})
		equal(t, "count", len(page), 2)
		equal(t, "keyspace order", page[0].Key.Keyspace, int64(-7))
		ks := int64(0)
		x.view(func(tx store.ReadTx) error {
			var err error
			page, _, err = tx.ListLockers(store.SystemActor, room, &ks, nil, 10)
			return err
		})
		equal(t, "filtered", len(page), 1)
	}},
	{"list lockers paging", func(t *testing.T, open Opener) {
		x := newH(t, open)
		var ws []store.LockerWrite
		for _, id := range []string{"e", "a", "d", "b", "c"} {
			ws = append(ws, write(key(id), 0, id))
		}
		x.mustCommit(store.CommitBatch{Room: room, Writes: ws, Now: 1})
		var got []string
		var after *store.LockerKey
		for {
			var page []store.Locker
			var next *store.LockerKey
			x.view(func(tx store.ReadTx) error {
				var err error
				page, next, err = tx.ListLockers(store.SystemActor, room, nil, after, 2)
				return err
			})
			for _, l := range page {
				got = append(got, string(l.Key.ID))
			}
			if next == nil {
				break
			}
			after = next
		}
		sameStrings(t, "paged order", got, "a", "b", "c", "d", "e")
		x.view(func(tx store.ReadTx) error {
			_, _, err := tx.ListLockers(store.SystemActor, room, nil, nil, 0)
			wantErr(t, err, store.ErrInvalid)
			return nil
		})
	}},
	{"atomic batch failure", func(t *testing.T, open Opener) {
		x := newH(t, open)
		x.mustCommit(store.CommitBatch{Room: room, Writes: []store.LockerWrite{write(key("c"), 0, "c1")}, Now: 1})
		_, err := x.commit(store.CommitBatch{Room: room, Op: op("bad"), RequestDigest: digest("bad"), Outcome: []byte("o"),
			Writes: []store.LockerWrite{write(key("a"), 0, "a"), write(key("b"), 0, "b"), write(key("c"), 0, "stale")},
			Events: []store.EventSpec{event("ea"), event("eb"), event("ec")}, Now: 2})
		var ce *store.ConflictError
		if !errors.As(err, &ce) || ce.Index != 2 || ce.Current != 1 {
			t.Fatalf("want conflict on index 2, got %v", err)
		}
		if x.locker(room, key("a")) != nil || x.locker(room, key("b")) != nil {
			t.Fatal("partial batch applied")
		}
		equal(t, "room seq unchanged", x.roomSeq(room), store.RoomSeq(0))
		if x.work(store.KindDelivery, []byte("ea")) != nil {
			t.Fatal("delivery work of failed batch persisted")
		}
		x.view(func(tx store.ReadTx) error {
			o, _ := tx.GetWriteOutcome(room, op("bad"))
			if o != nil {
				t.Fatal("outcome of failed batch persisted")
			}
			return nil
		})
		// The op identity is not consumed by a rejected batch.
		r := x.mustCommit(store.CommitBatch{Room: room, Op: op("bad"), RequestDigest: digest("fixed"), Outcome: []byte("ok"),
			Writes: []store.LockerWrite{write(key("c"), 1, "c2")}, Now: 3})
		equal(t, "retry applied", r.Replayed, false)
	}},
	{"failed op leaves tx usable; failed callback rolls back all", func(t *testing.T, open Opener) {
		x := newH(t, open)
		x.must(func(tx store.Tx) error {
			if _, err := tx.CommitBatch(store.CommitBatch{Room: room, Writes: []store.LockerWrite{write(key("a"), 0, "a")}, Now: 1}); err != nil {
				return err
			}
			_, err := tx.CommitBatch(store.CommitBatch{Room: room, Writes: []store.LockerWrite{write(key("b"), 0, "b"), write(key("a"), 0, "dup")}, Now: 1})
			wantErr(t, err, store.ErrVersionConflict)
			_, err = tx.CommitBatch(store.CommitBatch{Room: room, Writes: []store.LockerWrite{write(key("c"), 0, "c")}, Now: 1})
			return err
		})
		if x.locker(room, key("a")) == nil || x.locker(room, key("c")) == nil || x.locker(room, key("b")) != nil {
			t.Fatal("op-level atomicity violated")
		}
		x.mustCommit(store.CommitBatch{Room: room, Events: []store.EventSpec{event("taken")}, Now: 1})
		x.must(func(tx store.Tx) error {
			// Fails after the first event's delivery work was staged.
			_, err := tx.CommitBatch(store.CommitBatch{Room: room, Writes: []store.LockerWrite{write(key("e"), 0, "e")},
				Events: []store.EventSpec{event("fresh"), event("taken")}, Now: 1})
			wantErr(t, err, store.ErrIdentityReuse)
			return nil
		})
		if x.work(store.KindDelivery, []byte("fresh")) != nil || x.locker(room, key("e")) != nil {
			t.Fatal("failed operation left partial effects in a committed transaction")
		}
		equal(t, "room seq", x.roomSeq(room), store.RoomSeq(1))
		boom := errors.New("boom")
		err := x.tx(func(tx store.Tx) error {
			if _, err := tx.CommitBatch(store.CommitBatch{Room: room, Writes: []store.LockerWrite{write(key("d"), 0, "d")}, Events: []store.EventSpec{event("ed")}, Now: 2}); err != nil {
				return err
			}
			return boom
		})
		wantErr(t, err, boom)
		if x.locker(room, key("d")) != nil || x.work(store.KindDelivery, []byte("ed")) != nil {
			t.Fatal("rolled back transaction left data")
		}
		var leaked store.Tx
		x.must(func(tx store.Tx) error { leaked = tx; return nil })
		_, err = leaked.RoomSeq(room)
		wantErr(t, err, store.ErrTxDone)
	}},
	{"concurrent compare and set", func(t *testing.T, open Opener) {
		x := newH(t, open)
		k := key("hot")
		const workers, rounds = 16, 20
		var wins atomic.Int64
		var wg sync.WaitGroup
		for w := range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range rounds {
					cur := x.locker(room, k)
					var v store.Version
					if cur != nil {
						v = cur.Version
					}
					_, err := x.commit(store.CommitBatch{Room: room, Writes: []store.LockerWrite{write(k, v, "w")},
						Events: []store.EventSpec{{ID: store.EventID([]byte{byte(w), byte(i), 'e'}), Payload: []byte("p")}}, Now: 1})
					switch {
					case err == nil:
						wins.Add(1)
					case errors.Is(err, store.ErrVersionConflict):
					default:
						t.Errorf("unexpected error: %v", err)
					}
				}
			}()
		}
		wg.Wait()
		l := x.locker(room, k)
		if l == nil || int64(l.Version) != wins.Load() {
			t.Fatalf("lost update: version %v, wins %d", l, wins.Load())
		}
		equal(t, "one event per win", int64(x.roomSeq(room)), wins.Load())
		if wins.Load() == 0 {
			t.Fatal("no writer won")
		}
	}},
	{"idempotent replay by operation identity", func(t *testing.T, open Opener) {
		x := newH(t, open)
		b := store.CommitBatch{Room: room, Op: op("w1"), RequestDigest: digest("req"), Outcome: []byte("outcome-1"),
			Writes: []store.LockerWrite{write(key("a"), 0, "a")}, Events: []store.EventSpec{event("e1")}, Now: 1}
		first := x.mustCommit(b)
		equal(t, "first", first.Replayed, false)
		again := x.mustCommit(b)
		equal(t, "replayed", again.Replayed, true)
		equal(t, "stored outcome", string(again.Outcome), "outcome-1")
		equal(t, "no second effect", x.locker(room, key("a")).Version, store.Version(1))
		equal(t, "no second event", x.roomSeq(room), store.RoomSeq(1))
		b.RequestDigest = digest("other")
		_, err := x.commit(b)
		wantErr(t, err, store.ErrIdentityReuse)
		x.view(func(tx store.ReadTx) error {
			o, err := tx.GetWriteOutcome(room, op("w1"))
			noErr(t, err)
			if o == nil || !bytes.Equal(o.Digest, digest("req")) || o.RoomSeq != 1 {
				t.Fatalf("outcome %+v", o)
			}
			return nil
		})
		// Same op id in another room is a different identity.
		b.Room = store.RoomID("room-2")
		b.Events = []store.EventSpec{event("e1-room2")} // event ids are global identities
		r := x.mustCommit(b)
		equal(t, "other room", r.Replayed, false)
	}},
	{"crash after commit reconciles by operation identity", func(t *testing.T, open Opener) {
		x := newH(t, open)
		fi := x.s.(store.FaultInjector)
		b := store.CommitBatch{Room: room, Op: op("crash"), RequestDigest: digest("req"), Outcome: []byte("done"),
			Writes: []store.LockerWrite{write(key("a"), 0, "a")}, Events: []store.EventSpec{event("e1")}, Now: 1}
		fi.InjectCommitFault(true)
		_, err := x.commit(b)
		wantErr(t, err, store.ErrCommitUncertain)
		x.view(func(tx store.ReadTx) error {
			o, err := tx.GetWriteOutcome(room, op("crash"))
			noErr(t, err)
			if o == nil || string(o.Outcome) != "done" {
				t.Fatalf("committed outcome not found: %+v", o)
			}
			return nil
		})
		r := x.mustCommit(b)
		equal(t, "retry replays", r.Replayed, true)
		equal(t, "applied once", x.roomSeq(room), store.RoomSeq(1))
		if x.work(store.KindDelivery, []byte("e1")) == nil {
			t.Fatal("delivery intent lost with uncertain commit")
		}

		b2 := store.CommitBatch{Room: room, Op: op("lost"), RequestDigest: digest("req2"), Outcome: []byte("done2"),
			Writes: []store.LockerWrite{write(key("b"), 0, "b")}, Events: []store.EventSpec{event("e2")}, Now: 2}
		fi.InjectCommitFault(false)
		_, err = x.commit(b2)
		wantErr(t, err, store.ErrCommitUncertain)
		x.view(func(tx store.ReadTx) error {
			o, _ := tx.GetWriteOutcome(room, op("lost"))
			if o != nil {
				t.Fatal("rolled back commit left an outcome")
			}
			return nil
		})
		r = x.mustCommit(b2)
		equal(t, "retry applies", r.Replayed, false)
		equal(t, "applied once", x.roomSeq(room), store.RoomSeq(2))
	}},
	{"locker and outbox quotas", func(t *testing.T, open Opener) {
		cfg := store.DefaultConfig()
		cfg.Limits.MaxLockersPerRoom = 2
		cfg.Limits.MaxRetainedWorkPerLane = 3
		x := newHCfg(t, open, cfg)
		x.mustCommit(store.CommitBatch{Room: room, Writes: []store.LockerWrite{write(key("a"), 0, "a"), write(key("b"), 0, "b")}, Now: 1})
		_, err := x.commit(store.CommitBatch{Room: room, Writes: []store.LockerWrite{write(key("c"), 0, "c")}, Now: 1})
		wantErr(t, err, store.ErrQuota)
		// Updating and deleting existing lockers never needs new capacity.
		x.mustCommit(store.CommitBatch{Room: room, Writes: []store.LockerWrite{write(key("a"), 1, "a2"), {Key: key("b"), ExpectedVersion: 1, Delete: true}}, Now: 1})
		x.mustCommit(store.CommitBatch{Room: room, Events: []store.EventSpec{event("1"), event("2"), event("3")}, Now: 1})
		_, err = x.commit(store.CommitBatch{Room: room, Events: []store.EventSpec{event("4")}, Now: 1})
		wantErr(t, err, store.ErrQuota)
		equal(t, "quota failure is atomic", x.roomSeq(room), store.RoomSeq(3))
	}},
	{"event identity reuse", func(t *testing.T, open Opener) {
		x := newH(t, open)
		x.mustCommit(store.CommitBatch{Room: room, Events: []store.EventSpec{event("e")}, Now: 1})
		_, err := x.commit(store.CommitBatch{Room: room, Events: []store.EventSpec{event("e")}, Now: 1})
		wantErr(t, err, store.ErrIdentityReuse)
		_, err = x.commit(store.CommitBatch{Room: room, Events: []store.EventSpec{event("x"), event("x")}, Now: 1})
		wantErr(t, err, store.ErrInvalid)
	}},
	{"batch validation", func(t *testing.T, open Opener) {
		x := newH(t, open)
		for name, b := range map[string]store.CommitBatch{
			"no room":        {Now: 1},
			"short op":       {Room: room, Op: store.OpID("short"), RequestDigest: digest("d")},
			"missing digest": {Room: room, Op: op("x")},
			"dup locker":     {Room: room, Writes: []store.LockerWrite{write(key("a"), 0, ""), write(key("a"), 0, "")}},
			"negative ver":   {Room: room, Writes: []store.LockerWrite{write(key("a"), -1, "")}},
			"empty locker":   {Room: room, Writes: []store.LockerWrite{write(key(""), 0, "")}},
		} {
			_, err := x.commit(b)
			if !errors.Is(err, store.ErrInvalid) {
				t.Errorf("%s: got %v, want ErrInvalid", name, err)
			}
		}
	}},
	{"replace write outcome", func(t *testing.T, open Opener) {
		x := newH(t, open)
		x.mustCommit(store.CommitBatch{Room: room, Op: op("a"), RequestDigest: digest("a"), Outcome: []byte("pending"), Now: 1})
		x.must(func(tx store.Tx) error {
			return tx.ReplaceWriteOutcome(room, op("a"), store.Fence{}, []byte("applied"), 2)
		})
		r := x.mustCommit(store.CommitBatch{Room: room, Op: op("a"), RequestDigest: digest("a"), Now: 3})
		equal(t, "replay sees replaced outcome", string(r.Outcome), "applied")
		wantErr(t, x.tx(func(tx store.Tx) error {
			return tx.ReplaceWriteOutcome(room, op("missing"), store.Fence{}, nil, 2)
		}), store.ErrNotFound)
	}},
}

var fenceTests = []test{
	{"claim renew release and epochs", func(t *testing.T, open Opener) {
		x := newH(t, open)
		var o store.Owner
		claim := func(node string, now store.UnixMillis) store.Owner {
			x.must(func(tx store.Tx) error {
				var err error
				o, err = tx.ClaimPartition("p1", node, node+":1", now, 100)
				return err
			})
			return o
		}
		equal(t, "fresh", claim("A", 0).Epoch, store.Epoch(1))
		got := claim("B", 50)
		equal(t, "valid owner kept", got.Node, "A")
		equal(t, "epoch unchanged", got.Epoch, store.Epoch(1))
		equal(t, "self renew keeps epoch", claim("A", 60).Epoch, store.Epoch(1))
		var renewed []string
		x.must(func(tx store.Tx) error {
			var err error
			renewed, err = tx.RenewPartitions("A", 100, 100)
			return err
		})
		sameStrings(t, "renewed", renewed, "p1")
		got = claim("B", 200)
		equal(t, "steal after expiry", got.Node, "B")
		equal(t, "epoch bumps on handoff", got.Epoch, store.Epoch(2))
		x.must(func(tx store.Tx) error {
			var err error
			renewed, err = tx.RenewPartitions("A", 210, 100)
			return err
		})
		sameStrings(t, "stolen not renewed", renewed)
		x.must(func(tx store.Tx) error { return tx.ReleasePartition("p1", "A") })
		equal(t, "release by non-owner is no-op", claim("A", 220).Node, "B")
		x.must(func(tx store.Tx) error { return tx.ReleasePartition("p1", "B") })
		got = claim("B", 230)
		equal(t, "reclaim after release bumps epoch", got.Epoch, store.Epoch(3))
	}},
	{"fence rejected after handoff", func(t *testing.T, open Opener) {
		cfg := store.DefaultConfig()
		cfg.AllowUnfenced = false
		x := newHCfg(t, open, cfg)
		var a store.Owner
		x.must(func(tx store.Tx) error {
			var err error
			a, err = tx.ClaimPartition("p", "A", "a:1", 0, 100)
			return err
		})
		fenceA := store.Fence{Partition: "p", Node: "A", Epoch: a.Epoch}
		x.mustCommit(store.CommitBatch{Room: room, Partition: "p", Fence: fenceA, Writes: []store.LockerWrite{write(key("k"), 0, "a")}, Now: 10})
		// A pauses past its TTL; B takes over.
		var b store.Owner
		x.must(func(tx store.Tx) error {
			var err error
			b, err = tx.ClaimPartition("p", "B", "b:1", 150, 100)
			return err
		})
		equal(t, "handoff epoch", b.Epoch, store.Epoch(2))
		_, err := x.commit(store.CommitBatch{Room: room, Partition: "p", Fence: fenceA, Writes: []store.LockerWrite{write(key("k"), 1, "late")}, Now: 160})
		var oe *store.OwnerError
		if !errors.As(err, &oe) || !errors.Is(err, store.ErrNotOwner) || oe.Owner == nil || oe.Owner.Node != "B" || oe.Owner.Addr != "b:1" {
			t.Fatalf("deposed writer: %v", err)
		}
		equal(t, "late write not applied", x.locker(room, key("k")).Version, store.Version(1))
		fenceB := store.Fence{Partition: "p", Node: "B", Epoch: b.Epoch}
		x.mustCommit(store.CommitBatch{Room: room, Partition: "p", Fence: fenceB, Writes: []store.LockerWrite{write(key("k"), 1, "b")}, Now: 170})
		// Same node, old epoch (reclaimed after its own expiry).
		x.must(func(tx store.Tx) error { _, err := tx.ClaimPartition("p", "B", "b:1", 400, 100); return err })
		_, err = x.commit(store.CommitBatch{Room: room, Partition: "p", Fence: fenceB, Writes: []store.LockerWrite{write(key("k"), 2, "x")}, Now: 410})
		wantErr(t, err, store.ErrEpochStale)
		// Expired owner with the right epoch is stale too.
		_, err = x.commit(store.CommitBatch{Room: room, Partition: "p", Fence: store.Fence{Partition: "p", Node: "B", Epoch: 3}, Writes: []store.LockerWrite{write(key("k"), 2, "x")}, Now: 10_000})
		wantErr(t, err, store.ErrEpochStale)
		_, err = x.commit(store.CommitBatch{Room: room, Fence: store.Fence{}, Now: 1})
		wantErr(t, err, store.ErrEpochStale)
		_, err = x.commit(store.CommitBatch{Room: room, Fence: store.Fence{Partition: "never", Node: "A", Epoch: 1}, Now: 1})
		wantErr(t, err, store.ErrNotOwner)
		// The fence also guards outcome rewrites (agent completion).
		x.must(func(tx store.Tx) error {
			_, err := tx.ClaimPartition("p", "B", "b:1", 20_000, 100)
			return err
		})
		var cur *store.Owner
		x.view(func(tx store.ReadTx) error { cur, _ = tx.LookupPartition("p"); return nil })
		fenceNow := store.Fence{Partition: "p", Node: "B", Epoch: cur.Epoch}
		x.mustCommit(store.CommitBatch{Room: room, Partition: "p", Fence: fenceNow, Op: op("o"), RequestDigest: digest("o"), Now: 20_001})
		wantErr(t, x.tx(func(tx store.Tx) error {
			return tx.ReplaceWriteOutcome(room, op("o"), fenceB, []byte("x"), 20_002)
		}), store.ErrEpochStale)
	}},
	{"takeover voids prior work leases and fences claims", func(t *testing.T, open Opener) {
		x := newH(t, open)
		var a, b store.Owner
		x.must(func(tx store.Tx) error {
			var err error
			a, err = tx.ClaimPartition("p", "A", "a:1", 0, 100)
			return err
		})
		x.events(room, 1, "e1", "e2", "e3")
		x.events(store.RoomID("room-void-2"), 1, "f1")
		fenceA := store.Fence{Partition: "p", Node: "A", Epoch: a.Epoch}
		req := claimReq("p", 2)
		req.Owner, req.Fence, req.PerLane, req.LeaseFor = "A", fenceA, 2, 30_000
		c := x.claim(req)
		sameStrings(t, "A claims lane prefixes", ids(c), "e1", "e2", "f1")
		// A owner renewing its own live claim keeps its leases.
		x.must(func(tx store.Tx) error { _, err := tx.ClaimPartition("p", "A", "a:1", 50, 100); return err })
		equal(t, "self renew keeps lease", x.work(store.KindDelivery, []byte("e1")).State, store.WorkLeased)
		// A dies; B takes the expired partition: A's leases are void now,
		// not when their 30s lease would expire.
		x.must(func(tx store.Tx) error {
			var err error
			b, err = tx.ClaimPartition("p", "B", "b:1", 200, 100)
			return err
		})
		equal(t, "new epoch", b.Epoch, a.Epoch+1)
		for _, id := range []string{"e1", "e2", "f1"} {
			w := x.work(store.KindDelivery, []byte(id))
			equal(t, id+" pending", w.State, store.WorkPending)
			equal(t, id+" token cleared", w.LeaseToken, "")
			equal(t, id+" attempt kept", w.Attempts, int32(1))
		}
		// A's late settles cannot clobber B's recovery.
		wantErr(t, x.tx(func(tx store.Tx) error { return tx.CompleteWork(c[0], 201) }), store.ErrLeaseLost)
		wantErr(t, x.tx(func(tx store.Tx) error { return tx.RetryWork(c[2], 10_000, "late") }), store.ErrLeaseLost)
		wantErr(t, x.tx(func(tx store.Tx) error { return tx.RenewWork(c[1], 201, 1000) }), store.ErrLeaseLost)
		// A's fenced claim is refused; B claims immediately.
		req.Now = 201
		wantErr(t, x.tx(func(tx store.Tx) error { _, err := tx.ClaimDue(req); return err }), store.ErrNotOwner)
		reqB := claimReq("p", 201)
		reqB.Owner, reqB.Fence, reqB.PerLane = "B", store.Fence{Partition: "p", Node: "B", Epoch: b.Epoch}, 8
		cb := x.claim(reqB)
		sameStrings(t, "B claims at takeover, in order", ids(cb), "e1", "e2", "e3", "f1")
		equal(t, "second attempt", cb[0].Item.Attempts, int32(2))
		// A stale epoch of the same node is refused too.
		stale := reqB
		stale.Fence.Epoch = a.Epoch
		wantErr(t, x.tx(func(tx store.Tx) error { _, err := tx.ClaimDue(stale); return err }), store.ErrEpochStale)
		// The fence must name the claimed partition.
		wrong := reqB
		wrong.Partition = "q"
		wantErr(t, x.tx(func(tx store.Tx) error { _, err := tx.ClaimDue(wrong); return err }), store.ErrInvalid)
	}},
	{"concurrent partition claims elect one owner per epoch", func(t *testing.T, open Opener) {
		x := newH(t, open)
		var wg sync.WaitGroup
		owners := make([]store.Owner, 32)
		for i := range owners {
			wg.Add(1)
			go func() {
				defer wg.Done()
				node := []string{"A", "B"}[i%2]
				x.must(func(tx store.Tx) error {
					var err error
					owners[i], err = tx.ClaimPartition("hot", node, node+":1", 0, 1000)
					return err
				})
			}()
		}
		wg.Wait()
		for _, o := range owners {
			if o.Node != owners[0].Node || o.Epoch != 1 {
				t.Fatalf("split brain: %+v vs %+v", o, owners[0])
			}
		}
	}},
}

var lockTests = []test{
	{"establish hold retire", func(t *testing.T, open Opener) {
		x := newH(t, open)
		scope := store.LockScope{Kind: store.ScopeKeyspace, Keyspace: 3}
		r := x.mustCommit(store.CommitBatch{Room: room, Locks: []store.LockPut{{Scope: scope, ExpectedVersion: 0, Locked: true, State: []byte("s1"), Establish: true}}, Now: 1})
		equal(t, "established", r.LockVersions[0], store.Version(1))
		_, err := x.commit(store.CommitBatch{Room: room, Locks: []store.LockPut{{Scope: scope, ExpectedVersion: 1, Locked: true, Establish: true}}, Now: 2})
		var held *store.LockHeldError
		if !errors.As(err, &held) || held.Lock.Version != 1 || string(held.Lock.State) != "s1" {
			t.Fatalf("want LockHeld with state, got %v", err)
		}
		_, err = x.commit(store.CommitBatch{Room: room, Locks: []store.LockPut{{Scope: scope, ExpectedVersion: 0, Locked: false}}, Now: 2})
		wantErr(t, err, store.ErrVersionConflict)
		x.mustCommit(store.CommitBatch{Room: room, Locks: []store.LockPut{{Scope: scope, ExpectedVersion: 1, Locked: false, State: []byte("retired")}}, Now: 3})
		r = x.mustCommit(store.CommitBatch{Room: room, Locks: []store.LockPut{{Scope: scope, ExpectedVersion: 2, Locked: true, State: []byte("s3"), Establish: true}}, Now: 4})
		equal(t, "re-established", r.LockVersions[0], store.Version(3))
		var locks []store.Lock
		x.view(func(tx store.ReadTx) error { var err error; locks, err = tx.GetLocks(room); return err })
		equal(t, "rows never deleted", len(locks), 1)
		equal(t, "locked", locks[0].Locked, true)
	}},
	{"guards and normalisation", func(t *testing.T, open Opener) {
		x := newH(t, open)
		roomScope := store.LockScope{Kind: store.ScopeRoom, Keyspace: 99, Locker: store.LockerID("ignored")}
		x.mustCommit(store.CommitBatch{Room: room, Locks: []store.LockPut{{Scope: roomScope, Locked: true, Establish: true}}, Now: 1})
		x.mustCommit(store.CommitBatch{Room: room, Guards: []store.LockGuard{{Scope: store.LockScope{Kind: store.ScopeRoom}, Version: 1}},
			Writes: []store.LockerWrite{write(key("a"), 0, "a")}, Now: 2})
		_, err := x.commit(store.CommitBatch{Room: room, Guards: []store.LockGuard{{Scope: store.LockScope{Kind: store.ScopeRoom}, Version: 0}},
			Writes: []store.LockerWrite{write(key("b"), 0, "b")}, Now: 3})
		var ce *store.ConflictError
		if !errors.As(err, &ce) || ce.Kind != store.ConflictLock || ce.Current != 1 {
			t.Fatalf("guard: %v", err)
		}
		if x.locker(room, key("b")) != nil {
			t.Fatal("write applied despite failed guard")
		}
		// Absent scope guards at version 0.
		x.mustCommit(store.CommitBatch{Room: room, Guards: []store.LockGuard{{Scope: store.LockScope{Kind: store.ScopeLocker, Locker: store.LockerID("z")}}}, Now: 4})
		var locks []store.Lock
		x.view(func(tx store.ReadTx) error { var err error; locks, err = tx.GetLocks(room); return err })
		if len(locks) != 1 || locks[0].Scope.Keyspace != 0 || locks[0].Scope.Locker != nil {
			t.Fatalf("room scope not normalised: %+v", locks)
		}
	}},
	{"lock history quota", func(t *testing.T, open Opener) {
		cfg := store.DefaultConfig()
		cfg.Limits.MaxLocksPerRoom = 1
		x := newHCfg(t, open, cfg)
		x.mustCommit(store.CommitBatch{Room: room, Locks: []store.LockPut{{Scope: store.LockScope{Kind: store.ScopeRoom}, Locked: true}}, Now: 1})
		_, err := x.commit(store.CommitBatch{Room: room, Locks: []store.LockPut{{Scope: store.LockScope{Kind: store.ScopeKeyspace, Keyspace: 1}, Locked: true}}, Now: 1})
		wantErr(t, err, store.ErrQuota)
	}},
}
