package storetest

import (
	"testing"

	"github.com/latenighthack/lockers/go/internal/store"
)

func (x h) intent(in store.SubscriptionIntent) (store.IntentResult, error) {
	var r store.IntentResult
	err := x.tx(func(tx store.Tx) error {
		var err error
		r, err = tx.ApplyIntent(in, 1)
		return err
	})
	return r, err
}

func (x h) subscribers(r store.RoomID) []string {
	x.t.Helper()
	var out []string
	x.view(func(tx store.ReadTx) error {
		subs, err := tx.ListSubscribers(r)
		for _, s := range subs {
			out = append(out, string(s.Session))
		}
		return err
	})
	return out
}

var subscriptionTests = []test{
	{"subscription owner verification", func(t *testing.T, open Opener) {
		x := newH(t, open)
		s := x.session("s")
		owner := func() store.OwnerVerification {
			var o store.OwnerVerification
			x.view(func(tx store.ReadTx) error {
				subs, err := tx.ListSubscriptions(s)
				if len(subs) == 1 {
					o = subs[0].Owner
				}
				return err
			})
			return o
		}
		_, err := x.intent(store.SubscriptionIntent{Session: s, Room: room, Revision: 1, Subscribed: true,
			Owner: store.OwnerVerification{Verified: true, Keyspace: 7}})
		noErr(t, err)
		equal(t, "keyspace verified", owner(), store.OwnerVerification{Verified: true, Keyspace: 7})
		_, err = x.intent(store.SubscriptionIntent{Session: s, Room: room, Revision: 2, Subscribed: true,
			Owner: store.OwnerVerification{Verified: true, WholeRoom: true, Keyspace: 3}})
		noErr(t, err)
		equal(t, "re-subscribe upgrades to whole room", owner(), store.OwnerVerification{Verified: true, WholeRoom: true})
		_, err = x.intent(store.SubscriptionIntent{Session: s, Room: room, Revision: 1, Subscribed: true})
		noErr(t, err)
		equal(t, "stale intent keeps verification", owner(), store.OwnerVerification{Verified: true, WholeRoom: true})
		_, err = x.intent(store.SubscriptionIntent{Session: s, Room: room, Revision: 2, Subscribed: true})
		noErr(t, err)
		equal(t, "unverified re-subscribe downgrades", owner(), store.OwnerVerification{})
	}},
	{"intent revisions", func(t *testing.T, open Opener) {
		x := newH(t, open)
		s := x.session("s")
		r, err := x.intent(store.SubscriptionIntent{Session: s, Room: room, Revision: 2, Subscribed: true})
		noErr(t, err)
		equal(t, "applied", r, store.IntentResult{Revision: 2})
		sameStrings(t, "subscribed", x.subscribers(room), "s")
		r, err = x.intent(store.SubscriptionIntent{Session: s, Room: room, Revision: 1, Subscribed: false})
		noErr(t, err)
		equal(t, "older revision is stale", r, store.IntentResult{Revision: 2, Stale: true})
		sameStrings(t, "stale did nothing", x.subscribers(room), "s")
		_, err = x.intent(store.SubscriptionIntent{Session: s, Room: room, Revision: 2, Subscribed: false})
		wantErr(t, err, store.ErrIdentityReuse)
		r, err = x.intent(store.SubscriptionIntent{Session: s, Room: room, Revision: 2, Subscribed: true})
		noErr(t, err)
		equal(t, "same revision same state is idempotent", r, store.IntentResult{Revision: 2})
		r, err = x.intent(store.SubscriptionIntent{Session: s, Room: room, Revision: 0, Subscribed: false})
		noErr(t, err)
		equal(t, "legacy revision 0 behind a revisioned intent is stale", r.Stale, true)
		_, err = x.intent(store.SubscriptionIntent{Session: s, Room: room, Revision: 3, Subscribed: false})
		noErr(t, err)
		sameStrings(t, "unsubscribed", x.subscribers(room))
		_, err = x.intent(store.SubscriptionIntent{Session: s, Room: room, Revision: -1})
		wantErr(t, err, store.ErrInvalid)
		_, err = x.intent(store.SubscriptionIntent{Session: store.SessionID("ghost"), Room: room, Subscribed: true})
		wantErr(t, err, store.ErrUnknownSession)
	}},
	{"legacy revision zero always applies", func(t *testing.T, open Opener) {
		x := newH(t, open)
		s := x.session("s")
		_, err := x.intent(store.SubscriptionIntent{Session: s, Room: room, Subscribed: true})
		noErr(t, err)
		_, err = x.intent(store.SubscriptionIntent{Session: s, Room: room, Subscribed: false})
		noErr(t, err)
		sameStrings(t, "toggled", x.subscribers(room))
	}},
	{"observe intent", func(t *testing.T, open Opener) {
		x := newH(t, open)
		s := x.session("s")
		_, err := x.intent(store.SubscriptionIntent{Session: s, Room: room, Revision: 5, Subscribed: true})
		noErr(t, err)
		x.view(func(tx store.ReadTx) error {
			r, err := tx.ObserveIntent(s, room, 5)
			noErr(t, err)
			equal(t, "active", r, store.IntentResult{Revision: 5})
			r, _ = tx.ObserveIntent(s, room, 4)
			equal(t, "other revision stale", r.Stale, true)
			return nil
		})
		_, err = x.intent(store.SubscriptionIntent{Session: s, Room: room, Revision: 6, Subscribed: false})
		noErr(t, err)
		x.view(func(tx store.ReadTx) error {
			r, _ := tx.ObserveIntent(s, room, 6)
			equal(t, "unsubscribed revision is not observable", r.Stale, true)
			return nil
		})
	}},
	{"subscription quotas and since", func(t *testing.T, open Opener) {
		cfg := store.DefaultConfig()
		cfg.Limits.MaxSubscriptionsPerRoom = 2
		x := newHCfg(t, open, cfg)
		a, b, c := x.session("a"), x.session("b"), x.session("c")
		x.subscribe(a, room)
		x.mustCommit(store.CommitBatch{Room: room, Events: []store.EventSpec{event("e1"), event("e2")}, Now: 1})
		x.subscribe(b, room)
		_, err := x.intent(store.SubscriptionIntent{Session: c, Room: room, Subscribed: true})
		wantErr(t, err, store.ErrQuota)
		x.view(func(tx store.ReadTx) error {
			subs, err := tx.ListSubscribers(room)
			noErr(t, err)
			equal(t, "a since", subs[0].Since, store.RoomSeq(0))
			equal(t, "b since", subs[1].Since, store.RoomSeq(2))
			return nil
		})
		x.subscribe(a, room) // re-subscribing keeps the original since
		x.view(func(tx store.ReadTx) error {
			subs, _ := tx.ListSubscribers(room)
			equal(t, "a since kept", subs[0].Since, store.RoomSeq(0))
			return nil
		})
	}},
}

var membershipTests = []test{
	{"membership enforced on reads writes subscriptions and replay", func(t *testing.T, open Opener) {
		x := newH(t, open)
		member, outsider := x.session("m"), x.session("o")
		x.must(func(tx store.Tx) error {
			if err := tx.SetRoomPolicy(room, store.RoomPolicy{EnforceMembership: true}); err != nil {
				return err
			}
			return tx.AddMember(room, member)
		})
		_, err := x.commit(store.CommitBatch{Room: room, Actor: store.Actor{Session: outsider}, Writes: []store.LockerWrite{write(key("a"), 0, "a")}, Now: 1})
		wantErr(t, err, store.ErrNotMember)
		_, err = x.commit(store.CommitBatch{Room: room, Writes: []store.LockerWrite{write(key("a"), 0, "a")}, Now: 1})
		wantErr(t, err, store.ErrNotMember) // anonymous actor
		x.mustCommit(store.CommitBatch{Room: room, Actor: store.Actor{Session: member}, Writes: []store.LockerWrite{write(key("a"), 0, "a")}, Now: 1})
		x.mustCommit(store.CommitBatch{Room: room, Actor: store.SystemActor, Writes: []store.LockerWrite{write(key("b"), 0, "b")}, Now: 1})
		x.view(func(tx store.ReadTx) error {
			_, err := tx.GetLockers(store.Actor{Session: outsider}, room, []store.LockerKey{key("a")})
			wantErr(t, err, store.ErrNotMember)
			_, _, err = tx.ListLockers(store.Actor{Session: outsider}, room, nil, nil, 10)
			wantErr(t, err, store.ErrNotMember)
			ls, err := tx.GetLockers(store.Actor{Session: member}, room, []store.LockerKey{key("a")})
			noErr(t, err)
			equal(t, "member read", len(ls), 1)
			wantErr(t, tx.Authorize(store.Actor{Session: outsider}, room), store.ErrNotMember)
			return nil
		})
		_, err = x.intent(store.SubscriptionIntent{Session: outsider, Room: room, Subscribed: true})
		wantErr(t, err, store.ErrNotMember)
		x.subscribe(member, room)
		var res store.AcceptResult
		x.must(func(tx store.Tx) error {
			var err error
			res, err = tx.AcceptInboxBatch([]store.InboxItem{
				{Session: member, Event: store.EventID("e1"), Room: room, Seq: 1, Payload: []byte("p")},
				{Session: outsider, Event: store.EventID("e1"), Room: room, Seq: 1, Payload: []byte("p")},
			}, 1)
			return err
		})
		equal(t, "accepted", len(res.Accepted), 1)
		equal(t, "non-member skipped", len(res.Skipped), 1)
		x.must(func(tx store.Tx) error { return tx.RemoveMember(room, member) })
		sameStrings(t, "removal revokes subscription", x.subscribers(room))
		x.view(func(tx store.ReadTx) error {
			page, err := tx.ReplayInbox(member, nil, nil, 64, 0)
			noErr(t, err)
			equal(t, "removal purges room inbox", len(page.Entries), 0)
			return nil
		})
	}},
	{"open rooms need no membership", func(t *testing.T, open Opener) {
		x := newH(t, open)
		s := x.session("s")
		x.mustCommit(store.CommitBatch{Room: room, Actor: store.Actor{Session: s}, Writes: []store.LockerWrite{write(key("a"), 0, "a")}, Now: 1})
		x.subscribe(s, room)
	}},
}
