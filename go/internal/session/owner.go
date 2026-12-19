package session

import (
	"context"

	"github.com/latenighthack/lockers/go/internal/access"
	"github.com/latenighthack/lockers/go/internal/store"
)

// SetAccessPolicy installs the owner-only read policy (the host resolves it
// at Open). Inbox rows in an owner-only keyspace are only sent to a session
// whose current subscription to the room is owner-verified for it.
func (s *Service) SetAccessPolicy(p access.Policy) { s.access.Store(&p) }

func (s *Service) policy() access.Policy {
	if p := s.access.Load(); p != nil {
		return *p
	}
	return nil
}

// withholdOwnerOnly drops inbox rows in owner-only keyspaces that the
// session's current subscriptions no longer cover (delivery already filters
// by the subscription's verification at expansion time; this covers rows
// accepted before a downgrade or unsubscribe). Withheld rows are removed
// from the inbox, as an acknowledgement would, so they never replay.
func (w *watch) withholdOwnerOnly(ctx context.Context, entries []store.InboxEntry) ([]store.InboxEntry, error) {
	p := w.s.policy()
	if !p.Enabled() || len(entries) == 0 {
		return entries, nil
	}
	var covers map[string]store.OwnerVerification
	keep := make([]store.InboxEntry, 0, len(entries))
	var drop []store.EventID
	for _, e := range entries {
		ev, err := DecodeEntry(e)
		if err != nil || ev.GetLocker() == nil {
			keep = append(keep, e)
			continue
		}
		ks := ev.GetLocker().GetLockerId().GetKeyspace().GetValue()
		if !p.OwnerOnly(e.Room, ks) {
			keep = append(keep, e)
			continue
		}
		if covers == nil {
			covers = map[string]store.OwnerVerification{}
			if err := w.s.cfg.Store.View(ctx, func(tx store.ReadTx) error {
				subs, err := tx.ListSubscriptions(w.sid)
				for _, sub := range subs {
					covers[string(sub.Room)] = sub.Owner
				}
				return err
			}); err != nil {
				return nil, w.storageError(err)
			}
		}
		if covers[string(e.Room)].Covers(ks) {
			keep = append(keep, e)
		} else {
			drop = append(drop, e.Event)
		}
	}
	for len(drop) > 0 {
		n := min(len(drop), MaxAcksPerFrame)
		if err := w.s.cfg.Store.InTx(ctx, func(tx store.Tx) error {
			_, err := tx.Ack(w.sid, drop[:n])
			return err
		}); err != nil {
			return nil, w.storageError(err)
		}
		w.s.cfg.Metrics.Observe("lockers.session.inbox.withheld", float64(n))
		drop = drop[n:]
	}
	return keep, nil
}
