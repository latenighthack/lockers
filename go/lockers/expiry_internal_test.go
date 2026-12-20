package lockers

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/latenighthack/lockers/go/internal/pgtest"
	"github.com/latenighthack/lockers/go/internal/sched"
	"github.com/latenighthack/lockers/go/internal/store"
)

// fakeClock adapts sched.FakeClock to Clock.
type fakeClock struct{ *sched.FakeClock }

func (c fakeClock) AfterFunc(d time.Duration, f func()) Timer { return c.FakeClock.AfterFunc(d, f) }
func (c fakeClock) AfterFuncAt(t time.Time, f func()) Timer   { return c.FakeClock.AfterFuncAt(t, f) }

func roundUpMinute(t time.Time) time.Time {
	if r := t.Truncate(expiryGranularity); r.Before(t) {
		return r.Add(expiryGranularity)
	}
	return t
}

func expiryArmed(h *Host) (time.Time, bool) {
	at, ok := h.expiry.w.Armed()[sched.ExpiryPartition]
	return at, ok
}

// TestExpiryPrunesAtDueTimeThenSilence: with no expiring rows the host
// holds no retention timer. Committing expiring rows (a used proof, a
// snapshot lease, a write outcome) arms one timer at the earliest expiry
// without a query; at each due time the drainer prunes exactly what expired
// and re-arms from NextExpiry; once nothing expires it disarms and the host
// issues no SQL for a day of fake time. A restart arms the timer from
// NextExpiry.
func TestExpiryPrunesAtDueTimeThenSilence(t *testing.T) {
	for _, name := range []string{"sqlite", "postgres"} {
		t.Run(name, func(t *testing.T) {
			t0 := time.Date(2026, 3, 1, 12, 0, 30, 0, time.UTC)
			clock := sched.NewFakeClock(t0)
			cfg := Config{Clock: fakeClock{clock}, AdminToken: "a", PeerToken: "p"}
			if name == "sqlite" {
				cfg.Storage, cfg.DSN = StorageSQLite, filepath.Join(t.TempDir(), "expiry.db")
			} else {
				cfg.Storage, cfg.DSN = StoragePostgres, pgtest.DSN(t)
			}
			ctx := context.Background()
			open := func() *Host {
				h, err := New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				if err := h.Open(ctx); err != nil {
					t.Fatal(err)
				}
				// Startup recovery of every worker (delivery, push, room,
				// expiry) has finished before any statement is counted.
				h.waitIdle()
				return h
			}
			h := open()
			defer func() { _ = h.Shutdown(ctx) }()
			if at, ok := expiryArmed(h); ok {
				t.Fatalf("expiry timer armed at %v with no expiring rows", at)
			}

			st := h.db.store()
			ms := func(t time.Time) store.UnixMillis { return store.UnixMillis(t.UnixMilli()) }
			proofAt, snapAt := t0.Add(5*time.Minute), t0.Add(10*time.Minute)
			outcomeAt := t0.Add(time.Duration(store.DefaultLimits().OutcomeRetention) * time.Millisecond)
			err := st.InTx(ctx, func(tx store.Tx) error {
				if err := tx.ConsumeProof(store.ProofUse{Identity: bytes.Repeat([]byte{7}, 32), Session: []byte("s1"), ExpiresAt: ms(proofAt)}, ms(t0)); err != nil {
					return err
				}
				if err := tx.PutSnapshot(store.SnapshotLease{Token: bytes.Repeat([]byte{1}, 32), Binding: bytes.Repeat([]byte{2}, 32),
					Room: []byte("r1"), Session: []byte("s1"), Expiry: ms(snapAt), Pages: [][]byte{{1, 2, 3}}}, ms(t0)); err != nil {
					return err
				}
				_, err := tx.CommitBatch(store.CommitBatch{Room: []byte("r1"), Partition: "standalone", Fence: store.Fence{Partition: "standalone"},
					Actor: store.SystemActor, Op: bytes.Repeat([]byte{3}, 16), RequestDigest: bytes.Repeat([]byte{4}, 32), Outcome: []byte{9}, Now: ms(t0)})
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			// Settled work kept for dedup (as completed push work is) and an
			// inbox receipt, in a second transaction.
			workAt := t0.Add(20 * time.Minute)
			err = st.InTx(ctx, func(tx store.Tx) error {
				if _, err := tx.AdmitSession(store.Session{ID: []byte("s1"), NextKeyMaterial: make([]byte, 32), AuthorizedPublicKey: []byte{1}}); err != nil {
					return err
				}
				if _, err := tx.AcceptInboxBatch([]store.InboxItem{{Session: []byte("s1"), Event: []byte("e1"), Payload: []byte{1}}}, ms(t0)); err != nil {
					return err
				}
				if _, err := tx.EnqueueWork(store.WorkSpec{Kind: "test", ID: []byte("w1"), Partition: "test.expiry", Payload: []byte{1},
					Cause: "test", NotBefore: ms(t0), RetainFor: int64(20 * time.Minute / time.Millisecond)}, ms(t0)); err != nil {
					return err
				}
				claims, err := tx.ClaimDue(store.ClaimRequest{Partition: "test.expiry", Owner: "n", Now: ms(t0), LeaseFor: 1000, MaxLanes: 1, PerLane: 1})
				if err != nil || len(claims) != 1 {
					t.Fatalf("claim %v %v", claims, err)
				}
				return tx.CompleteWork(claims[0], ms(t0))
			})
			if err != nil {
				t.Fatal(err)
			}
			// The inbox commit wakes delivery; let it settle.
			h.waitIdle()
			if at, ok := expiryArmed(h); !ok || !at.Equal(roundUpMinute(proofAt)) {
				t.Fatalf("after commit: armed %v %v, want %v", at, ok, roundUpMinute(proofAt))
			}
			counts := func() (proofs, snaps, outcomes int) {
				raw := h.db.Raw()
				var receipts, work int
				for q, dst := range map[string]*int{
					`SELECT COUNT(*) FROM used_proofs`: &proofs, `SELECT COUNT(*) FROM snapshot_leases`: &snaps,
					`SELECT COUNT(*) FROM write_outcomes`: &outcomes, `SELECT COUNT(*) FROM inbox_receipts`: &receipts,
					`SELECT COUNT(*) FROM work WHERE kind = 'test'`: &work} {
					if err := raw.QueryRowContext(ctx, q).Scan(dst); err != nil {
						t.Fatal(err)
					}
				}
				// Work outlives the snapshot and is gone before the outcome;
				// the receipt expires with the outcome.
				now := clock.Now()
				if wantWork := now.Before(roundUpMinute(workAt)); (work == 1) != wantWork {
					t.Fatalf("at %v: settled work rows %d", now, work)
				}
				if wantReceipt := now.Before(roundUpMinute(outcomeAt)); (receipts == 1) != wantReceipt {
					t.Fatalf("at %v: receipts %d", now, receipts)
				}
				return
			}
			advance := func(to time.Time) {
				clock.AdvanceTo(to)
				h.waitIdle()
			}

			// Just before the due time nothing runs.
			before := h.storeStats().Statements
			advance(roundUpMinute(proofAt).Add(-time.Millisecond))
			if d := h.storeStats().Statements - before; d != 0 {
				t.Fatalf("%d statements before the first expiry", d)
			}
			advance(roundUpMinute(proofAt))
			if p, s, o := counts(); p != 0 || s != 1 || o != 1 {
				t.Fatalf("after proof expiry: proofs=%d snapshots=%d outcomes=%d", p, s, o)
			}
			if at, ok := expiryArmed(h); !ok || !at.Equal(roundUpMinute(snapAt)) {
				t.Fatalf("re-armed %v %v, want %v", at, ok, roundUpMinute(snapAt))
			}
			advance(roundUpMinute(snapAt))
			if p, s, o := counts(); p != 0 || s != 0 || o != 1 {
				t.Fatalf("after snapshot expiry: proofs=%d snapshots=%d outcomes=%d", p, s, o)
			}
			if at, ok := expiryArmed(h); !ok || !at.Equal(roundUpMinute(workAt)) {
				t.Fatalf("re-armed %v %v, want %v", at, ok, roundUpMinute(workAt))
			}
			advance(roundUpMinute(workAt))
			counts()
			if at, ok := expiryArmed(h); !ok || !at.Equal(roundUpMinute(outcomeAt)) {
				t.Fatalf("re-armed %v %v, want %v", at, ok, roundUpMinute(outcomeAt))
			}

			// A restart arms the timer from NextExpiry.
			if err := h.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			h = open()
			if at, ok := expiryArmed(h); !ok || !at.Equal(roundUpMinute(outcomeAt)) {
				t.Fatalf("after restart: armed %v %v, want %v", at, ok, roundUpMinute(outcomeAt))
			}
			advance(roundUpMinute(outcomeAt))
			if p, s, o := counts(); p != 0 || s != 0 || o != 0 {
				t.Fatalf("after outcome expiry: proofs=%d snapshots=%d outcomes=%d", p, s, o)
			}
			if at, ok := expiryArmed(h); ok {
				t.Fatalf("timer still armed at %v after the last expiry", at)
			}
			// Silence: a day of fake time, no statements, no retention timer.
			before = h.storeStats().Statements
			advance(clock.Now().Add(24 * time.Hour))
			if d := h.storeStats().Statements - before; d != 0 {
				t.Fatalf("%d statements in 24h of idle fake time", d)
			}
			if _, ok := expiryArmed(h); ok {
				t.Fatal("expiry timer re-armed while idle")
			}
		})
	}
}
