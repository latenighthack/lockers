package cluster

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/latenighthack/lockers/go/internal/session"
	"github.com/latenighthack/lockers/go/internal/store"
)

// Entry is one session gateway claim: which owner holds the session's live
// stream, at which generation (attachment), until when.
type Entry struct {
	Session    store.SessionID
	Owner      string
	Addr       string
	Generation string
	ExpiresAt  store.UnixMillis
}

// Directory is the session → gateway directory. PostgreSQL (the store's
// session_gateways table) is the authority; Cached wraps it with an
// optional cache (Redis/Valkey). Implementations compare generations: Renew
// and Release never touch a claim another attachment replaced.
type Directory interface {
	// Claim upserts claims in one batch (a reconnect legitimately moves a
	// session, so claims are unconditional).
	Claim(ctx context.Context, claims []Entry) error
	// Renew extends every unexpired claim of owner whose generation is still
	// gens[session] and returns the renewed sessions.
	Renew(ctx context.Context, owner string, gens map[string]string, now store.UnixMillis, ttl int64) ([]store.SessionID, error)
	// Release deletes session's claim only if it is still (owner, gen).
	Release(ctx context.Context, session store.SessionID, owner, gen string) error
	// Lookup returns the unexpired claims of sessions (batched read). It may
	// be served from a cache.
	Lookup(ctx context.Context, sessions []store.SessionID, now store.UnixMillis) (map[string]Entry, error)
	// LookupAuthoritative bypasses any cache (stale routes).
	LookupAuthoritative(ctx context.Context, sessions []store.SessionID, now store.UnixMillis) (map[string]Entry, error)
}

// StoreDirectory is the authoritative directory over store.Store.
type StoreDirectory struct{ Store store.Store }

var _ Directory = StoreDirectory{}

func (d StoreDirectory) Claim(ctx context.Context, claims []Entry) error {
	if len(claims) == 0 {
		return nil
	}
	return d.Store.InTx(ctx, func(tx store.Tx) error {
		for _, c := range claims {
			if err := tx.PutGateway(store.GatewayEntry{Session: c.Session, Node: c.Owner, Addr: c.Addr,
				Attachment: c.Generation, ExpiresAt: c.ExpiresAt}); err != nil {
				return err
			}
		}
		return nil
	})
}

// Renew renews by owner in one statement; a same-owner claim with another
// generation is a newer attachment on this node and is renewed too (the
// registry re-puts or drops its own view after comparing).
func (d StoreDirectory) Renew(ctx context.Context, owner string, _ map[string]string, now store.UnixMillis, ttl int64) ([]store.SessionID, error) {
	var out []store.SessionID
	err := d.Store.InTx(ctx, func(tx store.Tx) error {
		var err error
		out, err = tx.RenewGateways(owner, now, ttl)
		return err
	})
	return out, err
}

func (d StoreDirectory) Release(ctx context.Context, s store.SessionID, owner, gen string) error {
	return d.Store.InTx(ctx, func(tx store.Tx) error { return tx.DeleteGateway(s, owner, gen) })
}

func (d StoreDirectory) Lookup(ctx context.Context, sessions []store.SessionID, now store.UnixMillis) (map[string]Entry, error) {
	return d.LookupAuthoritative(ctx, sessions, now)
}

func (d StoreDirectory) LookupAuthoritative(ctx context.Context, sessions []store.SessionID, now store.UnixMillis) (map[string]Entry, error) {
	out := map[string]Entry{}
	if len(sessions) == 0 {
		return out, nil
	}
	err := d.Store.View(ctx, func(tx store.ReadTx) error {
		clear(out)
		for _, s := range sessions {
			g, err := tx.LookupGateway(s, now)
			if err != nil {
				return err
			}
			if g != nil {
				out[string(s)] = Entry{Session: g.Session, Owner: g.Node, Addr: g.Addr, Generation: g.Attachment, ExpiresAt: g.ExpiresAt}
			}
		}
		return nil
	})
	return out, err
}

// Registry is the cluster session.Registry: it claims the session directory
// for every live stream on this node (one generation per attachment, also
// for same-node reopens), renews its claims on the liveness cadence, releases
// them with generation comparison, and answers the gateway's stale-route
// check.
type Registry struct {
	dir   Directory
	owner string
	addr  string
	ttl   time.Duration
	clock interface{ Now() time.Time }

	seq atomic.Uint64

	mu       sync.Mutex
	attached map[string]string // session -> generation

	batch batcher
}

var _ session.Registry = (*Registry)(nil)

// NewRegistry builds the node's registry over dir.
func (n *Node) NewRegistry(dir Directory) *Registry {
	r := &Registry{dir: dir, owner: n.owner, addr: n.PeerAddr(), ttl: n.cfg.DirectoryTTL, clock: n.cfg.Clock,
		attached: map[string]string{}}
	r.batch.run = func(ctx context.Context, items []Entry) error { return dir.Claim(ctx, items) }
	return r
}

func (r *Registry) now() store.UnixMillis { return millis(r.clock.Now()) }

// AttachBeforeSnapshot claims the session for this node before the inbox
// replay starts. Concurrent attaches are claimed in one batch.
func (r *Registry) AttachBeforeSnapshot(ctx context.Context, sid store.SessionID) error {
	gen := r.owner + "/" + strconv.FormatUint(r.seq.Add(1), 36)
	r.mu.Lock()
	r.attached[string(sid)] = gen
	r.mu.Unlock()
	err := r.batch.do(ctx, Entry{Session: append(store.SessionID(nil), sid...), Owner: r.owner, Addr: r.addr, Generation: gen,
		ExpiresAt: r.now() + store.UnixMillis(r.ttl.Milliseconds())})
	if err != nil {
		r.mu.Lock()
		if r.attached[string(sid)] == gen {
			delete(r.attached, string(sid))
		}
		r.mu.Unlock()
	}
	return err
}

// Detach releases the claim if it is still this attachment's. A delayed
// release after the session moved is a no-op (generation mismatch).
func (r *Registry) Detach(sid store.SessionID) {
	r.mu.Lock()
	gen, ok := r.attached[string(sid)]
	delete(r.attached, string(sid))
	r.mu.Unlock()
	if !ok {
		return
	}
	s := append(store.SessionID(nil), sid...)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = r.dir.Release(ctx, s, r.owner, gen) // else the claim expires by TTL
	}()
}

// Generation returns the current attachment generation of session here.
func (r *Registry) Generation(sid store.SessionID) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	g, ok := r.attached[string(sid)]
	return g, ok
}

// RemoteSessions is the gateway's stale-route check: it returns the sessions
// whose live stream is held by another owner. A cached answer is trusted
// only when it confirms this node's current generation; anything else is
// confirmed against the authority (the cache is bypassed for stale routes).
func (r *Registry) RemoteSessions(ctx context.Context, sessions []store.SessionID) ([]store.SessionID, error) {
	now := r.now()
	cached, err := r.dir.Lookup(ctx, sessions, now)
	if err != nil {
		cached = nil
	}
	var confirm []store.SessionID
	r.mu.Lock()
	for _, s := range sessions {
		gen, local := r.attached[string(s)]
		e, hit := cached[string(s)]
		if local && hit && e.Owner == r.owner && e.Generation == gen {
			continue
		}
		confirm = append(confirm, s)
	}
	r.mu.Unlock()
	if len(confirm) == 0 {
		return nil, nil
	}
	auth, err := r.dir.LookupAuthoritative(ctx, confirm, now)
	if err != nil {
		return nil, err
	}
	var moved []store.SessionID
	for _, s := range confirm {
		if e, ok := auth[string(s)]; ok && e.Owner != r.owner {
			moved = append(moved, s)
		}
	}
	return moved, nil
}

// Renew is the liveness-cadence claim renewal: one batched renewal, then
// claims this node still streams but that went missing are re-put (expired)
// or dropped (replaced by another attachment).
func (r *Registry) Renew(ctx context.Context) error {
	now := r.now()
	r.mu.Lock()
	gens := make(map[string]string, len(r.attached))
	for k, v := range r.attached {
		gens[k] = v
	}
	r.mu.Unlock()
	renewed, err := r.dir.Renew(ctx, r.owner, gens, now, r.ttl.Milliseconds())
	if err != nil {
		return err
	}
	ok := map[string]bool{}
	for _, s := range renewed {
		ok[string(s)] = true
	}
	var missing []store.SessionID
	for s := range gens {
		if !ok[s] {
			missing = append(missing, store.SessionID(s))
		}
	}
	if len(missing) == 0 {
		return nil
	}
	rows, err := r.dir.LookupAuthoritative(ctx, missing, now)
	if err != nil {
		return err
	}
	var reput []Entry
	r.mu.Lock()
	for _, s := range missing {
		gen := gens[string(s)]
		if r.attached[string(s)] != gen {
			continue
		}
		if row, ok := rows[string(s)]; ok && (row.Owner != r.owner || row.Generation != gen) {
			delete(r.attached, string(s)) // another attachment replaced ours
			continue
		}
		reput = append(reput, Entry{Session: s, Owner: r.owner, Addr: r.addr, Generation: gen,
			ExpiresAt: now + store.UnixMillis(r.ttl.Milliseconds())})
	}
	r.mu.Unlock()
	return r.dir.Claim(ctx, reput)
}

// ReleaseAll releases every claim (graceful stop).
func (r *Registry) ReleaseAll(ctx context.Context) {
	r.mu.Lock()
	all := r.attached
	r.attached = map[string]string{}
	r.mu.Unlock()
	for s, gen := range all {
		_ = r.dir.Release(ctx, store.SessionID(s), r.owner, gen)
	}
}

// batcher group-commits concurrent claims: the first caller runs a batch of
// everything queued; callers arriving meanwhile join the next batch. No
// timer: a lone claim commits immediately.
type batcher struct {
	run func(ctx context.Context, items []Entry) error

	mu      sync.Mutex
	running bool
	queue   []*pending
}

type pending struct {
	e    Entry
	done chan error
}

const maxClaimBatch = 256

func (b *batcher) do(ctx context.Context, e Entry) error {
	p := &pending{e: e, done: make(chan error, 1)}
	b.mu.Lock()
	b.queue = append(b.queue, p)
	if !b.running {
		b.running = true
		go b.drain()
	}
	b.mu.Unlock()
	select {
	case err := <-p.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *batcher) drain() {
	for {
		b.mu.Lock()
		if len(b.queue) == 0 {
			b.running = false
			b.mu.Unlock()
			return
		}
		n := min(len(b.queue), maxClaimBatch)
		batch := b.queue[:n:n]
		b.queue = b.queue[n:]
		b.mu.Unlock()
		items := make([]Entry, len(batch))
		for i, p := range batch {
			items[i] = p.e
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := b.run(ctx, items)
		cancel()
		for _, p := range batch {
			p.done <- err
		}
	}
}
