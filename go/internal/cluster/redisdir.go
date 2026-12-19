package cluster

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/latenighthack/lockers/go/internal/store"
)

// RedisConfig configures the optional Redis/Valkey directory cache.
type RedisConfig struct {
	// URL is a redis:// or rediss:// URL.
	URL string
	// Prefix namespaces keys (default "lockers:gw:").
	Prefix string
	// OpTimeout bounds every cache operation (default 250ms). A slower or
	// failed cache operation falls back to the authority.
	OpTimeout time.Duration
	// MaxTTL caps how long a cached entry may outlive its last confirmation
	// (default 5s): the bound on cache staleness.
	MaxTTL time.Duration
	Logger *slog.Logger
}

// CachedDirectory caches the authoritative Directory in Redis: session →
// (owner, generation, address, expiry). Writes go to the authority first and
// then the cache; reads are batched (MGET) and fall back to the authority on
// a miss or any cache error; renewals and releases compare generations in
// Lua. Losing Redis leaves the authoritative path working: every cache
// failure is counted and ignored, and writes that missed the cache are
// repaired on the next liveness tick.
type CachedDirectory struct {
	auth   Directory
	rdb    *redis.Client
	cfg    RedisConfig
	failed atomic.Uint64
	hits   atomic.Uint64
	misses atomic.Uint64

	mu    sync.Mutex
	dirty map[string]Entry // claims written to the authority but not the cache
}

var _ Directory = (*CachedDirectory)(nil)

var quietRedis sync.Once

// redisLog routes go-redis's own (global) logging to slog at debug level;
// cache failures are already counted and reported by CachedDirectory.
type redisLog struct{}

func (redisLog) Printf(ctx context.Context, format string, v ...any) {
	slog.Default().Log(ctx, slog.LevelDebug, "redis: "+fmt.Sprintf(format, v...))
}

// NewCachedDirectory connects lazily (go-redis dials on first use).
func NewCachedDirectory(auth Directory, cfg RedisConfig) (*CachedDirectory, error) {
	opt, err := redis.ParseURL(cfg.URL)
	if err != nil {
		return nil, errors.New("cluster: invalid redis URL")
	}
	if cfg.Prefix == "" {
		cfg.Prefix = "lockers:gw:"
	}
	if cfg.OpTimeout <= 0 {
		cfg.OpTimeout = 250 * time.Millisecond
	}
	if cfg.MaxTTL <= 0 {
		cfg.MaxTTL = 5 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	opt.DialTimeout, opt.ReadTimeout, opt.WriteTimeout = cfg.OpTimeout, cfg.OpTimeout, cfg.OpTimeout
	quietRedis.Do(func() { redis.SetLogger(redisLog{}) })
	opt.MaxRetries = 0
	opt.DialerRetries = 1 // fail fast to the authority; the pool probes in the background
	return &CachedDirectory{auth: auth, rdb: redis.NewClient(opt), cfg: cfg, dirty: map[string]Entry{}}, nil
}

// Close closes the Redis client.
func (d *CachedDirectory) Close() error { return d.rdb.Close() }

// CacheStats reports cache hits, misses and failures.
func (d *CachedDirectory) CacheStats() (hits, misses, failures uint64) {
	return d.hits.Load(), d.misses.Load(), d.failed.Load()
}

func (d *CachedDirectory) key(s store.SessionID) string { return d.cfg.Prefix + hex.EncodeToString(s) }

func encodeEntry(e Entry) string {
	return e.Owner + "\x00" + e.Generation + "\x00" + e.Addr + "\x00" + strconv.FormatInt(int64(e.ExpiresAt), 10)
}

func decodeEntry(s store.SessionID, v string) (Entry, bool) {
	f := strings.Split(v, "\x00")
	if len(f) != 4 {
		return Entry{}, false
	}
	exp, err := strconv.ParseInt(f[3], 10, 64)
	if err != nil {
		return Entry{}, false
	}
	return Entry{Session: s, Owner: f[0], Generation: f[1], Addr: f[2], ExpiresAt: store.UnixMillis(exp)}, true
}

// ttlFor is the cache TTL of an entry: until its claim expiry, capped.
func (d *CachedDirectory) ttlFor(e Entry, now store.UnixMillis) time.Duration {
	left := time.Duration(int64(e.ExpiresAt)-int64(now)) * time.Millisecond
	return max(min(left, d.cfg.MaxTTL), time.Millisecond)
}

func (d *CachedDirectory) ctx(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(parent, d.cfg.OpTimeout)
}

func (d *CachedDirectory) fail(op string, err error) {
	if d.failed.Add(1)%100 == 1 {
		d.cfg.Logger.Warn("redis directory cache unavailable; using the authority", "op", op, "error", err)
	}
}

func (d *CachedDirectory) Claim(ctx context.Context, claims []Entry) error {
	if err := d.auth.Claim(ctx, claims); err != nil {
		return err
	}
	if len(claims) == 0 {
		return nil
	}
	now := store.UnixMillis(time.Now().UnixMilli())
	cctx, cancel := d.ctx(ctx)
	defer cancel()
	_, err := d.rdb.Pipelined(cctx, func(p redis.Pipeliner) error {
		for _, c := range claims {
			p.Set(cctx, d.key(c.Session), encodeEntry(c), d.ttlFor(c, now))
		}
		return nil
	})
	if err != nil {
		d.fail("claim", err)
		d.mu.Lock()
		for _, c := range claims {
			d.dirty[string(c.Session)] = c
		}
		d.mu.Unlock()
	}
	return nil
}

// renewScript extends a cached claim only while it is still (owner, gen).
var renewScript = redis.NewScript(`
local v = redis.call('GET', KEYS[1])
if v and string.sub(v, 1, string.len(ARGV[1])) == ARGV[1] then
  redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
  return 1
end
return 0`)

// releaseScript deletes a cached claim only while it is still (owner, gen).
var releaseScript = redis.NewScript(`
local v = redis.call('GET', KEYS[1])
if v and string.sub(v, 1, string.len(ARGV[1])) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0`)

// fillScript caches an authoritative read only if no claim is cached, so a
// fill racing a newer claim never replaces it.
var fillScript = redis.NewScript(`return redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2], 'NX')`)

func (d *CachedDirectory) Renew(ctx context.Context, owner string, gens map[string]string, now store.UnixMillis, ttl int64) ([]store.SessionID, error) {
	renewed, err := d.auth.Renew(ctx, owner, gens, now, ttl)
	if err != nil {
		return nil, err
	}
	d.repair(ctx, owner, gens, now)
	cctx, cancel := d.ctx(ctx)
	defer cancel()
	_, err = d.rdb.Pipelined(cctx, func(p redis.Pipeliner) error {
		for _, s := range renewed {
			gen, ok := gens[string(s)]
			if !ok {
				continue
			}
			e := Entry{Session: s, Owner: owner, Generation: gen, ExpiresAt: now + store.UnixMillis(ttl)}
			e.Addr = "" // address is not needed by readers that compare identity
			renewScript.Run(cctx, p, []string{d.key(s)}, owner+"\x00"+gen+"\x00", encodeEntry(e), d.ttlFor(e, now).Milliseconds())
		}
		return nil
	})
	if err != nil && !errors.Is(err, redis.Nil) {
		d.fail("renew", err)
	}
	return renewed, nil
}

// repair rewrites claims whose cache write failed, if they are still ours.
func (d *CachedDirectory) repair(ctx context.Context, owner string, gens map[string]string, now store.UnixMillis) {
	d.mu.Lock()
	var todo []Entry
	for k, e := range d.dirty {
		if e.Owner == owner && gens[k] != e.Generation {
			delete(d.dirty, k) // superseded or released
			continue
		}
		todo = append(todo, e)
	}
	d.mu.Unlock()
	if len(todo) == 0 {
		return
	}
	cctx, cancel := d.ctx(ctx)
	defer cancel()
	_, err := d.rdb.Pipelined(cctx, func(p redis.Pipeliner) error {
		for _, e := range todo {
			e.ExpiresAt = max(e.ExpiresAt, now)
			p.Set(cctx, d.key(e.Session), encodeEntry(e), d.ttlFor(e, now))
		}
		return nil
	})
	if err != nil {
		d.fail("repair", err)
		return
	}
	d.mu.Lock()
	for _, e := range todo {
		if cur, ok := d.dirty[string(e.Session)]; ok && cur.Generation == e.Generation {
			delete(d.dirty, string(e.Session))
		}
	}
	d.mu.Unlock()
}

func (d *CachedDirectory) Release(ctx context.Context, s store.SessionID, owner, gen string) error {
	err := d.auth.Release(ctx, s, owner, gen)
	cctx, cancel := d.ctx(ctx)
	defer cancel()
	if cerr := releaseScript.Run(cctx, d.rdb, []string{d.key(s)}, owner+"\x00"+gen+"\x00").Err(); cerr != nil && !errors.Is(cerr, redis.Nil) {
		d.fail("release", cerr)
	}
	d.mu.Lock()
	if e, ok := d.dirty[string(s)]; ok && e.Generation == gen {
		delete(d.dirty, string(s))
	}
	d.mu.Unlock()
	return err
}

// Lookup serves from the cache (one MGET) and reads misses from the
// authority in one batch, filling the cache with NX.
func (d *CachedDirectory) Lookup(ctx context.Context, sessions []store.SessionID, now store.UnixMillis) (map[string]Entry, error) {
	out := map[string]Entry{}
	if len(sessions) == 0 {
		return out, nil
	}
	keys := make([]string, len(sessions))
	for i, s := range sessions {
		keys[i] = d.key(s)
	}
	cctx, cancel := d.ctx(ctx)
	vals, err := d.rdb.MGet(cctx, keys...).Result()
	cancel()
	if err != nil {
		d.fail("lookup", err)
		return d.auth.LookupAuthoritative(ctx, sessions, now)
	}
	var missing []store.SessionID
	for i, v := range vals {
		str, ok := v.(string)
		if ok {
			if e, ok := decodeEntry(sessions[i], str); ok && e.ExpiresAt > now {
				out[string(sessions[i])] = e
				d.hits.Add(1)
				continue
			}
		}
		d.misses.Add(1)
		missing = append(missing, sessions[i])
	}
	if len(missing) == 0 {
		return out, nil
	}
	auth, err := d.auth.LookupAuthoritative(ctx, missing, now)
	if err != nil {
		return nil, err
	}
	fctx, cancel := d.ctx(ctx)
	defer cancel()
	_, ferr := d.rdb.Pipelined(fctx, func(p redis.Pipeliner) error {
		for k, e := range auth {
			out[k] = e
			fillScript.Run(fctx, p, []string{d.key(e.Session)}, encodeEntry(e), d.ttlFor(e, now).Milliseconds())
		}
		return nil
	})
	if ferr != nil && !errors.Is(ferr, redis.Nil) {
		d.fail("fill", ferr)
	}
	return out, nil
}

// LookupAuthoritative bypasses the cache and evicts the cached entries of
// the sessions read (a stale route was suspected). Evicting rather than
// rewriting can never replace a newer claim; the next read refills.
func (d *CachedDirectory) LookupAuthoritative(ctx context.Context, sessions []store.SessionID, now store.UnixMillis) (map[string]Entry, error) {
	out, err := d.auth.LookupAuthoritative(ctx, sessions, now)
	if err != nil {
		return nil, err
	}
	var stale []string
	for _, s := range sessions {
		stale = append(stale, d.key(s))
	}
	if len(stale) > 0 {
		cctx, cancel := d.ctx(ctx)
		defer cancel()
		if cerr := d.rdb.Del(cctx, stale...).Err(); cerr != nil {
			d.fail("evict", cerr)
		}
	}
	return out, nil
}
