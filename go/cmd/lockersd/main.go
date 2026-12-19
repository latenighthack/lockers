// Command lockersd is a thin development and conformance root for the Go Lockers host.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/latenighthack/lockers/go/lockers"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:8080", "public listen address (host:0 picks a free port)")
	privListen := flag.String("privileged-listen", "", "admin/peer listen address (disabled when empty)")
	storage := flag.String("storage", "memory", "memory|sqlite|postgres")
	dsn := flag.String("dsn", "", "sqlite path or postgres URL (sqlite: a temporary database when empty)")
	scratch := flag.Bool("scratch-db", false, "postgres: run in a fresh database created next to --dsn and dropped on exit (test isolation)")
	adminToken := flag.String("admin-token", os.Getenv("LOCKERS_ADMIN_TOKEN"), "admin credential")
	peerToken := flag.String("peer-token", os.Getenv("LOCKERS_PEER_TOKEN"), "peer credential")
	nodeID := flag.String("node-id", os.Getenv("LOCKERS_NODE_ID"), "cluster: this node's id (enables cluster mode with --peers)")
	peers := flag.String("peers", os.Getenv("LOCKERS_PEERS"), "cluster: static roster node=host:port,... (each node's privileged listener)")
	publicAddr := flag.String("public-addr", os.Getenv("LOCKERS_PUBLIC_ADDR"), "cluster: this node's public session endpoint for redirects")
	redisURL := flag.String("redis", os.Getenv("LOCKERS_REDIS_URL"), "cluster: optional Redis/Valkey session directory cache (redis:// URL; default off)")
	leaseTTL := flag.Duration("lease-ttl", 10*time.Second, "cluster: ownership lease TTL = failure-detection deadline")
	renew := flag.Duration("renew-interval", 0, "cluster: liveness renewal cadence (default min(3s, lease-ttl/4))")
	takeover := flag.Duration("takeover-deadline", 0, "cluster: bound on a dead peer's unowned window (default lease-ttl + 2*renew-interval)")
	dirTTL := flag.Duration("directory-ttl", 0, "cluster: session gateway claim TTL (default lease-ttl)")
	workLease := flag.Duration("work-lease", 0, "cluster: delivery work lease, voided by a takeover; bounds redelivery of a claim no takeover voids (default 30s)")
	agentLease := flag.Duration("agent-work-lease", 0, "cluster: agent journal work lease, renewed while an agent runs and voided by a takeover (default 30s, within [300ms, 30s])")
	redisStale := flag.Duration("redis-max-staleness", 0, "cluster: cap on how long a Redis directory cache entry outlives its last confirmation (default min(5s, directory-ttl))")
	roomShards := flag.Int("room-shards", 0, "cluster: room shards when seeding the first shard map (default 64)")
	sessionShards := flag.Int("session-shards", 0, "cluster: session shards when seeding the first shard map (default 64)")
	metricsListen := flag.String("metrics-listen", "", "Prometheus /metrics listen address (disabled when empty)")
	ownerOnly := flag.String("owner-only-keyspaces", os.Getenv("LOCKERS_OWNER_ONLY_KEYSPACES"),
		"comma-separated int32 keyspaces that are owner-only in every room (docs/go/OWNER-ONLY.md)")
	buildKnobs := limitFlags(flag.CommandLine)
	flag.Parse()
	knobs, err := buildKnobs()
	if err != nil {
		log.Fatalf("lockersd: %v", err)
	}
	extraConfig = knobs
	policy, err := parseOwnerOnly(*ownerOnly)
	if err != nil {
		log.Fatalf("lockersd: %v", err)
	}
	accessPolicy = policy
	installTestHooks()
	metricsAddr = *metricsListen

	var cl *lockers.ClusterConfig
	if *peers != "" || *nodeID != "" {
		cl = &lockers.ClusterConfig{NodeID: *nodeID, Peers: *peers, PublicAddr: *publicAddr, Redis: *redisURL,
			LeaseTTL: *leaseTTL, RenewInterval: *renew, TakeoverDeadline: *takeover, DirectoryTTL: *dirTTL, WorkLease: *workLease,
			AgentWorkLease: *agentLease, RedisMaxStaleness: *redisStale,
			RoomShards: *roomShards, SessionShards: *sessionShards}
		if *privListen == "" {
			log.Fatalf("lockersd: cluster mode needs --privileged-listen (peer RPC)")
		}
	}
	if err := run(*listen, *privListen, lockers.StorageKind(*storage), *dsn, *scratch, *adminToken, *peerToken, cl); err != nil {
		log.Fatalf("lockersd: %v", err)
	}
}

func run(listen, privListen string, storage lockers.StorageKind, dsn string, scratch bool, adminToken, peerToken string, cl *lockers.ClusterConfig) error {
	if scratch && storage == lockers.StoragePostgres {
		scratchDSN, drop, err := scratchDB(context.Background(), dsn)
		if err != nil {
			return fmt.Errorf("scratch database: %w", err)
		}
		defer drop()
		dsn = scratchDSN
	}
	if storage == lockers.StorageSQLite && dsn == "" {
		dir, err := os.MkdirTemp("", "lockersd-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
		dsn = filepath.Join(dir, "lockers.db")
	}
	cfg := lockers.Config{
		Storage: storage, DSN: dsn, ListenAddr: listen, PrivilegedListenAddr: privListen,
		AdminToken: adminToken, PeerToken: peerToken, Cluster: cl, AccessPolicy: accessPolicy,
	}
	if extraConfig != nil {
		extraConfig(&cfg)
	}
	tp, stopTracing, err := tracingFromEnv(context.Background())
	if err != nil {
		return err
	}
	defer stopTracing()
	cfg.Telemetry.TracerProvider = tp
	stopMetrics, err := serveMetrics(metricsAddr, &cfg)
	if err != nil {
		return err
	}
	defer stopMetrics()
	host, err := lockers.New(cfg)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if err := host.Open(ctx); err != nil {
		return err
	}
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		_ = host.Shutdown(context.Background())
		return err
	}
	servers := []*http.Server{{Handler: host.Handler()}}
	go func() { _ = servers[0].Serve(ln) }()
	if privListen != "" {
		pln, err := net.Listen("tcp", privListen)
		if err != nil {
			_ = servers[0].Close()
			_ = host.Shutdown(context.Background())
			return err
		}
		ps := &http.Server{Handler: host.PrivilegedHandler()}
		servers = append(servers, ps)
		go func() { _ = ps.Serve(pln) }()
	}
	log.Printf("lockersd: storage %s", storage)
	fmt.Printf("LISTENING %s\n", ln.Addr())

	<-ctx.Done()
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, s := range servers {
		if err := s.Shutdown(sctx); err != nil {
			_ = s.Close() // hijacked websockets are not tracked by Shutdown
		}
	}
	return host.Shutdown(sctx)
}
