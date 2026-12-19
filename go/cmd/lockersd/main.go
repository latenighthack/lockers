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
	metricsListen := flag.String("metrics-listen", "", "Prometheus /metrics listen address (disabled when empty)")
	flag.Parse()
	installTestHooks()
	metricsAddr = *metricsListen

	if err := run(*listen, *privListen, lockers.StorageKind(*storage), *dsn, *scratch, *adminToken, *peerToken); err != nil {
		log.Fatalf("lockersd: %v", err)
	}
}

func run(listen, privListen string, storage lockers.StorageKind, dsn string, scratch bool, adminToken, peerToken string) error {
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
		AdminToken: adminToken, PeerToken: peerToken,
	}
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
