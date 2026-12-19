// Package pgtest gives tests a fresh PostgreSQL database each.
//
// By default it starts one ephemeral server per test binary from the local
// PostgreSQL binaries (initdb and postgres on PATH, else /opt/homebrew/bin):
// a data directory in a temp dir, fsync off, a unix socket in a short temp
// dir and no TCP listener, and pg_stat_statements preloaded when the build
// has it. With LOCKERS_PG_URL set (postgres://user:pass@host:port/db) it uses
// that server instead. Without either, tests calling DSN are skipped with the
// reason.
//
// Use Main from TestMain so the server is stopped when the package's tests
// finish:
//
//	func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }
package pgtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// EnvURL names an external server to use instead of an ephemeral one.
const EnvURL = "LOCKERS_PG_URL"

type server struct {
	admin    string // DSN of the maintenance database
	dsnFor   func(db string) string
	proc     *os.Process
	exited   <-chan struct{}
	dirs     []string
	statStmt bool
}

var (
	once    sync.Once
	srv     *server
	srvErr  error
	counter struct {
		sync.Mutex
		n int
	}
)

// Main runs the package's tests and stops the ephemeral server afterwards.
func Main(m *testing.M) int {
	code := m.Run()
	Stop()
	return code
}

// Stop shuts the ephemeral server down (no-op for LOCKERS_PG_URL).
func Stop() {
	if srv == nil {
		return
	}
	if srv.proc != nil {
		_ = srv.proc.Signal(syscall.SIGINT) // fast shutdown
		select {
		case <-srv.exited:
		case <-time.After(10 * time.Second):
			_ = srv.proc.Kill()
			<-srv.exited
		}
	}
	for _, d := range srv.dirs {
		_ = os.RemoveAll(d)
	}
	srv = nil
}

// Available starts the server if needed and reports why it is unavailable.
func Available() error {
	once.Do(func() { srv, srvErr = start() })
	return srvErr
}

// StatStatements reports whether pg_stat_statements is installed in every
// database DSN returns.
func StatStatements() bool { return Available() == nil && srv.statStmt }

// DSN creates a fresh database for t (dropped at cleanup) and returns its
// key/value or URL connection string.
func DSN(t testing.TB) string {
	t.Helper()
	if err := Available(); err != nil {
		t.Skipf("postgres unavailable: %v", err)
	}
	counter.Lock()
	counter.n++
	n := counter.n
	counter.Unlock()
	var b [4]byte
	_, _ = rand.Read(b[:])
	name := fmt.Sprintf("lockers_t%d_%s", n, hex.EncodeToString(b[:]))
	ctx := context.Background()
	if err := adminExec(ctx, `CREATE DATABASE `+name+` TEMPLATE template1`); err != nil {
		t.Fatalf("pgtest: create database: %v", err)
	}
	t.Cleanup(func() {
		if err := adminExec(context.Background(), `DROP DATABASE IF EXISTS `+name+` WITH (FORCE)`); err != nil {
			t.Logf("pgtest: drop database: %v", err)
		}
	})
	return srv.dsnFor(name)
}

func adminExec(ctx context.Context, sql string) error {
	conn, err := pgx.Connect(ctx, srv.admin)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	_, err = conn.Exec(ctx, sql)
	return err
}

func start() (*server, error) {
	if u := os.Getenv(EnvURL); u != "" {
		return external(u)
	}
	bin, err := binDir()
	if err != nil {
		return nil, err
	}
	root, err := os.MkdirTemp("", "lockers-pg-")
	if err != nil {
		return nil, err
	}
	// Unix socket paths are limited to ~104 bytes; keep the socket dir short.
	sock, err := os.MkdirTemp("/tmp", "lpg")
	if err != nil {
		_ = os.RemoveAll(root)
		return nil, err
	}
	s := &server{dirs: []string{root, sock}}
	fail := func(err error) (*server, error) {
		srv = s
		Stop()
		return nil, err
	}
	data := filepath.Join(root, "data")
	out, err := exec.Command(filepath.Join(bin, "initdb"), "-D", data, "-U", "postgres", "-A", "trust", "-E", "UTF8",
		"--no-locale", "--no-sync").CombinedOutput()
	if err != nil {
		return fail(fmt.Errorf("initdb: %v: %s", err, lastLines(out)))
	}
	port, err := freePort()
	if err != nil {
		return fail(err)
	}
	args := []string{"-D", data, "-p", fmt.Sprint(port), "-k", sock, "-c", "listen_addresses=",
		"-c", "fsync=off", "-c", "synchronous_commit=off", "-c", "full_page_writes=off", "-c", "max_connections=300"}
	s.dsnFor = func(db string) string {
		return fmt.Sprintf("host=%s port=%d user=postgres dbname=%s sslmode=disable", sock, port, db)
	}
	s.admin = s.dsnFor("postgres")
	for _, preload := range []bool{true, false} {
		a := args
		if preload {
			a = append(append([]string{}, args...), "-c", "shared_preload_libraries=pg_stat_statements")
		}
		logPath := filepath.Join(root, "postgres.log")
		logf, err := os.Create(logPath)
		if err != nil {
			return fail(err)
		}
		cmd := exec.Command(filepath.Join(bin, "postgres"), a...)
		cmd.Stdout, cmd.Stderr = logf, logf
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := cmd.Start(); err != nil {
			logf.Close()
			return fail(err)
		}
		exited := make(chan struct{})
		go func() { _ = cmd.Wait(); logf.Close(); close(exited) }()
		if err := waitReady(s.admin, exited); err != nil {
			_ = cmd.Process.Kill()
			<-exited
			if preload {
				continue // retry without pg_stat_statements
			}
			b, _ := os.ReadFile(logPath)
			return fail(fmt.Errorf("postgres did not start: %v: %s", err, lastLines(b)))
		}
		s.proc, s.exited = cmd.Process, exited
		s.statStmt = preload
		break
	}
	srv = s
	if s.statStmt {
		if err := adminExecDB(s.dsnFor("template1"), `CREATE EXTENSION IF NOT EXISTS pg_stat_statements`); err != nil {
			s.statStmt = false
		}
	}
	return s, nil
}

func adminExecDB(dsn, sql string) error {
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	_, err = conn.Exec(ctx, sql)
	return err
}

func external(raw string) (*server, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", EnvURL, err)
	}
	s := &server{dsnFor: func(db string) string {
		c := *u
		c.Path = "/" + db
		return c.String()
	}}
	s.admin = raw
	if err := waitReady(s.admin, nil); err != nil {
		return nil, fmt.Errorf("%s: %w", EnvURL, err)
	}
	var one int
	ctx := context.Background()
	if conn, err := pgx.Connect(ctx, s.admin); err == nil {
		s.statStmt = conn.QueryRow(ctx, `SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements'`).Scan(&one) == nil
		conn.Close(ctx)
	}
	return s, nil
}

func waitReady(dsn string, exited <-chan struct{}) error {
	deadline := time.Now().Add(30 * time.Second)
	var last error
	for time.Now().Before(deadline) {
		select {
		case <-exited:
			return errors.New("server exited")
		default:
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		conn, err := pgx.Connect(ctx, dsn)
		if err == nil {
			err = conn.Ping(ctx)
			conn.Close(ctx)
		}
		cancel()
		if err == nil {
			return nil
		}
		last = err
		time.Sleep(50 * time.Millisecond)
	}
	return last
}

func binDir() (string, error) {
	if p, err := exec.LookPath("initdb"); err == nil {
		dir := filepath.Dir(p)
		if _, err := os.Stat(filepath.Join(dir, "postgres")); err == nil {
			return dir, nil
		}
	}
	for _, dir := range []string{"/opt/homebrew/bin", "/usr/local/bin", "/usr/lib/postgresql/16/bin", "/usr/lib/postgresql/14/bin"} {
		_, e1 := os.Stat(filepath.Join(dir, "initdb"))
		_, e2 := os.Stat(filepath.Join(dir, "postgres"))
		if e1 == nil && e2 == nil {
			return dir, nil
		}
	}
	return "", fmt.Errorf("initdb/postgres not found on PATH or in /opt/homebrew/bin (install PostgreSQL or set %s)", EnvURL)
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

func lastLines(b []byte) string {
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	if len(lines) > 8 {
		lines = lines[len(lines)-8:]
	}
	return strings.Join(lines, "\n")
}
