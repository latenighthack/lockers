package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	"github.com/latenighthack/lockers/go/internal/pgtest"
	"github.com/latenighthack/lockers/go/internal/testkit"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

// buildLockersd compiles this command once per test binary.
func buildLockersd(t *testing.T) string {
	t.Helper()
	binOnce.Do(func() {
		dir, err := os.MkdirTemp("", "lockersd-bin-")
		if err != nil {
			binErr = err
			return
		}
		binPath = filepath.Join(dir, "lockersd")
		out, err := exec.Command("go", "build", "-o", binPath, ".").CombinedOutput()
		if err != nil {
			binErr = fmt.Errorf("go build: %v\n%s", err, out)
		}
	})
	if binErr != nil {
		t.Fatal(binErr)
	}
	return binPath
}

type proc struct {
	cmd    *exec.Cmd
	base   string
	done   chan struct{}
	stderr *bytes.Buffer
	err    error
}

// start runs lockersd on storage/dsn with extra environment and waits for
// its listen address.
func start(t *testing.T, bin, storage, dsn string, env ...string) *proc {
	t.Helper()
	cmd := exec.Command(bin, "--listen", "127.0.0.1:0", "--storage", storage, "--dsn", dsn)
	cmd.Env = append(os.Environ(), env...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	p := &proc{cmd: cmd, done: make(chan struct{}), stderr: &bytes.Buffer{}}
	cmd.Stderr = p.stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	addr := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			if a, ok := strings.CutPrefix(sc.Text(), "LISTENING "); ok {
				addr <- a
			}
		}
		_, _ = io.Copy(io.Discard, stdout)
	}()
	go func() {
		p.err = cmd.Wait()
		close(p.done)
	}()
	t.Cleanup(func() {
		select {
		case <-p.done:
		default:
			_ = cmd.Process.Signal(syscall.SIGTERM)
			select {
			case <-p.done:
			case <-time.After(10 * time.Second):
				_ = cmd.Process.Kill()
				<-p.done
			}
		}
	})
	select {
	case a := <-addr:
		p.base = "http://" + a
	case <-p.done:
		t.Fatalf("lockersd exited before listening: %v\n%s", p.err, p.stderr)
	case <-time.After(30 * time.Second):
		t.Fatalf("lockersd did not start\n%s", p.stderr)
	}
	return p
}

// waitKilled waits until the process died of SIGKILL (the crash hook).
func (p *proc) waitKilled(t *testing.T) {
	t.Helper()
	select {
	case <-p.done:
	case <-time.After(20 * time.Second):
		t.Fatalf("lockersd did not crash\n%s", p.stderr)
	}
	var ee *exec.ExitError
	if !errors.As(p.err, &ee) {
		t.Fatalf("lockersd exited with %v, want SIGKILL\n%s", p.err, p.stderr)
	}
	ws, ok := ee.Sys().(syscall.WaitStatus)
	if !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Fatalf("lockersd exit %v, want SIGKILL\n%s", p.err, p.stderr)
	}
	if !strings.Contains(p.stderr.String(), "crashing after commit") {
		t.Fatalf("crash hook did not fire\n%s", p.stderr)
	}
}

func storageDSN(t *testing.T, storage string) string {
	if storage == "sqlite" {
		return filepath.Join(t.TempDir(), "lockers.db")
	}
	return pgtest.DSN(t)
}

func randomBytes(n int) []byte {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return b
}

// collect gathers every event for locker the session receives on one
// WatchSession (Open replay plus live frames) until quiet, acking them.
func collect(t *testing.T, ctx context.Context, s *testkit.WireSession, base string, locker []byte) []*commonv1.Event {
	t.Helper()
	w, err := s.Open(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	all := append([]*commonv1.Event(nil), w.Queued...)
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		wait := 1500 * time.Millisecond
		if len(all) == 0 {
			wait = 5 * time.Second
		}
		evs, err := w.Events(wait)
		if err != nil {
			t.Fatal(err)
		}
		if len(evs) == 0 {
			if len(all) > 0 {
				break
			}
			continue
		}
		all = append(all, evs...)
	}
	if len(all) > 0 {
		if err := w.AckWait(10*time.Second, all...); err != nil {
			t.Fatal(err)
		}
	}
	var out []*commonv1.Event
	for _, e := range all {
		if bytes.Equal(e.GetLocker().GetLockerId().GetRawValue(), locker) {
			out = append(out, e)
		}
	}
	return out
}

// TestCrashBetweenCommitAndWake kills lockersd (SIGKILL) right after the
// commit that created delivery work for an offline session, before any wake,
// then restarts it on the same storage: startup recovery delivers the event,
// and the session receives it exactly once on WatchSession.
func TestCrashBetweenCommitAndWake(t *testing.T) {
	bin := buildLockersd(t)
	for _, storage := range []string{"sqlite", "postgres"} {
		t.Run(storage, func(t *testing.T) {
			dsn := storageDSN(t, storage)
			ctx := context.Background()
			p := start(t, bin, storage, dsn, envCrashAfterCommit+"=standalone")

			room, locker := randomBytes(16), randomBytes(8)
			s := testkit.NewWireSession(t)
			w, err := s.Create(ctx, p.base)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.Subscribe(t, ctx, p.base, room, 1, time.Now()); err != nil {
				t.Fatal(err)
			}
			w.Close() // offline: delivery goes to the inbox

			// The write commits, then the process dies before waking delivery.
			if resp, err := testkit.PostLocker(ctx, p.base, room, locker, 0, []byte("survives"), randomBytes(16), nil); err == nil {
				t.Fatalf("write answered %v; the process should have died before replying", resp)
			}
			p.waitKilled(t)

			p2 := start(t, bin, storage, dsn)
			evs := collect(t, ctx, s, p2.base, locker)
			if len(evs) != 1 {
				t.Fatalf("session received %d copies of the event, want exactly 1", len(evs))
			}
			if got := string(evs[0].GetLocker().GetLocker().GetOpen().GetEncodedPayload()); got != "survives" || evs[0].GetLocker().GetVersion() != 1 {
				t.Fatalf("event %v", evs[0])
			}
			// Nothing comes back on a later stream either.
			if again := collectQuiet(t, ctx, s, p2.base, locker); len(again) != 0 {
				t.Fatalf("event redelivered after ack: %d", len(again))
			}
		})
	}
}

// collectQuiet opens a stream and returns events for locker seen within a
// short window (expected none).
func collectQuiet(t *testing.T, ctx context.Context, s *testkit.WireSession, base string, locker []byte) []*commonv1.Event {
	t.Helper()
	w, err := s.Open(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	all := append([]*commonv1.Event(nil), w.Queued...)
	evs, err := w.Events(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	all = append(all, evs...)
	var out []*commonv1.Event
	for _, e := range all {
		if bytes.Equal(e.GetLocker().GetLockerId().GetRawValue(), locker) {
			out = append(out, e)
		}
	}
	return out
}

func sinkLines(t *testing.T, path string) []sinkLogLine {
	t.Helper()
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var out []sinkLogLine
	for _, l := range bytes.Split(bytes.TrimSpace(b), []byte("\n")) {
		if len(l) == 0 {
			continue
		}
		var line sinkLogLine
		if err := json.Unmarshal(l, &line); err != nil {
			t.Fatal(err)
		}
		out = append(out, line)
	}
	return out
}

// TestCrashBetweenPushCommitAndWake kills lockersd right after the delivery
// commit that enqueued push work for an offline session with a push
// registration, before the push worker is woken. After a restart the dev
// sink records exactly one attempt (across both processes), and the session
// still receives the event exactly once.
func TestCrashBetweenPushCommitAndWake(t *testing.T) {
	bin := buildLockersd(t)
	for _, storage := range []string{"sqlite", "postgres"} {
		t.Run(storage, func(t *testing.T) {
			dsn := storageDSN(t, storage)
			sinkLog := filepath.Join(t.TempDir(), "sink.jsonl")
			ctx := context.Background()
			p := start(t, bin, storage, dsn, envCrashAfterCommit+"=push/", envPushSinkLog+"="+sinkLog)

			room, locker := randomBytes(16), randomBytes(8)
			s := testkit.NewWireSession(t)
			w, err := s.Create(ctx, p.base)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.Subscribe(t, ctx, p.base, room, 1, time.Now()); err != nil {
				t.Fatal(err)
			}
			if err := s.RegisterPush(t, ctx, p.base, "fcm-token", 1, time.Now()); err != nil {
				t.Fatal(err)
			}
			w.Close()

			// The write itself commits and replies (or races the crash);
			// delivery then commits the inbox row and the push work, and the
			// process dies before the push worker wakes.
			note := &commonv1.Notification{Push: &commonv1.Push{Title: "crash-title", Body: "crash-body"}}
			_, _ = testkit.PostLocker(ctx, p.base, room, locker, 0, []byte("pushed"), randomBytes(16), note)
			p.waitKilled(t)
			if n := len(sinkLines(t, sinkLog)); n != 0 {
				t.Fatalf("push sent before the crash: %d attempts", n)
			}

			p2 := start(t, bin, storage, dsn, envPushSinkLog+"="+sinkLog)
			deadline := time.Now().Add(20 * time.Second)
			for len(sinkLines(t, sinkLog)) == 0 && time.Now().Before(deadline) {
				time.Sleep(50 * time.Millisecond)
			}
			time.Sleep(1500 * time.Millisecond) // a duplicate would show up here
			lines := sinkLines(t, sinkLog)
			if len(lines) != 1 || lines[0].Title != "crash-title" || lines[0].Body != "crash-body" || lines[0].Attempt != 1 {
				t.Fatalf("sink attempts %+v, want exactly one", lines)
			}
			if evs := collect(t, ctx, s, p2.base, locker); len(evs) != 1 {
				t.Fatalf("session received %d copies of the event, want exactly 1", len(evs))
			}
		})
	}
}

var (
	binOnce sync.Once
	binPath string
	binErr  error
)
