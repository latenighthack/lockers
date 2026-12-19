package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"syscall"

	"github.com/latenighthack/lockers/go/internal/push"
	"github.com/latenighthack/lockers/go/internal/testhooks"
)

// Test-only environment hooks (process crash and recovery tests):
//
//	LOCKERS_TEST_CRASH_AFTER_COMMIT=<prefix>  SIGKILL this process right after
//	    the first COMMIT that made work due in a partition starting with
//	    <prefix> ("1" = any partition), before any wake is dispatched.
//	LOCKERS_TEST_PUSH_SINK_LOG=<path>         append one JSON line per dev
//	    push sink attempt to <path> (attempts survive restarts).
const (
	envCrashAfterCommit = "LOCKERS_TEST_CRASH_AFTER_COMMIT"
	envPushSinkLog      = "LOCKERS_TEST_PUSH_SINK_LOG"
)

// sinkLogLine is one recorded dev sink attempt. It carries no session or
// registration identifiers.
type sinkLogLine struct {
	Backend string `json:"backend"`
	Title   string `json:"title"`
	Body    string `json:"body"`
	Attempt int    `json:"attempt"`
}

func installTestHooks() {
	if prefix := os.Getenv(envCrashAfterCommit); prefix != "" {
		testhooks.AfterCommit = func(parts []string) {
			for _, p := range parts {
				if prefix == "1" || strings.HasPrefix(p, prefix) {
					fmt.Fprintf(os.Stderr, "lockersd: %s: crashing after commit (partition %s)\n", envCrashAfterCommit, p)
					_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
					select {} // never returns: the wake must not run
				}
			}
		}
	}
	if path := os.Getenv(envPushSinkLog); path != "" {
		var mu sync.Mutex
		testhooks.PushSinkScript = func(a push.SinkAttempt, n int) push.Result {
			line, _ := json.Marshal(sinkLogLine{Backend: a.Backend.Tag(), Title: a.Push.GetTitle(), Body: a.Push.GetBody(), Attempt: n})
			mu.Lock()
			defer mu.Unlock()
			f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
			if err == nil {
				_, _ = f.Write(append(line, '\n'))
				_ = f.Sync()
				_ = f.Close()
			}
			return push.Result{Kind: push.Accepted}
		}
	}
}
