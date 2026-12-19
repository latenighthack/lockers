// Package testhooks holds process-wide hooks that test roots (lockersd under
// LOCKERS_TEST_* environment variables) install before building a host. They
// are nil in production and never part of the public API.
package testhooks

import "github.com/latenighthack/lockers/go/internal/push"

var (
	// AfterCommit, when set, runs right after a successful COMMIT that made
	// work due in partitions, before any wake (crash-between-commit-and-wake
	// tests kill the process here).
	AfterCommit func(partitions []string)
	// PushSinkScript, when set, is installed as every dev push sink's Script
	// (to record attempts outside the process).
	PushSinkScript func(a push.SinkAttempt, n int) push.Result
)
