package main

import (
	"flag"
	"strings"
	"testing"

	"github.com/latenighthack/lockers/go/lockers"
)

func parse(t *testing.T, args ...string) (lockers.Config, error) {
	t.Helper()
	fs := flag.NewFlagSet("lockersd", flag.ContinueOnError)
	build := limitFlags(fs)
	if err := fs.Parse(args); err != nil {
		t.Fatal(err)
	}
	apply, err := build()
	if err != nil {
		return lockers.Config{}, err
	}
	var cfg lockers.Config
	apply(&cfg)
	return cfg, nil
}

func TestKnobFlagsAndEnvironment(t *testing.T) {
	cfg, err := parse(t)
	if err != nil || cfg.Limits.Validate() != nil || cfg.Limits.MaxSessions != 0 {
		t.Fatalf("no flags leave the Kotlin defaults: %v %+v", err, cfg.Limits)
	}
	cfg, err = parse(t, "-max-sessions=7", "-max-reserved-session-ids=70", "-room-reads-per-sec=5", "-max-locker-bytes=2048",
		"-room-write-burst=9", "-push-concurrency=8", "-push-worker=false")
	if err != nil {
		t.Fatal(err)
	}
	l := cfg.Limits
	if l.MaxSessions != 7 || l.MaxReservedSessionIDs != 70 || l.RoomReadsPerSecond != 5 || l.MaxLockerPayloadBytes != 2048 || l.RoomWriteBurst != 9 {
		t.Fatalf("limits %+v", l)
	}
	if cfg.Push.SendConcurrencyPerBackend != 8 || !cfg.Push.WorkerDisabled {
		t.Fatalf("push %+v", cfg.Push)
	}

	// The Kotlin environment variables supply the value when no flag is given;
	// a flag wins over the environment.
	t.Setenv("LOCKERS_MAX_INBOX_EVENTS", "500")
	t.Setenv("LOCKERS_MAX_SESSION_INBOX_EVENTS", "50")
	t.Setenv("LOCKERS_ROOM_WRITES_PER_SEC", "0")
	t.Setenv("LOCKERS_MAX_SESSIONS", "11")
	cfg, err = parse(t, "-max-sessions=12")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Limits.MaxInboxEvents != 500 || cfg.Limits.MaxInboxEventsPerSession != 50 || cfg.Limits.MaxSessions != 12 {
		t.Fatalf("env/flag precedence %+v", cfg.Limits)
	}
	if cfg.Limits.RoomWritesPerSecond >= 0 {
		t.Fatalf("Kotlin LOCKERS_ROOM_WRITES_PER_SEC=0 disables the limiter, got %d", cfg.Limits.RoomWritesPerSecond)
	}
}

func TestKnobValidation(t *testing.T) {
	for name, args := range map[string][]string{
		"reserved below sessions": {"-max-sessions=10", "-max-reserved-session-ids=9"},
		"per room above 1024":     {"-max-room-subscriptions=2000"},
		"negative cpu":            {"-cpu-burst=-3"},
		"push concurrency":        {"-push-concurrency=999"},
	} {
		if _, err := parse(t, args...); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
	t.Setenv("LOCKERS_MAX_SESSIONS", "lots")
	if _, err := parse(t); err == nil || !strings.Contains(err.Error(), "LOCKERS_MAX_SESSIONS") {
		t.Fatalf("an unparsable Kotlin variable is an error naming it: %v", err)
	}
}

func TestPushFromEnv(t *testing.T) {
	t.Setenv("WEBPUSH_VAPID_PUBLIC_KEY", "pub")
	t.Setenv("WEBPUSH_VAPID_PRIVATE_KEY", "priv")
	t.Setenv("WEBPUSH_SUBJECT", "mailto:a@b.test")
	t.Setenv("WEBPUSH_ENDPOINT_HOSTS", " Push.Example.test, ,*.other.test")
	var p lockers.PushConfig
	pushFromEnv(&p)
	if !p.WebPush.Configured() || len(p.WebPush.EndpointHosts) != 2 || p.WebPush.EndpointHosts[0] != "push.example.test" {
		t.Fatalf("%+v", p.WebPush)
	}
}
