# Running the connector JVM suite against the Go server

The connector's JVM integration tests (`connector/src/jvmTest`) go through one seam,
`runOwnedTestWithServer` in `OwnedTestFixture.kt`. By default it starts the in-process Kotlin server
(ktbuf `TestServer` + `attachTestServices`). It can instead start an external `lockersd` process.

## How to run

```sh
LOCKERS_TEST_SERVER=go ./gradlew :connector:jvmTest
```

| Variable | Default | Meaning |
|---|---|---|
| `LOCKERS_TEST_SERVER` | `kotlin` | `kotlin` or `go` |
| `LOCKERS_GO_BIN` | `<repo>/go/bin/lockersd` | server binary |
| `LOCKERS_GO_STORAGE` | `memory` | value of `--storage` |
| `LOCKERS_GO_ARGS` | _(empty)_ | extra whitespace-separated flags appended to the command line |
| `LOCKERS_GO_LOG_DIR` | `connector/build/lockersd-logs` | per-test logs |

Each fixture runs `lockersd --listen 127.0.0.1:0 --storage $LOCKERS_GO_STORAGE`, waits (30s) for a stdout line
`LISTENING <host:port>`, points the HTTP transport at that schemeless `host:port`, and on cleanup sends SIGTERM
(then SIGKILL after 5s). stderr goes to `<LOCKERS_GO_LOG_DIR>/<Class.method>.log`, remaining stdout to `….stdout.log`.
Go-mode runs are never Gradle up-to-date (the binary is not a tracked input).

Storage runs (each fixture gets empty storage):

```sh
LOCKERS_TEST_SERVER=go LOCKERS_GO_STORAGE=sqlite ./gradlew :connector:jvmTest   # temp DB per lockersd
LOCKERS_TEST_SERVER=go LOCKERS_GO_STORAGE=postgres \
  LOCKERS_GO_ARGS="--scratch-db --dsn postgres://postgres@127.0.0.1:PORT/postgres?sslmode=disable" ./gradlew :connector:jvmTest
```

`lockersd --storage sqlite` without `--dsn` uses a temporary database removed on exit. `--scratch-db` (postgres)
creates a fresh database next to `--dsn` and drops it on exit; without it every fixture shares one database and
tests reusing fixed room ids (e.g. `ReviewExpiredRatchetTests`) see each other's state.

Notes for the Go server:
* Tests that use `server.rpcClient` (the ktbuf extension building `HttpRpcClient(serverUrl)`) work because the unstarted
  `TestServer` object is pointed at the Go port by reflection; its `serverUrl` becomes `0.0.0.0:<port>`, which reaches the
  loopback listener.
* `FastpathClientTests` and `LiveRoomHydrationTests` use `attachFastpathTestServices` (`deliveryOutboxEnabled = true`).
  In go mode they run against whatever `lockersd` defaults to; if the outbox is opt-in, pass its flag via `LOCKERS_GO_ARGS`.
* `OwnedTestFixtureTests` also runs in go mode (it only needs the transport and session).

## Kotlin-only tests (skipped in go mode)

Skipped via `runOwnedTestWithServer(..., kotlinOnly = "reason")`, which calls `assumeKotlinServer(reason)`
(a JUnit `Assume`, reported as skipped). They need the server's in-process `ServerCore`/storage or Kotlin-only hooks.

| Test | Why Kotlin-only | Go equivalent idea |
|---|---|---|
| `InlineMoveClientTests` › `signed moves reuse known authority and return their frames` | injects a Kotlin `LockerAgentRegistry` (`core.overrideAgentRegistry`) | Go test with an in-process Go agent registry/transactional agent; client side is covered by the wire-level counts (`PostLockerChange`/`GetLocker`) |
| `InlineMoveClientTests` › `a move signed with outdated authority is repaired and commits` | same | same |
| `PushRegistrationTests` › `a registered device receives a push for a subscribed update` | injects a `RecordingPushProvider` (`overridePushProviders`) | Go test with a fake push provider asserting delivery after `RegisterPush` + subscribed update; or a `lockersd` test flag that logs/records pushes |
| `ReviewDestroyReconnectTests` › `revocationClosesReconnectBeforeADelayedServerReply` | asserts on `ServerCore.sessionStore.getAllSessions()` | Go test of DestroySession against the session store, asserting no surviving session after reconnect; or an admin/debug RPC listing sessions |
| `ReviewDestroyReconnectTests` › `cancelledRevocationStaysClosedAndExplicitRetryTargetsTheSameIdentity` | same | same |
| `ReviewDestroyReconnectTests` › `committedDestroyWithLostReplyCanBeConfirmedByFreshAuthenticatedRetry` | same | same (lost-reply is client-side fault injection; the store assertion is the Go-side part) |
| `ReviewExpiredRatchetTests` › `lost committed HTTP reply recovers key after receipt removal without resurrecting old payload` | deletes write receipts directly in the server `Database` (`deleteBatch` on `WriteReceiptsDefinitionV1`) | Go storage-level test that removes receipts then replays the ratchet write |
| `ReviewNotificationContextTests` › `context authenticated partial push metadata survives live and offline replay` | polls `ServerCore.sessionInboxStore` to know offline events are stored | Go test reading the session inbox store; or have the connector test wait for reconnect/notification instead of polling the inbox so it can run on both |

## Go-only tests (skipped in kotlin mode)

Skipped via `assumeGoServer(reason)` (a JUnit `Assume`, reported as skipped against the Kotlin server). A test can
append its own `lockersd` flags with `runOwnedTestWithServer(..., goArgs = listOf(...))` (after `LOCKERS_GO_ARGS`).

| Test | Server flags | What it checks |
|---|---|---|
| `OwnerOnlyAccessTests` › `owner reads and subscribes owner-only keyspaces while another account is denied` | `--owner-only-keyspaces 2,3` | Owner-only access policy ([OWNER-ONLY.md](OWNER-ONLY.md)). The owner locks the room with an account key. A second owner device, with a `RoomReadAuthority` signing with that key, reads keyspace 2 through both the whole-room snapshot and `GetLocker`, and receives live keyspace-2 writes. Another account and an anonymous client get `PERMISSION_DENIED` on `GetLocker`; their snapshots and live delivery omit keyspace 2. |
| `OwnerOnlyAccessTests` › `owner-only reads issued before the session opens wait for it and succeed` | `--owner-only-keyspaces 2,3` | 20 iterations. A client whose session open is held back issues owner-only `GetLocker`, `GetLockers` and keyspace `getAllLockers` reads. They wait while an open-keyspace read (`requiresAttestation` false) is answered, then succeed once the session opens. A second client reads straight after creation, without `awaitConnected`, to exercise the natural race. |

## Tests whose expectations differ by server

`SigningCompatTests` runs in both modes and branches on `TestServerMode.isGo` where the Go-only signing fixes
(`go/internal/signing/NOTES.md`, "Signing fixes") make the servers answer differently: Capabilities
`watch_challenge_version` (Go 1, Kotlin 0), a deliberately mismatched Open challenge being rejected and renegotiated
without losing the session (both), connector unlocks of already-unlocked and never-locked scopes (`OK` on both), a
forged signature on such a no-op unlock (Go `SIGNATURE_INVALID`, Kotlin `OK`) and a high-S unlock signature (Go
`SIGNATURE_INVALID`, Kotlin `OK`).

If the capabilities lookup itself fails, the connector signs the raw challenge for that Open. `UNIMPLEMENTED` or
`NOT_FOUND` is cached as raw for the stream, and any other error is retried on the next Open. Reconnects never fail
on the lookup alone. A Go server will then reject the raw Open, and the stream falls back to a new session, which is
the same path an old connector takes.

Tests that do not use `runOwnedTestWithServer` (pure unit tests, fake transports) are unaffected and run in both modes.
