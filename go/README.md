# Lockers in Go

Embeddable Go port of the Lockers server (Kotlin remains the protocol reference; see `BASELINE.md` and `../docs/go/PLAN.md`).

- `lockers/` — public host API: `New`, `Register`, `Open`, `Handler`, `PrivilegedHandler`, `Ready`, `Shutdown`; `Extension`, `Registrar`, `HostDeps`.
- `lockerstest/` — `lockerstest.Start(t, opts...)` boots an in-memory host with a fake clock. `lockerstest.WaitIdle(ctx, host)` waits until the host's background work (delivery, push, room agents, expiry) is quiescent.
- `cmd/lockersd/` — thin dev root: `lockersd --listen 127.0.0.1:0 --storage memory`; prints `LISTENING <addr>` when ready, exits on SIGTERM.
- `gen/` — generated protobuf/grpc (checked in; never hand-edit).

```sh
make gen        # regenerate gen/ from ../proto (protos are not modified)
make check-gen  # regenerate and diff; also checks the BASELINE.md descriptor hash
make test       # go vet + go test -race
```

Every public and privileged RPC is implemented; parity with the Kotlin server, and the remaining divergences, are tracked in `../docs/go/PARITY.md`. Release notes: `../docs/releases/`.

`cmd/lockersload` drives a Kotlin or Go server over the real wire protocol (fan-out, offline catch-up, 64-item batches, paged snapshots, idle) and renders `docs/go/PERF.md` via `scripts/go-vs-kotlin-bench.sh`. Parity status: `docs/go/PARITY.md`.
