# Go port baseline

| Item | Value |
|---|---|
| Kotlin reference commit | `b7c2f389daf4a37dc1ae5e9879629bc4d84e9899` |
| ktbuf Go module | `github.com/latenighthack/ktbuf/go v0.0.0-20261214030919-25b66e625e18` (revision `25b66e625e18`, same as slowpostd) |
| Descriptor set SHA-256 | `abc3a83f087fcf6b0db7cc79987fa64af9b5db4deacdc5985b0beeb9980e5cba` |
| Generators | protoc 36.2, protoc-gen-go v1.36.12, protoc-gen-go-grpc v1.6.1 |

The descriptor set is `protoc -I proto --include_imports --descriptor_set_out` over the protos below, sorted by path.
`scripts/check-gen.sh` regenerates `gen/`, diffs it and compares this hash. Protos are never edited; Go import paths come from `M` mappings in `scripts/gen.sh`.

## Protos
- `broadcast/v1/broadcast_admin_service.proto`
- `cluster/v1/cluster_service.proto`
- `common/v1/model.proto`
- `example/v1/example.proto`
- `push/v1/model.proto`
- `push/v1/push_admin_service.proto`
- `push/v1/push_gateway_service.proto`
- `push/v1/push_service.proto`
- `room/v1/model.proto`
- `room/v1/room_service.proto`
- `session/v1/model.proto`
- `session/v1/session_gateway_service.proto`
- `session/v1/session_service.proto`
- `storage/v1/connector_storage.proto`
- `storage/v1/server_storage.proto`
- `storage/v2/server_agent_work.proto`
- `storage/v2/server_outbox_metadata.proto`
- `storage/v2/server_push_credential.proto`
- `storage/v2/server_push_work.proto`

Descriptor history: `860833ed…932d` was the pinned Kotlin baseline. `2f00cdc1…99c1` adds the owner-only read
policy fields (additive, wire-compatible): `common.v1.OwnerAttestation`; `owner_attestation = 21` on
`SubscriptionRequest` and `SubscribeAndSnapshotRequest`; `session_id`/`proof`/`owner_attestation` on
`GetLockerRequest` and `GetLockersRequest` (3/4/5) and on `GetAllLockersRequest` (12/13/14). See
`docs/go/OWNER-ONLY.md`. `abc3a83f…5cba` adds `watch_challenge_version = 17` to `room.v1.CapabilitiesResponse`
(additive): the WatchSession Open challenge signing negotiation. See `internal/signing/NOTES.md` (Signing fixes).

`google/protobuf/*` is excluded and maps to google.golang.org/protobuf.

## Route mirror (from server/Server.kt, server/run Main.kt, MonolithComponent.kt)

- Public handler: Session, Room, Push + extension services/HTTP routes at `/api/{pkg}.{Service}/{Method}`; `/healthz`, `/readyz`; optional `/metrics`.
- Privileged handler (Kotlin admin port): PushAdmin, BroadcastAdmin, Cluster (`x-admin-token`), SessionGateway, PushGateway, Room (`x-lockers-peer-token`).
- Max message 8 MiB (`ProtocolValidation.MAX_ENVELOPE_BYTES`). Capabilities `max_batch_bytes` = min(8 MiB, 1 MiB default locker cap).

## Open questions / wire divergences

1. **Auth rejection on privileged routes**: Kotlin does not mount admin routes when no token is configured (client sees 404) and rejects a bad token with UNAUTHENTICATED. Go always mounts them and returns UNAUTHENTICATED for both. Peer routes in Kotlin require a configured token too.
2. **Room on the peer surface**: Kotlin mounts Room on both public and peer routers. Go serves it on both handlers; the privileged copy requires the peer token.
3. **API-gateway `/ws_` paths**: the Kotlin server mounts none (only the Kotlin client can generate them). Go exposes `Config.APIGatewayPaths`, default off.
4. **CORS**: the Kotlin server installs none. Go's ktbuf allows same-origin and no-Origin requests, and `Config.AllowedOrigins` is opt-in.
5. **Capabilities store flags**: Kotlin derives `subscription_revisions` and `snapshot_paging` from the store (true for the production store). Go hard-codes true. Later store waves must honour both, or make them conditional.
6. **ktbuf error mapping**: ktbuf Go returns grpc-status in the `grpc-status` header with an HTTP 200 for status errors. Not diffed against the Kotlin ktor server for non-zero statuses. Verify in the L1 connector run.
7. **OpenTelemetry trace propagation**: Kotlin extracts traceparent for unary and WebSocket calls. Not ported.
8. **Postgres**: `Storage: postgres` returns "not implemented" until the L2 adapters land. Memory storage is in-process SQLite (shared-cache, unique per host); `HostDeps.Dialect` reports `sqlite` for it.
9. **Kotlin extension surface**: `ServerExtension` has `install(Routing)`, `start(scope)` and `stop`. The Go `Extension` maps these to `Registrar.HTTP`, `Start` and `Stop`.
