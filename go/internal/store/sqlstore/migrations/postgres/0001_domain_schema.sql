-- Lockers domain schema v1. Times are BIGINT unix milliseconds; see docs/go/STORE-DESIGN.md §3.
CREATE TABLE sessions (
  session_id        BYTEA NOT NULL PRIMARY KEY,
  next_key_material BYTEA NOT NULL,
  authorized_key    BYTEA NOT NULL
);
CREATE TABLE revoked_sessions (
  session_id       BYTEA NOT NULL PRIMARY KEY,
  verification_key BYTEA NOT NULL
);
CREATE TABLE used_proofs (
  identity   BYTEA NOT NULL PRIMARY KEY,
  session_id BYTEA NOT NULL,
  expires_at BIGINT NOT NULL
);
CREATE INDEX used_proofs_session ON used_proofs(session_id, expires_at);
CREATE INDEX used_proofs_expiry ON used_proofs(expires_at);

CREATE TABLE rooms (
  room_id            BYTEA NOT NULL PRIMARY KEY,
  seq                BIGINT NOT NULL DEFAULT 0,
  enforce_membership BOOLEAN NOT NULL DEFAULT FALSE,
  locker_count       BIGINT NOT NULL DEFAULT 0,
  lock_count         BIGINT NOT NULL DEFAULT 0
);
CREATE TABLE lockers (
  room_id   BYTEA NOT NULL,
  keyspace  BIGINT NOT NULL,
  locker_id BYTEA NOT NULL,
  value     BYTEA NOT NULL,
  version   BIGINT NOT NULL CHECK (version >= 1),
  deleted   BOOLEAN NOT NULL,
  seq       BIGINT NOT NULL,
  PRIMARY KEY (room_id, keyspace, locker_id)
);
CREATE TABLE locks (
  room_id    BYTEA NOT NULL,
  scope_kind BIGINT NOT NULL,
  keyspace   BIGINT NOT NULL,
  locker_id  BYTEA NOT NULL,
  version    BIGINT NOT NULL,
  locked     BOOLEAN NOT NULL,
  state      BYTEA NOT NULL,
  PRIMARY KEY (room_id, scope_kind, keyspace, locker_id)
);
CREATE TABLE write_outcomes (
  room_id      BYTEA NOT NULL,
  op_id        BYTEA NOT NULL,
  digest       BYTEA NOT NULL,
  outcome      BYTEA NOT NULL,
  room_seq     BIGINT NOT NULL,
  committed_at BIGINT NOT NULL,
  expires_at   BIGINT NOT NULL,
  PRIMARY KEY (room_id, op_id)
);
CREATE INDEX write_outcomes_expiry ON write_outcomes(expires_at);
CREATE TABLE capacity (
  family TEXT NOT NULL,
  stripe BIGINT NOT NULL,
  value  BIGINT NOT NULL,
  PRIMARY KEY (family, stripe)
);

CREATE TABLE subscriptions (
  session_id BYTEA NOT NULL,
  room_id    BYTEA NOT NULL,
  since_seq  BIGINT NOT NULL,
  PRIMARY KEY (session_id, room_id)
);
CREATE INDEX subscriptions_room ON subscriptions(room_id, session_id);
CREATE TABLE subscription_intents (
  session_id BYTEA NOT NULL,
  room_id    BYTEA NOT NULL,
  revision   BIGINT NOT NULL,
  subscribed BOOLEAN NOT NULL,
  PRIMARY KEY (session_id, room_id)
);
CREATE TABLE room_members (
  room_id    BYTEA NOT NULL,
  session_id BYTEA NOT NULL,
  PRIMARY KEY (room_id, session_id)
);
CREATE INDEX room_members_session ON room_members(session_id);

CREATE TABLE inbox (
  session_id  BYTEA NOT NULL,
  seq         BIGINT NOT NULL,
  event_id    BYTEA NOT NULL,
  room_id     BYTEA NOT NULL,
  payload     BYTEA NOT NULL,
  bytes       BIGINT NOT NULL,
  accepted_at BIGINT NOT NULL,
  PRIMARY KEY (session_id, seq, event_id)
);
CREATE UNIQUE INDEX inbox_identity ON inbox(session_id, event_id);
CREATE INDEX inbox_room ON inbox(session_id, room_id);
CREATE TABLE inbox_receipts (
  session_id BYTEA NOT NULL,
  event_id   BYTEA NOT NULL,
  digest     BYTEA NOT NULL,
  expires_at BIGINT NOT NULL,
  PRIMARY KEY (session_id, event_id)
);
CREATE INDEX inbox_receipts_expiry ON inbox_receipts(expires_at);
CREATE TABLE inbox_ledger (
  session_id BYTEA NOT NULL PRIMARY KEY,
  events     BIGINT NOT NULL,
  bytes      BIGINT NOT NULL,
  receipts   BIGINT NOT NULL
);

CREATE TABLE work (
  kind          TEXT NOT NULL,
  work_id       BYTEA NOT NULL,
  ord           BIGINT NOT NULL,
  part          TEXT NOT NULL,
  lane          BYTEA NOT NULL,
  lane_key      BYTEA NOT NULL,
  room_id       BYTEA NOT NULL,
  seq           BIGINT NOT NULL,
  session_id    BYTEA NOT NULL,
  payload       BYTEA,
  digest        BYTEA NOT NULL,
  cause         TEXT NOT NULL,
  state         BIGINT NOT NULL,
  attempts      BIGINT NOT NULL DEFAULT 0,
  max_attempts  BIGINT NOT NULL,
  not_before    BIGINT NOT NULL,
  deadline      BIGINT NOT NULL,
  lease_owner   TEXT NOT NULL DEFAULT '',
  lease_token   TEXT NOT NULL DEFAULT '',
  lease_until   BIGINT NOT NULL DEFAULT 0,
  ready_at      BIGINT,
  cursor_pos    BYTEA,
  parked_reason TEXT NOT NULL DEFAULT '',
  last_error    TEXT NOT NULL DEFAULT '',
  retain_for    BIGINT NOT NULL,
  created_at    BIGINT NOT NULL,
  completed_at  BIGINT NOT NULL DEFAULT 0,
  PRIMARY KEY (kind, work_id)
);
CREATE UNIQUE INDEX work_ord ON work(ord);
CREATE INDEX work_lane ON work(kind, lane_key, ord) WHERE state IN (1, 2);
CREATE INDEX work_due ON work(part, ready_at, ord) WHERE ready_at IS NOT NULL;
CREATE INDEX work_parked ON work(kind, work_id) WHERE state = 4;
CREATE INDEX work_expiry ON work((completed_at + retain_for)) WHERE state = 3;
CREATE INDEX work_session ON work(session_id) WHERE length(session_id) > 0;
CREATE TABLE work_lanes (
  kind     TEXT NOT NULL,
  lane_key BYTEA NOT NULL,
  retained BIGINT NOT NULL,
  PRIMARY KEY (kind, lane_key)
);

CREATE TABLE partition_owners (
  part       TEXT NOT NULL PRIMARY KEY,
  node_id    TEXT NOT NULL,
  node_addr  TEXT NOT NULL,
  epoch      BIGINT NOT NULL,
  expires_at BIGINT NOT NULL
);
CREATE INDEX partition_owners_node ON partition_owners(node_id);
CREATE TABLE session_gateways (
  session_id BYTEA NOT NULL PRIMARY KEY,
  node_id    TEXT NOT NULL,
  node_addr  TEXT NOT NULL,
  attachment TEXT NOT NULL,
  expires_at BIGINT NOT NULL
);
CREATE INDEX session_gateways_node ON session_gateways(node_id);
CREATE TABLE push_registrations (
  session_id   BYTEA NOT NULL,
  backend      BIGINT NOT NULL,
  registration BYTEA NOT NULL,
  PRIMARY KEY (session_id, backend)
);
CREATE TABLE push_credentials (
  session_id  BYTEA NOT NULL,
  backend     BIGINT NOT NULL,
  revision    BIGINT NOT NULL,
  digest      BYTEA NOT NULL,
  registered  BOOLEAN NOT NULL,
  invalidated BOOLEAN NOT NULL,
  PRIMARY KEY (session_id, backend)
);
CREATE TABLE snapshot_leases (
  token      BYTEA NOT NULL PRIMARY KEY,
  binding    BYTEA NOT NULL,
  room_id    BYTEA NOT NULL,
  session_id BYTEA NOT NULL,
  expiry     BIGINT NOT NULL,
  bytes      BIGINT NOT NULL,
  pages      BIGINT NOT NULL
);
CREATE INDEX snapshot_leases_expiry ON snapshot_leases(expiry);
CREATE INDEX snapshot_leases_room ON snapshot_leases(room_id);
CREATE INDEX snapshot_leases_session ON snapshot_leases(session_id);
CREATE TABLE snapshot_pages (
  token      BYTEA NOT NULL,
  page_index BIGINT NOT NULL,
  page       BYTEA NOT NULL,
  PRIMARY KEY (token, page_index)
);

CREATE SEQUENCE lockers_work_ord;
