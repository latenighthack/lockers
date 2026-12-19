-- Lockers domain schema v1. Times are BIGINT unix milliseconds; see docs/go/STORE-DESIGN.md §3.
CREATE TABLE sessions (
  session_id        BLOB NOT NULL PRIMARY KEY,
  next_key_material BLOB NOT NULL,
  authorized_key    BLOB NOT NULL
) WITHOUT ROWID;
CREATE TABLE revoked_sessions (
  session_id       BLOB NOT NULL PRIMARY KEY,
  verification_key BLOB NOT NULL
) WITHOUT ROWID;
CREATE TABLE used_proofs (
  identity   BLOB NOT NULL PRIMARY KEY,
  session_id BLOB NOT NULL,
  expires_at INTEGER NOT NULL
) WITHOUT ROWID;
CREATE INDEX used_proofs_session ON used_proofs(session_id, expires_at);
CREATE INDEX used_proofs_expiry ON used_proofs(expires_at);

CREATE TABLE rooms (
  room_id            BLOB NOT NULL PRIMARY KEY,
  seq                INTEGER NOT NULL DEFAULT 0,
  enforce_membership INTEGER NOT NULL DEFAULT FALSE,
  locker_count       INTEGER NOT NULL DEFAULT 0,
  lock_count         INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;
CREATE TABLE lockers (
  room_id   BLOB NOT NULL,
  keyspace  INTEGER NOT NULL,
  locker_id BLOB NOT NULL,
  value     BLOB NOT NULL,
  version   INTEGER NOT NULL CHECK (version >= 1),
  deleted   INTEGER NOT NULL,
  seq       INTEGER NOT NULL,
  PRIMARY KEY (room_id, keyspace, locker_id)
) WITHOUT ROWID;
CREATE TABLE locks (
  room_id    BLOB NOT NULL,
  scope_kind INTEGER NOT NULL,
  keyspace   INTEGER NOT NULL,
  locker_id  BLOB NOT NULL,
  version    INTEGER NOT NULL,
  locked     INTEGER NOT NULL,
  state      BLOB NOT NULL,
  PRIMARY KEY (room_id, scope_kind, keyspace, locker_id)
) WITHOUT ROWID;
CREATE TABLE write_outcomes (
  room_id      BLOB NOT NULL,
  op_id        BLOB NOT NULL,
  digest       BLOB NOT NULL,
  outcome      BLOB NOT NULL,
  room_seq     INTEGER NOT NULL,
  committed_at INTEGER NOT NULL,
  expires_at   INTEGER NOT NULL,
  PRIMARY KEY (room_id, op_id)
) WITHOUT ROWID;
CREATE INDEX write_outcomes_expiry ON write_outcomes(expires_at);
CREATE TABLE capacity (
  family TEXT NOT NULL,
  stripe INTEGER NOT NULL,
  value  INTEGER NOT NULL,
  PRIMARY KEY (family, stripe)
) WITHOUT ROWID;

CREATE TABLE subscriptions (
  session_id BLOB NOT NULL,
  room_id    BLOB NOT NULL,
  since_seq  INTEGER NOT NULL,
  PRIMARY KEY (session_id, room_id)
) WITHOUT ROWID;
CREATE INDEX subscriptions_room ON subscriptions(room_id, session_id);
CREATE TABLE subscription_intents (
  session_id BLOB NOT NULL,
  room_id    BLOB NOT NULL,
  revision   INTEGER NOT NULL,
  subscribed INTEGER NOT NULL,
  PRIMARY KEY (session_id, room_id)
) WITHOUT ROWID;
CREATE TABLE room_members (
  room_id    BLOB NOT NULL,
  session_id BLOB NOT NULL,
  PRIMARY KEY (room_id, session_id)
) WITHOUT ROWID;
CREATE INDEX room_members_session ON room_members(session_id);

CREATE TABLE inbox (
  session_id  BLOB NOT NULL,
  seq         INTEGER NOT NULL,
  event_id    BLOB NOT NULL,
  room_id     BLOB NOT NULL,
  payload     BLOB NOT NULL,
  bytes       INTEGER NOT NULL,
  accepted_at INTEGER NOT NULL,
  PRIMARY KEY (session_id, seq, event_id)
) WITHOUT ROWID;
CREATE UNIQUE INDEX inbox_identity ON inbox(session_id, event_id);
CREATE INDEX inbox_room ON inbox(session_id, room_id);
CREATE TABLE inbox_receipts (
  session_id BLOB NOT NULL,
  event_id   BLOB NOT NULL,
  digest     BLOB NOT NULL,
  expires_at INTEGER NOT NULL,
  PRIMARY KEY (session_id, event_id)
) WITHOUT ROWID;
CREATE INDEX inbox_receipts_expiry ON inbox_receipts(expires_at);
CREATE TABLE inbox_ledger (
  session_id BLOB NOT NULL PRIMARY KEY,
  events     INTEGER NOT NULL,
  bytes      INTEGER NOT NULL,
  receipts   INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TABLE work (
  kind          TEXT NOT NULL,
  work_id       BLOB NOT NULL,
  ord           INTEGER NOT NULL,
  part          TEXT NOT NULL,
  lane          BLOB NOT NULL,
  lane_key      BLOB NOT NULL,
  room_id       BLOB NOT NULL,
  seq           INTEGER NOT NULL,
  session_id    BLOB NOT NULL,
  payload       BLOB,
  digest        BLOB NOT NULL,
  cause         TEXT NOT NULL,
  state         INTEGER NOT NULL,
  attempts      INTEGER NOT NULL DEFAULT 0,
  max_attempts  INTEGER NOT NULL,
  not_before    INTEGER NOT NULL,
  deadline      INTEGER NOT NULL,
  lease_owner   TEXT NOT NULL DEFAULT '',
  lease_token   TEXT NOT NULL DEFAULT '',
  lease_until   INTEGER NOT NULL DEFAULT 0,
  ready_at      INTEGER,
  cursor_pos    BLOB,
  parked_reason TEXT NOT NULL DEFAULT '',
  last_error    TEXT NOT NULL DEFAULT '',
  retain_for    INTEGER NOT NULL,
  created_at    INTEGER NOT NULL,
  completed_at  INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (kind, work_id)
) WITHOUT ROWID;
CREATE UNIQUE INDEX work_ord ON work(ord);
CREATE INDEX work_lane ON work(kind, lane_key, ord) WHERE state IN (1, 2);
CREATE INDEX work_due ON work(part, ready_at, ord) WHERE ready_at IS NOT NULL;
CREATE INDEX work_parked ON work(kind, work_id) WHERE state = 4;
CREATE INDEX work_expiry ON work((completed_at + retain_for)) WHERE state = 3;
CREATE INDEX work_session ON work(session_id) WHERE length(session_id) > 0;
CREATE TABLE work_lanes (
  kind     TEXT NOT NULL,
  lane_key BLOB NOT NULL,
  retained INTEGER NOT NULL,
  PRIMARY KEY (kind, lane_key)
) WITHOUT ROWID;

CREATE TABLE partition_owners (
  part       TEXT NOT NULL PRIMARY KEY,
  node_id    TEXT NOT NULL,
  node_addr  TEXT NOT NULL,
  epoch      INTEGER NOT NULL,
  expires_at INTEGER NOT NULL
) WITHOUT ROWID;
CREATE INDEX partition_owners_node ON partition_owners(node_id);
CREATE TABLE session_gateways (
  session_id BLOB NOT NULL PRIMARY KEY,
  node_id    TEXT NOT NULL,
  node_addr  TEXT NOT NULL,
  attachment TEXT NOT NULL,
  expires_at INTEGER NOT NULL
) WITHOUT ROWID;
CREATE INDEX session_gateways_node ON session_gateways(node_id);
CREATE TABLE push_registrations (
  session_id   BLOB NOT NULL,
  backend      INTEGER NOT NULL,
  registration BLOB NOT NULL,
  PRIMARY KEY (session_id, backend)
) WITHOUT ROWID;
CREATE TABLE push_credentials (
  session_id  BLOB NOT NULL,
  backend     INTEGER NOT NULL,
  revision    INTEGER NOT NULL,
  digest      BLOB NOT NULL,
  registered  INTEGER NOT NULL,
  invalidated INTEGER NOT NULL,
  PRIMARY KEY (session_id, backend)
) WITHOUT ROWID;
CREATE TABLE snapshot_leases (
  token      BLOB NOT NULL PRIMARY KEY,
  binding    BLOB NOT NULL,
  room_id    BLOB NOT NULL,
  session_id BLOB NOT NULL,
  expiry     INTEGER NOT NULL,
  bytes      INTEGER NOT NULL,
  pages      INTEGER NOT NULL
) WITHOUT ROWID;
CREATE INDEX snapshot_leases_expiry ON snapshot_leases(expiry);
CREATE INDEX snapshot_leases_room ON snapshot_leases(room_id);
CREATE INDEX snapshot_leases_session ON snapshot_leases(session_id);
CREATE TABLE snapshot_pages (
  token      BLOB NOT NULL,
  page_index INTEGER NOT NULL,
  page       BLOB NOT NULL,
  PRIMARY KEY (token, page_index)
) WITHOUT ROWID;
