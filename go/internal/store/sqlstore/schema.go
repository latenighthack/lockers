package sqlstore

import "strings"

// Migration is one versioned, forward-only schema step of a component.
type Migration struct {
	Version int
	Name    string
	SQL     string
}

// Component is the migration namespace of the Lockers domain schema in the
// host's lockers_migrations table.
const Component = "lockers"

// schemaV1 is written once and rendered per dialect:
//
//	{B} bytes, {I} 64-bit integer, {BOOL} boolean, {WR} SQLite WITHOUT ROWID.
//
// Times are BIGINT unix milliseconds in both dialects. See
// docs/go/STORE-DESIGN.md §3 for the meaning of every column.
const schemaV1 = `
CREATE TABLE sessions (
  session_id        {B} NOT NULL PRIMARY KEY,
  next_key_material {B} NOT NULL,
  authorized_key    {B} NOT NULL
){WR};
CREATE TABLE revoked_sessions (
  session_id       {B} NOT NULL PRIMARY KEY,
  verification_key {B} NOT NULL
){WR};
CREATE TABLE used_proofs (
  identity   {B} NOT NULL PRIMARY KEY,
  session_id {B} NOT NULL,
  expires_at {I} NOT NULL
){WR};
CREATE INDEX used_proofs_session ON used_proofs(session_id, expires_at);
CREATE INDEX used_proofs_expiry ON used_proofs(expires_at);

CREATE TABLE rooms (
  room_id            {B} NOT NULL PRIMARY KEY,
  seq                {I} NOT NULL DEFAULT 0,
  enforce_membership {BOOL} NOT NULL DEFAULT FALSE,
  locker_count       {I} NOT NULL DEFAULT 0,
  lock_count         {I} NOT NULL DEFAULT 0
){WR};
CREATE TABLE lockers (
  room_id   {B} NOT NULL,
  keyspace  {I} NOT NULL,
  locker_id {B} NOT NULL,
  value     {B} NOT NULL,
  version   {I} NOT NULL CHECK (version >= 1),
  deleted   {BOOL} NOT NULL,
  seq       {I} NOT NULL,
  PRIMARY KEY (room_id, keyspace, locker_id)
){WR};
CREATE TABLE locks (
  room_id    {B} NOT NULL,
  scope_kind {I} NOT NULL,
  keyspace   {I} NOT NULL,
  locker_id  {B} NOT NULL,
  version    {I} NOT NULL,
  locked     {BOOL} NOT NULL,
  state      {B} NOT NULL,
  PRIMARY KEY (room_id, scope_kind, keyspace, locker_id)
){WR};
CREATE TABLE write_outcomes (
  room_id      {B} NOT NULL,
  op_id        {B} NOT NULL,
  digest       {B} NOT NULL,
  outcome      {B} NOT NULL,
  room_seq     {I} NOT NULL,
  committed_at {I} NOT NULL,
  expires_at   {I} NOT NULL,
  PRIMARY KEY (room_id, op_id)
){WR};
CREATE INDEX write_outcomes_expiry ON write_outcomes(expires_at);
CREATE TABLE capacity (
  family TEXT NOT NULL,
  stripe {I} NOT NULL,
  value  {I} NOT NULL,
  PRIMARY KEY (family, stripe)
){WR};

CREATE TABLE subscriptions (
  session_id {B} NOT NULL,
  room_id    {B} NOT NULL,
  since_seq  {I} NOT NULL,
  PRIMARY KEY (session_id, room_id)
){WR};
CREATE INDEX subscriptions_room ON subscriptions(room_id, session_id);
CREATE TABLE subscription_intents (
  session_id {B} NOT NULL,
  room_id    {B} NOT NULL,
  revision   {I} NOT NULL,
  subscribed {BOOL} NOT NULL,
  PRIMARY KEY (session_id, room_id)
){WR};
CREATE TABLE room_members (
  room_id    {B} NOT NULL,
  session_id {B} NOT NULL,
  PRIMARY KEY (room_id, session_id)
){WR};
CREATE INDEX room_members_session ON room_members(session_id);

CREATE TABLE inbox (
  session_id  {B} NOT NULL,
  seq         {I} NOT NULL,
  event_id    {B} NOT NULL,
  room_id     {B} NOT NULL,
  payload     {B} NOT NULL,
  bytes       {I} NOT NULL,
  accepted_at {I} NOT NULL,
  PRIMARY KEY (session_id, seq, event_id)
){WR};
CREATE UNIQUE INDEX inbox_identity ON inbox(session_id, event_id);
CREATE INDEX inbox_room ON inbox(session_id, room_id);
CREATE TABLE inbox_receipts (
  session_id {B} NOT NULL,
  event_id   {B} NOT NULL,
  digest     {B} NOT NULL,
  expires_at {I} NOT NULL,
  PRIMARY KEY (session_id, event_id)
){WR};
CREATE INDEX inbox_receipts_expiry ON inbox_receipts(expires_at);
CREATE TABLE inbox_ledger (
  session_id {B} NOT NULL PRIMARY KEY,
  events     {I} NOT NULL,
  bytes      {I} NOT NULL,
  receipts   {I} NOT NULL
){WR};

CREATE TABLE work (
  kind          TEXT NOT NULL,
  work_id       {B} NOT NULL,
  ord           {I} NOT NULL,
  part          TEXT NOT NULL,
  lane          {B} NOT NULL,
  lane_key      {B} NOT NULL,
  room_id       {B} NOT NULL,
  seq           {I} NOT NULL,
  session_id    {B} NOT NULL,
  payload       {B},
  digest        {B} NOT NULL,
  cause         TEXT NOT NULL,
  state         {I} NOT NULL,
  attempts      {I} NOT NULL DEFAULT 0,
  max_attempts  {I} NOT NULL,
  not_before    {I} NOT NULL,
  deadline      {I} NOT NULL,
  lease_owner   TEXT NOT NULL DEFAULT '',
  lease_token   TEXT NOT NULL DEFAULT '',
  lease_until   {I} NOT NULL DEFAULT 0,
  ready_at      {I},
  cursor_pos    {B},
  parked_reason TEXT NOT NULL DEFAULT '',
  last_error    TEXT NOT NULL DEFAULT '',
  retain_for    {I} NOT NULL,
  created_at    {I} NOT NULL,
  completed_at  {I} NOT NULL DEFAULT 0,
  PRIMARY KEY (kind, work_id)
){WR};
CREATE UNIQUE INDEX work_ord ON work(ord);
CREATE INDEX work_lane ON work(kind, lane_key, ord) WHERE state IN (1, 2);
CREATE INDEX work_due ON work(part, ready_at, ord) WHERE ready_at IS NOT NULL;
CREATE INDEX work_parked ON work(kind, work_id) WHERE state = 4;
CREATE INDEX work_expiry ON work((completed_at + retain_for)) WHERE state = 3;
CREATE INDEX work_session ON work(session_id) WHERE length(session_id) > 0;
CREATE TABLE work_lanes (
  kind     TEXT NOT NULL,
  lane_key {B} NOT NULL,
  retained {I} NOT NULL,
  PRIMARY KEY (kind, lane_key)
){WR};

CREATE TABLE partition_owners (
  part       TEXT NOT NULL PRIMARY KEY,
  node_id    TEXT NOT NULL,
  node_addr  TEXT NOT NULL,
  epoch      {I} NOT NULL,
  expires_at {I} NOT NULL
){WR};
CREATE INDEX partition_owners_node ON partition_owners(node_id);
CREATE TABLE session_gateways (
  session_id {B} NOT NULL PRIMARY KEY,
  node_id    TEXT NOT NULL,
  node_addr  TEXT NOT NULL,
  attachment TEXT NOT NULL,
  expires_at {I} NOT NULL
){WR};
CREATE INDEX session_gateways_node ON session_gateways(node_id);
CREATE TABLE push_registrations (
  session_id   {B} NOT NULL,
  backend      {I} NOT NULL,
  registration {B} NOT NULL,
  PRIMARY KEY (session_id, backend)
){WR};
CREATE TABLE push_credentials (
  session_id  {B} NOT NULL,
  backend     {I} NOT NULL,
  revision    {I} NOT NULL,
  digest      {B} NOT NULL,
  registered  {BOOL} NOT NULL,
  invalidated {BOOL} NOT NULL,
  PRIMARY KEY (session_id, backend)
){WR};
CREATE TABLE snapshot_leases (
  token      {B} NOT NULL PRIMARY KEY,
  binding    {B} NOT NULL,
  room_id    {B} NOT NULL,
  session_id {B} NOT NULL,
  expiry     {I} NOT NULL,
  bytes      {I} NOT NULL,
  pages      {I} NOT NULL
){WR};
CREATE INDEX snapshot_leases_expiry ON snapshot_leases(expiry);
CREATE INDEX snapshot_leases_room ON snapshot_leases(room_id);
CREATE INDEX snapshot_leases_session ON snapshot_leases(session_id);
CREATE TABLE snapshot_pages (
  token      {B} NOT NULL,
  page_index {I} NOT NULL,
  page       {B} NOT NULL,
  PRIMARY KEY (token, page_index)
){WR};
`

const pgExtraV1 = `
CREATE SEQUENCE lockers_work_ord;
`

func render(schema string, d *Dialect) string {
	r := strings.NewReplacer("{B}", "BLOB", "{I}", "INTEGER", "{BOOL}", "INTEGER", "{WR}", " WITHOUT ROWID")
	if d.Postgres {
		r = strings.NewReplacer("{B}", "BYTEA", "{I}", "BIGINT", "{BOOL}", "BOOLEAN", "{WR}", "")
	}
	return r.Replace(schema)
}

// Migrations returns the Lockers domain schema migrations for d.
func Migrations(d *Dialect) []Migration {
	v1 := render(schemaV1, d)
	if d.Postgres {
		v1 += pgExtraV1
	}
	return []Migration{{Version: 1, Name: "domain schema", SQL: v1}}
}
