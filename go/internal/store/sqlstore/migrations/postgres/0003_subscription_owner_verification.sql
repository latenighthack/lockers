-- Owner-only access policy: a subscription's owner verification. owner_keyspace
-- NULL with owner_verified = TRUE covers the whole room.
ALTER TABLE subscriptions ADD COLUMN owner_verified BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE subscriptions ADD COLUMN owner_keyspace BIGINT;
