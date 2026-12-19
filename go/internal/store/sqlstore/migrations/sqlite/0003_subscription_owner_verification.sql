-- Owner-only access policy: a subscription's owner verification. owner_keyspace
-- NULL with owner_verified = 1 covers the whole room.
ALTER TABLE subscriptions ADD COLUMN owner_verified INTEGER NOT NULL DEFAULT 0;
ALTER TABLE subscriptions ADD COLUMN owner_keyspace INTEGER;
