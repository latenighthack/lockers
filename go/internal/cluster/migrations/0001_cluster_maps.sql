-- Versioned shard maps of the room and session rings (cluster mode,
-- PostgreSQL only). spec is the JSON MapSpec; a publish inserts version+1.
CREATE TABLE IF NOT EXISTS lockers_cluster_maps (
	ring       TEXT   NOT NULL,
	version    BIGINT NOT NULL CHECK (version >= 1),
	spec       TEXT   NOT NULL,
	PRIMARY KEY (ring, version)
);
