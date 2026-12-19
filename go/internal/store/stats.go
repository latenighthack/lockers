package store

// Stats are cumulative counters of a store instance.
type Stats struct {
	// Statements is the number of SQL statements sent to the database driver
	// (including BEGIN/COMMIT/ROLLBACK, savepoints and extension SQL run on
	// the store's connections). Idle-silence tests assert that it does not
	// move while nothing happens. Stores without SQL report 0.
	Statements uint64
}

// StatsProvider is implemented by stores that count their work.
type StatsProvider interface {
	Stats() Stats
}
