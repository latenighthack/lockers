package lockers

import "github.com/latenighthack/lockers/go/internal/room"

// Agent extension seam (Kotlin LockerAgentRegistry and its workflows).
type (
	// AgentRegistry derives trusted writes from committed locker changes.
	AgentRegistry = room.AgentRegistry
	// IdempotentAgentRegistry declares retry-safe execution keyed by an effect key.
	IdempotentAgentRegistry = room.IdempotentAgentRegistry
	// TransactionalAgentRegistry prepares effect-free and commits its own
	// state inside the room's write transaction.
	TransactionalAgentRegistry = room.TransactionalAgentRegistry
	// LockerWrite is one derived locker.
	LockerWrite = room.LockerWrite
	// Prepared is a transactional agent's result.
	Prepared = room.Prepared
	// ExampleLockerAgent mirrors LOBBY-keyspace (31) writes into GAME (30).
	ExampleLockerAgent = room.ExampleLockerAgent
)

// NoAgents is LockerAgentRegistry.None.
var NoAgents = room.NoAgents
