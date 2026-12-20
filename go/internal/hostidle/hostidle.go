// Package hostidle carries lockers.Host's unexported quiescence barrier to
// lockerstest without adding it to the frozen public lockers API. Package
// lockers installs WaitIdle at init; only lockerstest calls it.
package hostidle

// WaitIdle runs the barrier for host, which must be a *lockers.Host.
var WaitIdle func(host any)
