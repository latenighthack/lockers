package sqlstore

import (
	"context"
	"database/sql"
	"strconv"
	"strings"
)

// Dialect captures the differences between SQLite and PostgreSQL. The domain
// logic in this package is written once against it.
type Dialect struct {
	// Name is "sqlite" or "postgres".
	Name string
	// Postgres enables $n placeholders, row locks, sequences and NOTIFY.
	Postgres bool
	// Stripes is the number of rows each global capacity counter is spread
	// over. SQLite (one writer) uses 1, which makes global quotas exact.
	Stripes int
	// IsRetryable reports serialization failures and deadlocks after which
	// the whole transaction may be re-run.
	IsRetryable func(error) bool
	// CommitDefinite reports whether a failed COMMIT definitely did not apply
	// (a server-reported error rather than a lost connection).
	CommitDefinite func(error) bool
	// Notify, when set, is called before COMMIT inside the transaction with
	// the partitions that gained due work.
	Notify func(ctx context.Context, tx *sql.Tx, partitions []string) error
	// TxOptions are the options of read-write transactions.
	TxOptions *sql.TxOptions
	// ViewOptions are the options of read-only transactions.
	ViewOptions *sql.TxOptions
}

// rebind converts ? placeholders to $n for PostgreSQL. Queries in this
// package never contain '?' inside literals.
func (d *Dialect) rebind(q string) string {
	if !d.Postgres {
		return q
	}
	var b strings.Builder
	b.Grow(len(q) + 16)
	n := 0
	for i := 0; i < len(q); i++ {
		if q[i] == '?' {
			n++
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(n))
			continue
		}
		b.WriteByte(q[i])
	}
	return b.String()
}

// forUpdate is the row-lock suffix of a SELECT that is about to be written.
// SQLite's single writer already excludes everyone else.
func (d *Dialect) forUpdate() string {
	if d.Postgres {
		return " FOR UPDATE"
	}
	return ""
}

// forShare blocks concurrent writers of the selected rows (fence and session
// liveness checks) while letting other readers share them.
func (d *Dialect) forShare() string {
	if d.Postgres {
		return " FOR SHARE"
	}
	return ""
}

// skipLocked is FOR UPDATE SKIP LOCKED (PG): concurrent claimers take
// disjoint lanes instead of queueing behind each other.
func (d *Dialect) skipLocked() string {
	if d.Postgres {
		return " FOR UPDATE SKIP LOCKED"
	}
	return ""
}

// typed returns a placeholder carrying an explicit type where PostgreSQL
// cannot infer one (VALUES lists).
func (d *Dialect) typed(pgType string) string {
	if d.Postgres {
		return "?::" + pgType
	}
	return "?"
}

// valuesList renders "(VALUES (?,?),(?,?))" with n rows of the given column
// types, for "(a, b) IN <list>" probes.
func (d *Dialect) valuesList(n int, types ...string) string {
	var b strings.Builder
	b.WriteString("(VALUES ")
	for i := range n {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('(')
		for j, ty := range types {
			if j > 0 {
				b.WriteByte(',')
			}
			b.WriteString(d.typed(ty))
		}
		b.WriteByte(')')
	}
	b.WriteByte(')')
	return b.String()
}

// inList renders "(?,?,?)" with n placeholders of one type.
func (d *Dialect) inList(n int, ty string) string {
	var b strings.Builder
	b.WriteByte('(')
	for i := range n {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(d.typed(ty))
	}
	b.WriteByte(')')
	return b.String()
}
