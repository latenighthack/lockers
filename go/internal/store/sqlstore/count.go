package sqlstore

import (
	"context"
	"database/sql/driver"
	"sync/atomic"
)

// Counter counts statements sent through a wrapped driver.Connector.
type Counter struct{ n atomic.Uint64 }

// Load returns the number of statements counted so far.
func (c *Counter) Load() uint64 { return c.n.Load() }

func (c *Counter) inc() { c.n.Add(1) }

// DSNConnector adapts a driver.Driver and DSN to a driver.Connector.
type DSNConnector struct {
	Drv driver.Driver
	DSN string
}

func (c DSNConnector) Connect(context.Context) (driver.Conn, error) { return c.Drv.Open(c.DSN) }
func (c DSNConnector) Driver() driver.Driver                        { return c.Drv }

// CountingConnector wraps inner so every statement executed on its
// connections (queries, execs, BEGIN, COMMIT, ROLLBACK) increments n.
func CountingConnector(inner driver.Connector, n *Counter) driver.Connector {
	return &countingConnector{inner: inner, n: n}
}

type countingConnector struct {
	inner driver.Connector
	n     *Counter
}

func (c *countingConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.inner.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &countingConn{Conn: conn, n: c.n}, nil
}

func (c *countingConnector) Driver() driver.Driver { return c.inner.Driver() }

type countingConn struct {
	driver.Conn
	n *Counter
}

var (
	_ driver.Connector          = (*countingConnector)(nil)
	_ driver.Connector          = DSNConnector{}
	_ driver.ConnBeginTx        = (*countingConn)(nil)
	_ driver.ConnPrepareContext = (*countingConn)(nil)
	_ driver.ExecerContext      = (*countingConn)(nil)
	_ driver.QueryerContext     = (*countingConn)(nil)
	_ driver.NamedValueChecker  = (*countingConn)(nil)
	_ driver.SessionResetter    = (*countingConn)(nil)
	_ driver.Validator          = (*countingConn)(nil)
	_ driver.Pinger             = (*countingConn)(nil)
	_ driver.StmtExecContext    = (*countingStmt)(nil)
	_ driver.StmtQueryContext   = (*countingStmt)(nil)
	_ driver.NamedValueChecker  = (*countingStmt)(nil)
	_ driver.Tx                 = (*countingTx)(nil)
)
	_ driver.ConnPrepareContext  = (*countingConn)(nil)
	_ driver.ExecerContext       = (*countingConn)(nil)
	_ driver.QueryerContext      = (*countingConn)(nil)
	_ driver.NamedValueChecker   = (*countingConn)(nil)
	_ driver.SessionResetter     = (*countingConn)(nil)
	_ driver.Validator           = (*countingConn)(nil)
	_ driver.Pinger              = (*countingConn)(nil)
	_ driver.StmtExecContext     = (*countingStmt)(nil)
	_ driver.StmtQueryContext    = (*countingStmt)(nil)
	_ driver.NamedValueChecker   = (*countingStmt)(nil)
	_ driver.ColumnConverter     = (*countingStmt)(nil)
	_ driver.Tx                  = (*countingTx)(nil)
	_ driver.Connector           = (*countingConnector)(nil)
	_ driver.Connector           = DSNConnector{}
	_ driver.ConnBeginTx         = (*countingConn)(nil)
	_ driver.ConnPrepareContext  = (*countingConn)(nil)
	_ driver.ExecerContext       = (*countingConn)(nil)
	_ driver.QueryerContext      = (*countingConn)(nil)
	_ driver.NamedValueChecker   = (*countingConn)(nil)
	_ driver.SessionResetter     = (*countingConn)(nil)
	_ driver.Validator           = (*countingConn)(nil)
	_ driver.Pinger              = (*countingConn)(nil)
)

func (c *countingConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.n.inc()
	var tx driver.Tx
	var err error
	if b, ok := c.Conn.(driver.ConnBeginTx); ok {
		tx, err = b.BeginTx(ctx, opts)
	} else {
		tx, err = c.Conn.Begin() //nolint:staticcheck // fallback for drivers without BeginTx
	}
	if err != nil {
		return nil, err
	}
	return &countingTx{Tx: tx, n: c.n}, nil
}

func (c *countingConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	var st driver.Stmt
	var err error
	if p, ok := c.Conn.(driver.ConnPrepareContext); ok {
		st, err = p.PrepareContext(ctx, query)
	} else {
		st, err = c.Conn.Prepare(query)
	}
	if err != nil {
		return nil, err
	}
	return &countingStmt{Stmt: st, n: c.n, conn: c.Conn}, nil
}

func (c *countingConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	e, ok := c.Conn.(driver.ExecerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	c.n.inc()
	return e.ExecContext(ctx, query, args)
}

func (c *countingConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	q, ok := c.Conn.(driver.QueryerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	c.n.inc()
	return q.QueryContext(ctx, query, args)
}

func (c *countingConn) CheckNamedValue(nv *driver.NamedValue) error {
	if ch, ok := c.Conn.(driver.NamedValueChecker); ok {
		return ch.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

func (c *countingConn) ResetSession(ctx context.Context) error {
	if r, ok := c.Conn.(driver.SessionResetter); ok {
		return r.ResetSession(ctx)
	}
	return nil
}

func (c *countingConn) IsValid() bool {
	if v, ok := c.Conn.(driver.Validator); ok {
		return v.IsValid()
	}
	return true
}

func (c *countingConn) Ping(ctx context.Context) error {
	if p, ok := c.Conn.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}

type countingTx struct {
	driver.Tx
	n *Counter
}

func (t *countingTx) Commit() error   { t.n.inc(); return t.Tx.Commit() }
func (t *countingTx) Rollback() error { t.n.inc(); return t.Tx.Rollback() }

type countingStmt struct {
	driver.Stmt
	n    *Counter
	conn driver.Conn
}

func (s *countingStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	s.n.inc()
	if e, ok := s.Stmt.(driver.StmtExecContext); ok {
		return e.ExecContext(ctx, args)
	}
	vals, err := namedToValues(args)
	if err != nil {
		return nil, err
	}
	return s.Stmt.Exec(vals) //nolint:staticcheck // fallback
}

func (s *countingStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	s.n.inc()
	if q, ok := s.Stmt.(driver.StmtQueryContext); ok {
		return q.QueryContext(ctx, args)
	}
	vals, err := namedToValues(args)
	if err != nil {
		return nil, err
	}
	return s.Stmt.Query(vals) //nolint:staticcheck // fallback
}

func (s *countingStmt) CheckNamedValue(nv *driver.NamedValue) error {
	if ch, ok := s.Stmt.(driver.NamedValueChecker); ok {
		return ch.CheckNamedValue(nv)
	}
	if ch, ok := s.conn.(driver.NamedValueChecker); ok {
		return ch.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

func namedToValues(args []driver.NamedValue) ([]driver.Value, error) {
	out := make([]driver.Value, len(args))
	for i, a := range args {
		if a.Name != "" {
			return nil, driver.ErrSkip
		}
		out[i] = a.Value
	}
	return out, nil
}
