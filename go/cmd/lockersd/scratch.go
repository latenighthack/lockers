package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// scratchDB creates a fresh database on the server named by dsn and returns
// its DSN and a function dropping it. Conformance runs use it so each
// lockersd process starts from empty storage, like the sqlite temp default.
func scratchDB(ctx context.Context, dsn string) (string, func(), error) {
	var b [6]byte
	_, _ = rand.Read(b[:])
	name := "lockersd_" + hex.EncodeToString(b[:])
	if err := adminExec(ctx, dsn, "CREATE DATABASE "+name); err != nil {
		return "", nil, err
	}
	drop := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = adminExec(ctx, dsn, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
	}
	return withDatabase(dsn, name), drop, nil
}

func adminExec(ctx context.Context, dsn, stmt string) error {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	_, err = conn.Exec(ctx, stmt)
	return err
}

// withDatabase points a URL or key/value DSN at database name.
func withDatabase(dsn, name string) string {
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		if u, err := url.Parse(dsn); err == nil {
			u.Path = "/" + name
			return u.String()
		}
	}
	return dsn + " dbname=" + name
}
