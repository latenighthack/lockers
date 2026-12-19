package lockers_test

import (
	"context"
	"net/http"

	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
	"github.com/latenighthack/lockers/go/lockers"
)

// notesExtension shows the full extension surface. Compile-only.
type notesExtension struct {
	deps lockers.HostDeps
	stop func()
}

func (*notesExtension) Name() string { return "notes" }

func (*notesExtension) Migrations() []lockers.Migration {
	return []lockers.Migration{{Version: 1, Name: "create", SQL: map[lockers.Dialect]string{
		lockers.DialectSQLite:   `CREATE TABLE notes_due (id TEXT PRIMARY KEY, due INTEGER NOT NULL)`,
		lockers.DialectPostgres: `CREATE TABLE notes_due (id TEXT PRIMARY KEY, due BIGINT NOT NULL)`,
	}}}
}

func (e *notesExtension) Register(r lockers.Registrar) error {
	r.HTTP("/notes/export", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))
	r.GRPC(&roomv1.Room_ServiceDesc, roomv1.UnimplementedRoomServer{}) // any generated ServiceDesc
	return nil
}

func (e *notesExtension) Start(ctx context.Context, deps lockers.HostDeps) error {
	e.deps = deps
	e.stop = deps.Wake.Subscribe("notes", func(ctx context.Context) {
		_ = deps.DB.InTx(ctx, func(tx lockers.Tx) error {
			_, err := tx.ExecContext(ctx, `DELETE FROM notes_due WHERE due <= ?`, deps.Clock.Now().Unix())
			return err
		})
	})
	return nil
}

func (e *notesExtension) Stop(context.Context) error { e.stop(); return nil }

var _ lockers.Extension = (*notesExtension)(nil)

func ExampleHost_Register() {
	host, _ := lockers.New(lockers.Config{Storage: lockers.StorageMemory})
	_ = host.Register(&notesExtension{})
	_ = host.Open(context.Background())
	defer host.Shutdown(context.Background())
}
