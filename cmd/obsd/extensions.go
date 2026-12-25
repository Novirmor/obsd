package main

import (
	"context"
	"database/sql"
	"fmt"

	_ "github.com/duckdb/duckdb-go/v2"
	"github.com/novirmor/obsd/internal/sqlb"
)

// installExtensions pre-downloads DuckDB extensions so containers can run
// without network access to extensions.duckdb.org.
func installExtensions(ctx context.Context, dir string) error {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	if _, err := db.ExecContext(ctx, sqlb.Fmt("SET extension_directory = %s", sqlb.Str(dir)).String()); err != nil {
		return err
	}
	for _, e := range []string{"ducklake", "httpfs", "sqlite", "postgres", "json"} {
		if _, err := db.ExecContext(ctx, sqlb.Fmt("INSTALL %s", sqlb.Ident(e)).String()); err != nil {
			return fmt.Errorf("%s: %w", e, err)
		}
		if _, err := db.ExecContext(ctx, sqlb.Fmt("LOAD %s", sqlb.Ident(e)).String()); err != nil {
			return fmt.Errorf("load %s: %w", e, err)
		}
		fmt.Println("installed", e)
	}
	return nil
}
