package main

import (
	"database/sql"
	"fmt"

	_ "github.com/duckdb/duckdb-go/v2"
)

// installExtensions pre-downloads DuckDB extensions so containers can run
// without network access to extensions.duckdb.org.
func installExtensions(dir string) error {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return err
	}
	defer db.Close()
	if _, err := db.Exec(fmt.Sprintf("SET extension_directory = '%s'", dir)); err != nil {
		return err
	}
	for _, e := range []string{"ducklake", "httpfs", "sqlite", "postgres", "json"} {
		if _, err := db.Exec("INSTALL " + e); err != nil {
			return fmt.Errorf("%s: %w", e, err)
		}
		if _, err := db.Exec("LOAD " + e); err != nil {
			return fmt.Errorf("load %s: %w", e, err)
		}
		fmt.Println("installed", e)
	}
	return nil
}
