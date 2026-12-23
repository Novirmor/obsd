package store_test

import (
	"context"
	"testing"

	"github.com/novirmor/obsd/internal/sqlb"
	"github.com/novirmor/obsd/internal/testutil"
)

// A lake query loads DuckLake's catalog state once, not once to prepare and
// again to execute.
func TestQueryLoadsCatalogOnce(t *testing.T) {
	st := testutil.Store(t, nil)
	mustExec(t, st, "INSERT INTO lake.metrics_metadata VALUES ('t', '2026-01-01', 'm', 'gauge', '', 'h')")
	mustExec(t, st, "CALL enable_logging('QueryLog')")
	rows, err := st.Query(context.Background(), sqlb.Fmt("SELECT help FROM lake.metrics_metadata"))
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for rows.Next() {
		n++
	}
	if err := rows.Err(); err != nil || n != 1 {
		t.Fatalf("%d rows, %v", n, err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	mustExec(t, st, "CALL disable_logging()")
	if got := scan[int](t, st, "SELECT count(*) FROM duckdb_logs WHERE type = 'QueryLog' AND trim(message) LIKE 'SELECT snapshot_id, schema_version%'"); got != 1 {
		t.Fatalf("the catalog state was loaded %d times", got)
	}
}
