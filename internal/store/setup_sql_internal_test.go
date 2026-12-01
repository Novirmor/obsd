package store

import (
	"strings"
	"testing"

	"github.com/novirmor/obsd/internal/config"
)

// The DuckDB settings run before the query log can be switched on, so
// test/sqlgolden cannot see them; their exact text is pinned here.
func TestDuckDBInitStatements(t *testing.T) {
	t.Setenv("OBSD_DUCKDB_SETTINGS", "allocator_flush_threshold=128MB")
	cfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Storage.ExtensionDir = "/ext/it's"
	cfg.Query.DuckDB.Threads = 2
	cfg.Query.DuckDB.MemoryLimit = "1GB"
	cfg.Query.DuckDB.TempDir = "/tmp/spill"
	cfg.Storage.Catalog.Type = "postgres"
	stmts, err := duckdbInitStmts(cfg)
	if err != nil {
		t.Fatal(err)
	}
	want := `SET extension_directory = '/ext/it''s'
SET threads = 2
SET memory_limit = '1GB'
SET temp_directory = '/tmp/spill'
SET preserve_insertion_order = false
SET GLOBAL TimeZone = 'UTC'
SET allocator_flush_threshold = '128MB'
INSTALL ducklake
LOAD ducklake
INSTALL httpfs
LOAD httpfs
INSTALL postgres
LOAD postgres`
	lines := make([]string, len(stmts))
	for i, q := range stmts {
		lines[i] = q.String()
	}
	if got := strings.Join(lines, "\n"); got != want {
		t.Fatalf("init statements changed:\n%s\nwant:\n%s", got, want)
	}
	t.Setenv("OBSD_DUCKDB_SETTINGS", "bad name=x")
	if _, err := duckdbInitStmts(cfg); err == nil {
		t.Fatal("a setting name outside [a-z_]+ was accepted")
	}
}
