package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPresetMerge(t *testing.T) {
	for _, p := range Presets {
		c, err := LoadPreset(p)
		if err != nil {
			t.Fatal(p, err)
		}
		if err := c.Validate(); err != nil {
			t.Fatal(p, err)
		}
		if c.Server.HTTPListen != ":9090" || c.PromQL.LookbackDelta != 5*time.Minute {
			t.Fatalf("%s: base not applied: %+v", p, c.Server)
		}
	}
	dir := t.TempDir()
	f := filepath.Join(dir, "c.yaml")
	os.WriteFile(f, []byte("preset: medium\ningest:\n  flush_interval: 5s\nquery:\n  duckdb:\n    threads: 3\n"), 0o644)
	c, err := Load(f, "")
	if err != nil {
		t.Fatal(err)
	}
	if c.Ingest.FlushInterval != 5*time.Second || c.Ingest.HotMaxBytes != 512<<20 {
		t.Fatalf("override merge broken: %+v", c.Ingest)
	}
	if c.Query.DuckDB.Threads != 3 || c.Query.DuckDB.MemoryLimit != "8GB" || c.Query.MaxConcurrent != 16 {
		t.Fatalf("nested merge broken: %+v", c.Query)
	}
	if c.Storage.Catalog.Type != "sqlite" {
		t.Fatal(c.Storage.Catalog)
	}
}
