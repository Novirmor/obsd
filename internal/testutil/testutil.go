// Package testutil builds stores backed by local disk for tests.
package testutil

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/store"
)

func Config(t testing.TB) *config.Config {
	t.Helper()
	cfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "catalog.ducklake")
	cfg.Query.DuckDB.MemoryLimit = "2GB"
	return cfg
}

func Store(t testing.TB, cfg *config.Config) *store.Store {
	t.Helper()
	if cfg == nil {
		cfg = Config(t)
	}
	s, err := store.Open(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s
}
