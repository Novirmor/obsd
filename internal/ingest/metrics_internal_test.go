package ingest

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
)

// A request the store refuses must not leave its series-days cached:
// the client's retry has to write the metrics_series rows again.
func TestFailedWriteForgetsSeries(t *testing.T) {
	cfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "catalog.ducklake")
	st, err := store.Open(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	w := NewMetricsWriter(st, nil, 0, &Stats{})
	if err := st.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	ls := model.Labels{{Name: "__name__", Value: "m"}, {Name: "job", Value: "j"}}
	_, err = w.Write("t1", []Series{{Labels: ls, Samples: []Sample{{T: time.Now().UnixMilli(), V: 1}}}},
		[]Metadata{{Metric: "m", Type: "gauge"}})
	if err == nil {
		t.Fatal("write to a closed store succeeded")
	}
	if len(w.known) != 0 || w.perT["t1"] != 0 || len(w.meta) != 0 {
		t.Fatalf("failed write left cache entries: known=%d perT=%d meta=%d", len(w.known), w.perT["t1"], len(w.meta))
	}
}
