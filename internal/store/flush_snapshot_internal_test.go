package store

import (
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/config"
)

// A commit by someone else between the flush commit and its snapshot lookup
// must not move the generation's flushedAt past the flush's own snapshot.
func TestFlushRecordsItsOwnSnapshot(t *testing.T) {
	cfg, err := config.LoadPreset("small") // as testutil.Config, which imports this package
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "catalog.ducklake")
	s, err := Open(t.Context(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(t.Context())
	if _, err := s.DB.Exec("CREATE TABLE lake.zz_noise (x INTEGER)"); err != nil {
		t.Fatal(err)
	}
	b := Batch{SampleTenant: "t1", Bytes: 40, Samples: []MetricPoint{{SeriesID: 1, T: time.Now().UnixMilli(), V: 1}}}
	if err := s.Append(SignalMetrics, &b); err != nil {
		t.Fatal(err)
	}
	g := s.signals[SignalMetrics].cur
	flushCommitted = func(err error) error {
		if _, err := s.DB.Exec("INSERT INTO lake.zz_noise VALUES (1)"); err != nil {
			t.Error(err)
		}
		return err
	}
	defer func() { flushCommitted = nil }()
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	var own, latest int64
	if err := s.DB.QueryRow(`SELECT max(snapshot_id) FROM lake.snapshots() WHERE commit_message LIKE 'flush-%'`).Scan(&own); err != nil {
		t.Fatal(err)
	}
	if err := s.DB.QueryRow("SELECT id FROM lake.current_snapshot()").Scan(&latest); err != nil {
		t.Fatal(err)
	}
	if latest <= own {
		t.Fatalf("noise commit did not land after the flush: own %d, latest %d", own, latest)
	}
	if g.flushedAt != own {
		t.Fatalf("flushedAt = %d, want the flush's own snapshot %d (latest %d)", g.flushedAt, own, latest)
	}
}
