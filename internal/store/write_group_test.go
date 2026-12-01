package store

import (
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/config"
)

func TestWriteGroupFailureDoesNotLeakRows(t *testing.T) {
	cfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "catalog")
	ctx := t.Context()
	st, err := Open(ctx, cfg, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close(ctx)
	row := &Batch{SampleTenant: "t1", Samples: []MetricPoint{{SeriesID: 1, T: 1000, V: 2}}}
	bad := &Batch{}
	bad.Add(MetricsSamples, []any{"wrong arity"})
	sb := st.signals[SignalMetrics]
	// The bad request fails alone; its neighbour is accepted and nothing
	// of the bad one stays buffered.
	if errs, _ := st.appendGroup(sb, []writeRequest{{batch: row}, {batch: bad}}); errs[0] != nil || errs[1] == nil {
		t.Fatalf("group errors = %v, want [nil, error]", errs)
	}
	st.makeVisible()
	var count int
	if err := st.DB.QueryRowContext(ctx, "SELECT count(*) FROM memory.main."+sb.cur.names[MetricsSamples]).Scan(&count); err != nil || count != 1 {
		t.Fatalf("rows after retry: %d, %v", count, err)
	}
}

// Buffered rows become visible after appendLag without any query asking.
func TestAppendLagFlushesWithoutReaders(t *testing.T) {
	st := openTestStore(t)
	row := &Batch{SampleTenant: "t1", Samples: []MetricPoint{{SeriesID: 1, T: 1000, V: 2}}}
	if err := st.Append(SignalMetrics, row); err != nil {
		t.Fatal(err)
	}
	sb := st.signals[SignalMetrics]
	deadline := time.Now().Add(10 * st.appendLag)
	for {
		var count int
		if err := st.DB.QueryRowContext(t.Context(), "SELECT count(*) FROM memory.main."+sb.cur.names[MetricsSamples]).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("row still invisible after %v", 10*st.appendLag)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
