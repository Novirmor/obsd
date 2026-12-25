package store_test

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

// TestHistogramCrashHelper is the child process of
// TestHistogramSIGKILLAfterACK. It writes histograms, flushes the first half
// to the lake, acknowledges the rest, and blocks until the parent kills it.
func TestHistogramCrashHelper(t *testing.T) {
	if os.Getenv("OBSD_CRASH_HELPER") != "1" {
		t.Skip("helper process only")
	}
	dir := os.Getenv("OBSD_CRASH_DIR")
	cfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "catalog")
	s := testutil.Store(t, cfg)
	ls := model.Labels{{Name: "__name__", Value: "nh_crash"}, {Name: "job", Value: "test"}}
	base := time.Now().Add(-time.Hour).Truncate(time.Second).UnixMilli()
	write := func(from, to int) {
		b := store.Batch{SampleTenant: "t1"}
		b.Add(store.MetricsSeries, store.SeriesRow("t1", store.Day(time.UnixMilli(base)), ls.Hash(), "nh_crash", ls))
		for i := from; i < to; i++ {
			b.Add(store.MetricsHistograms, store.HistogramRow("t1", store.HistogramPoint{
				SeriesID: ls.Hash(), T: base + int64(i)*1000, Schema: 0, ZeroThreshold: 0.001,
				ZeroCount: 1, Count: float64(i + 1), Sum: float64(i+1) * 2, CounterResetHint: 1,
				PosSpans: []store.HistogramSpan{{O: 0, L: 1}}, PosBuckets: []float64{float64(i + 1)},
				NegSpans: []store.HistogramSpan{}, NegBuckets: []float64{}, CustomValues: []float64{},
			}))
		}
		if err := s.Append(store.SignalMetrics, &b); err != nil {
			t.Fatal(err)
		}
	}
	write(0, 10)
	if err := s.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	write(10, 20)
	fmt.Println("HISTOGRAM_ACKED")
	select {}
}

func TestHistogramSIGKILLAfterACK(t *testing.T) {
	if os.Getenv("OBSD_CRASH_HELPER") == "1" {
		t.Skip("helper process")
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestHistogramCrashHelper$", "-test.v")
	cmd.Env = append(os.Environ(),
		"OBSD_CRASH_HELPER=1",
		"OBSD_CRASH_DIR="+dir,
		"OBSD_WAL_DIR="+filepath.Join(dir, "wal"),
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	acked := false
	sc := bufio.NewScanner(stdout)
	for sc.Scan() {
		if strings.Contains(sc.Text(), "HISTOGRAM_ACKED") {
			acked = true
			break
		}
	}
	if !acked {
		cmd.Process.Kill()
		cmd.Wait()
		t.Fatalf("helper exited before acknowledging: %v", sc.Err())
	}
	// SIGKILL: no final fsync, no flush, no close.
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	cmd.Wait()

	t.Setenv("OBSD_WAL_DIR", filepath.Join(dir, "wal"))
	cfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "catalog")
	s := testutil.Store(t, cfg)
	count := func(where string) {
		t.Helper()
		sn, err := s.Acquire(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer sn.Release()
		var rows, distinct int
		if err := s.DB.QueryRowContext(context.Background(),
			"SELECT count(*), count(DISTINCT ts) FROM "+sn.From(t.Context(), store.MetricsHistograms).String()+" WHERE tenant_id = 't1'").Scan(&rows, &distinct); err != nil {
			t.Fatal(err)
		}
		if rows != 20 || distinct != 20 {
			t.Fatalf("%s: histograms=%d distinct=%d, want 20 and 20 (missing or duplicated)", where, rows, distinct)
		}
	}
	count("after SIGKILL and replay")
	if err := s.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	count("after a flush of the replayed rows")
}
