package store_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

func histPoint(ls model.Labels, ts int64, value float64) store.HistogramPoint {
	return store.HistogramPoint{
		SeriesID:         ls.Hash(),
		T:                ts,
		Schema:           1,
		ZeroThreshold:    0.001,
		ZeroCount:        0.5,
		Count:            value,
		Sum:              value * 2,
		CounterResetHint: 2,
		PosSpans:         []store.HistogramSpan{{O: -1, L: 2}},
		PosBuckets:       []float64{1, 2},
		NegSpans:         []store.HistogramSpan{{O: 0, L: 1}},
		NegBuckets:       []float64{3},
		CustomValues:     []float64{},
	}
}

func appendHistograms(t *testing.T, s *store.Store, tenant string, ls model.Labels, pts ...store.HistogramPoint) {
	t.Helper()
	b := store.Batch{SampleTenant: tenant}
	b.Add(store.MetricsSeries, store.SeriesRow(tenant, store.Day(time.UnixMilli(pts[0].T)), ls.Hash(), ls.Get(model.MetricName), ls))
	for _, p := range pts {
		b.Add(store.MetricsHistograms, store.HistogramRow(tenant, p))
	}
	if err := s.Append(store.SignalMetrics, &b); err != nil {
		t.Fatal(err)
	}
}

func scanHistogramRow(t *testing.T, s *store.Store, sn *store.Snapshot, tenant string) store.HistogramPoint {
	t.Helper()
	q := `SELECT series_id, epoch_ms(ts), schema, zero_threshold, zero_count, count, sum, counter_reset_hint,
		pos_spans, pos_buckets, neg_spans, neg_buckets, custom_values, stale, metric_name
		FROM ` + sn.From(t.Context(), store.MetricsHistograms).String() + ` WHERE tenant_id = ? ORDER BY ts`
	var p store.HistogramPoint
	var ts int64
	var posSpans, negSpans []any
	var posBuckets, negBuckets, custom []any
	var metric string
	if err := s.DB.QueryRowContext(context.Background(), q, tenant).Scan(
		&p.SeriesID, &ts, &p.Schema, &p.ZeroThreshold, &p.ZeroCount, &p.Count, &p.Sum, &p.CounterResetHint,
		&posSpans, &posBuckets, &negSpans, &negBuckets, &custom, &p.Stale, &metric); err != nil {
		t.Fatal(err)
	}
	p.T = ts
	if metric == "" {
		t.Fatal("metric_name was not derived from the series table")
	}
	spans := func(in []any) []store.HistogramSpan {
		out := make([]store.HistogramSpan, len(in))
		for i, v := range in {
			m := v.(map[string]any)
			out[i] = store.HistogramSpan{O: m["o"].(int32), L: m["l"].(uint32)}
		}
		return out
	}
	p.PosSpans, p.NegSpans = spans(posSpans), spans(negSpans)
	floats := func(in []any) []float64 {
		out := make([]float64, len(in))
		for i, v := range in {
			out[i] = v.(float64)
		}
		return out
	}
	p.PosBuckets, p.NegBuckets, p.CustomValues = floats(posBuckets), floats(negBuckets), floats(custom)
	return p
}

func TestMetricsHistogramsRoundTrip(t *testing.T) {
	s := testutil.Store(t, nil)
	ctx := context.Background()
	ls := model.Labels{{Name: "__name__", Value: "nh_roundtrip"}, {Name: "job", Value: "test"}}
	ts := time.Now().Truncate(time.Second).UnixMilli()
	want := histPoint(ls, ts, 11)
	want.Stale = false
	appendHistograms(t, s, "t1", ls, want)

	check := func(where string) {
		t.Helper()
		sn, err := s.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer sn.Release()
		got := scanHistogramRow(t, s, sn, "t1")
		if got.SeriesID != want.SeriesID || got.T != want.T || got.Schema != want.Schema ||
			got.ZeroThreshold != want.ZeroThreshold || got.ZeroCount != want.ZeroCount ||
			got.Count != want.Count || got.Sum != want.Sum || got.CounterResetHint != want.CounterResetHint ||
			got.Stale != want.Stale {
			t.Fatalf("%s: scalar fields differ:\n got %+v\nwant %+v", where, got, want)
		}
		if len(got.PosSpans) != 1 || got.PosSpans[0] != want.PosSpans[0] ||
			len(got.NegSpans) != 1 || got.NegSpans[0] != want.NegSpans[0] {
			t.Fatalf("%s: spans differ: %+v %+v", where, got.PosSpans, got.NegSpans)
		}
		if len(got.PosBuckets) != 2 || got.PosBuckets[0] != 1 || got.PosBuckets[1] != 2 ||
			len(got.NegBuckets) != 1 || got.NegBuckets[0] != 3 {
			t.Fatalf("%s: buckets differ: %+v %+v", where, got.PosBuckets, got.NegBuckets)
		}
	}
	check("hot")
	if err := s.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	check("lake")
}

// A series that switches type mid-range: a float row flushed to the lake,
// then a histogram row still hot, then a float row hot again.
func TestMetricsMixedTypeSeriesAcrossHotAndLake(t *testing.T) {
	s := testutil.Store(t, nil)
	ctx := context.Background()
	ls := model.Labels{{Name: "__name__", Value: "nh_mixed"}, {Name: "job", Value: "test"}}
	id := ls.Hash()
	base := time.Now().Add(-time.Hour).Truncate(time.Second).UnixMilli()
	writeFloat := func(ts int64, v float64) {
		b := store.Batch{SampleTenant: "t1"}
		b.Add(store.MetricsSeries, store.SeriesRow("t1", store.Day(time.UnixMilli(ts)), id, "nh_mixed", ls))
		b.Samples = append(b.Samples, store.MetricPoint{SeriesID: id, T: ts, V: v})
		if err := s.Append(store.SignalMetrics, &b); err != nil {
			t.Fatal(err)
		}
	}
	writeFloat(base, 1)
	if err := s.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	appendHistograms(t, s, "t1", ls, histPoint(ls, base+1000, 7))
	writeFloat(base+2000, 2)

	sn, err := s.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sn.Release()
	var floats, hists int
	if err := s.DB.QueryRowContext(ctx, "SELECT count(*) FROM "+sn.From(t.Context(), store.MetricsSamples).String()+" WHERE series_id = ?", id).Scan(&floats); err != nil {
		t.Fatal(err)
	}
	if err := s.DB.QueryRowContext(ctx, "SELECT count(*) FROM "+sn.From(t.Context(), store.MetricsHistograms).String()+" WHERE series_id = ?", id).Scan(&hists); err != nil {
		t.Fatal(err)
	}
	if floats != 2 || hists != 1 {
		t.Fatalf("mixed series: floats=%d histograms=%d, want 2 and 1", floats, hists)
	}
	// The lake copy must be gone from the hot-only view of the same IDs.
	if err := s.DB.QueryRowContext(ctx, "SELECT count(DISTINCT series_id) FROM "+sn.From(t.Context(), store.MetricsSeries).String()+" WHERE series_id = ?", id).Scan(&floats); err != nil {
		t.Fatal(err)
	}
	if floats != 1 {
		t.Fatalf("mixed series resolved to %d series, want 1", floats)
	}
}

// A segment written by an older process must replay unchanged: version 1
// (before the float-list and span tags) and version 2 (uncompressed).
func TestWALReplaysOlderSegments(t *testing.T) {
	for _, version := range []byte{1, 2} {
		t.Run(fmt.Sprintf("version %d", version), func(t *testing.T) { replayOlderSegment(t, version) })
	}
}

func replayOlderSegment(t *testing.T, version byte) {
	dir := t.TempDir()
	walDir := filepath.Join(dir, "wal")
	if err := os.MkdirAll(filepath.Join(walDir, store.SignalMetrics), 0o755); err != nil {
		t.Fatal(err)
	}
	ls := model.Labels{{Name: "__name__", Value: "nh_v1"}, {Name: "job", Value: "test"}}
	ts := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	// The layout both versions share: a version byte, fixed-layout samples,
	// generic row values.
	payload := []byte{version}
	putString := func(s string) {
		payload = binary.AppendUvarint(payload, uint64(len(s)))
		payload = append(payload, s...)
	}
	putString("t1")
	payload = binary.AppendUvarint(payload, 1) // samples
	payload = binary.LittleEndian.AppendUint64(payload, ls.Hash())
	payload = binary.LittleEndian.AppendUint64(payload, uint64(ts.UnixMilli()))
	payload = binary.LittleEndian.AppendUint64(payload, math.Float64bits(3.5))
	payload = append(payload, 0)               // stale
	payload = binary.AppendUvarint(payload, 1) // row tables
	putString(store.MetricsSeries.Name)
	payload = binary.AppendUvarint(payload, 1) // rows
	payload = binary.AppendUvarint(payload, 6) // fields
	payload = append(payload, 1)               // tagString: tenant
	putString("t1")
	payload = append(payload, 7) // tagTime: day
	payload = binary.AppendVarint(payload, ts.UnixNano())
	payload = append(payload, 2) // tagUint64: series_id
	payload = binary.LittleEndian.AppendUint64(payload, ls.Hash())
	payload = append(payload, 1) // tagString: metric_name
	putString("nh_v1")
	payload = append(payload, 9) // tagStrings: label keys
	payload = binary.AppendUvarint(payload, 2)
	putString("__name__")
	putString("job")
	payload = append(payload, 9) // tagStrings: label values
	payload = binary.AppendUvarint(payload, 2)
	putString("nh_v1")
	putString("test")
	payload = binary.AppendVarint(payload, 40)
	rec := binary.LittleEndian.AppendUint32(nil, uint32(len(payload)))
	rec = binary.LittleEndian.AppendUint32(rec, crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli)))
	rec = append(rec, payload...)
	if err := os.WriteFile(filepath.Join(walDir, store.SignalMetrics, "0000000000000001.wal"), rec, 0o644); err != nil {
		t.Fatal(err)
	}

	t.Setenv("OBSD_WAL_DIR", walDir)
	cfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "catalog")
	s := testutil.Store(t, cfg)
	var n, named int
	if err := s.DB.QueryRowContext(context.Background(),
		"SELECT count(*), count(metric_name) FROM "+mustSnapshot(t, s).From(t.Context(), store.MetricsSamples).String()).Scan(&n, &named); err != nil {
		t.Fatal(err)
	}
	if n != 1 || named != 1 {
		t.Fatalf("replayed v1 segment: samples=%d named=%d, want 1 and 1", n, named)
	}
}

func mustSnapshot(t *testing.T, s *store.Store) *store.Snapshot {
	t.Helper()
	sn, err := s.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sn.Release)
	return sn
}
