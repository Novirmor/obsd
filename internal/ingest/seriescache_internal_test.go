package ingest

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
)

// requireSameDecode decodes body in full, then twice through the cache, and
// compares everything the writer uses.
func requireSameDecode(t *testing.T, body []byte, cache *seriesCache) (found int) {
	t.Helper()
	full, _, _, fullRej, fullErr := decodeRemoteWriteV1(body, len(body), nil)
	for range 2 {
		found = 0
		got, _, _, rej, err := decodeRemoteWriteV1(body, len(body), cache)
		if (err == nil) != (fullErr == nil) || rej != fullRej || len(got) != len(full) {
			t.Fatalf("cached: %d series, rejected %d, %v; full: %d, %d, %v", len(got), rej, err, len(full), fullRej, fullErr)
		}
		for i := range got {
			want := full[i]
			want.Labels = slices.Clone(want.Labels)
			id, name, ls := got[i].identity()
			if got[i].rawLabels != nil {
				found++
				ls = got[i].decodeKnownLabels()
			}
			wantID, wantName, wantLs := want.identity()
			if id != wantID || name != wantName || !slices.Equal(ls, wantLs) {
				t.Fatalf("series %d: cached %d %q %v, full %d %q %v", i, id, name, ls, wantID, wantName, wantLs)
			}
			same := func(a, b Sample) bool {
				return a.T == b.T && a.Stale == b.Stale && math.Float64bits(a.V) == math.Float64bits(b.V)
			}
			if !slices.EqualFunc(got[i].Samples, want.Samples, same) || len(got[i].Histograms) != len(want.Histograms) {
				t.Fatalf("series %d: samples differ: %v, %v", i, got[i], want)
			}
		}
	}
	return found
}

func TestSeriesCacheDecodesTheSame(t *testing.T) {
	label := func(kv ...string) (ls []prompb.Label) {
		for i := 0; i < len(kv); i += 2 {
			ls = append(ls, prompb.Label{Name: kv[i], Value: kv[i+1]})
		}
		return ls
	}
	one := []prompb.Sample{{Timestamp: 1000, Value: 1.5}}
	named := label("__name__", "up", "job", "a")
	for name, tc := range map[string]struct {
		ts    prompb.TimeSeries
		found int
	}{
		"plain":            {prompb.TimeSeries{Labels: named, Samples: one}, 1},
		"several samples":  {prompb.TimeSeries{Labels: named, Samples: []prompb.Sample{{Timestamp: 1, Value: 1}, {Timestamp: 2, Value: math.Inf(1)}}}, 1},
		"no samples":       {prompb.TimeSeries{Labels: named}, 1},
		"unsorted":         {prompb.TimeSeries{Labels: label("z", "1", "__name__", "up", "a", "2"), Samples: one}, 1},
		"repeated, empty":  {prompb.TimeSeries{Labels: label("__name__", "up", "a", "1", "a", "2", "b", ""), Samples: one}, 1},
		"no name":          {prompb.TimeSeries{Labels: label("job", "a"), Samples: one}, 0},
		"no labels":        {prompb.TimeSeries{Samples: one}, 0},
		"with a histogram": {prompb.TimeSeries{Labels: named, Histograms: []prompb.Histogram{{Timestamp: 1}}}, 0},
		"with an exemplar": {prompb.TimeSeries{Labels: named, Samples: one, Exemplars: []prompb.Exemplar{{Value: 1}}}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			raw, err := (&prompb.WriteRequest{Timeseries: []prompb.TimeSeries{tc.ts}}).Marshal()
			if err != nil {
				t.Fatal(err)
			}
			if found := requireSameDecode(t, raw, newSeriesCache(10)); found != tc.found {
				t.Fatalf("%d series found in the cache, want %d", found, tc.found)
			}
		})
	}
}

// A label after the samples belongs to the series, so its leading labels
// alone must not be taken for the whole set, now or for a later request.
func TestSeriesCacheLabelAfterSamples(t *testing.T) {
	enc := func(m interface{ Marshal() ([]byte, error) }) []byte {
		b, err := m.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	field := func(b []byte, num protowire.Number, v []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(b, num, protowire.BytesType), v)
	}
	name := enc(&prompb.Label{Name: "__name__", Value: "up"})
	short := field(field(nil, 1, name), 2, enc(&prompb.Sample{Timestamp: 1, Value: 1}))
	long := field(slices.Clone(short), 1, enc(&prompb.Label{Name: "job", Value: "a"}))
	for _, order := range [][2][]byte{{short, long}, {long, short}} {
		cache := newSeriesCache(10)
		for _, ts := range order {
			requireSameDecode(t, field(nil, 1, ts), cache)
		}
	}
}

func TestSeriesCacheIsBounded(t *testing.T) {
	cache := newSeriesCache(5)
	for r := range 4 {
		var wr prompb.WriteRequest
		for i := range 8 {
			wr.Timeseries = append(wr.Timeseries, prompb.TimeSeries{Labels: []prompb.Label{{Name: model.MetricName, Value: fmt.Sprintf("m%d_%d", r, i)}}})
		}
		raw, err := wr.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		requireSameDecode(t, raw, cache)
		if n := len(cache.m); n == 0 || n > 5 {
			t.Fatalf("%d entries, want 1 to 5", n)
		}
	}
}

// A series known to the decoder still needs its labels written when it is
// new to the day.
func TestSeriesCacheWritesLabelsOnANewDay(t *testing.T) {
	cfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "catalog.ducklake")
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	st, err := store.Open(t.Context(), cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close(context.Background()) })
	svc := NewService(cfg, st, log)
	svc.Router = NewRouter(st, time.Second, log) // every ingest server has one
	for day := range 2 {
		raw, err := (&prompb.WriteRequest{Timeseries: []prompb.TimeSeries{{
			Labels:  []prompb.Label{{Name: "__name__", Value: "up"}, {Name: "job", Value: "a"}},
			Samples: []prompb.Sample{{Timestamp: 1767312000000 + int64(day)*86400000, Value: 1}},
		}}}).Marshal()
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest("POST", "/api/v1/write", bytes.NewReader(snappy.Encode(nil, raw)))
		series, _, size, _, err := svc.DecodeRemoteWrite(r)
		if err != nil {
			t.Fatal(err)
		}
		if cached := series[0].rawLabels != nil; cached != (day == 1) {
			t.Fatalf("day %d: from the cache: %v", day, cached)
		}
		if _, err := svc.WriteSeries("t1", series, nil, size); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	var days, ids int
	err = st.DB.QueryRowContext(t.Context(), `SELECT count(DISTINCT day), count(DISTINCT series_id) FROM lake.metrics_series
		WHERE metric_name = 'up' AND labels['job'] = 'a'`).Scan(&days, &ids)
	if err != nil || days != 2 || ids != 1 {
		t.Fatalf("days %d, series %d, %v; want 2 and 1", days, ids, err)
	}
}

// A cached series carries no labels until it is expanded for a peer.
func TestExpandedSeriesReachesAPeerWithLabels(t *testing.T) {
	raw, err := (&prompb.WriteRequest{Timeseries: []prompb.TimeSeries{{
		Labels: []prompb.Label{{Name: "job", Value: "a"}, {Name: "__name__", Value: "up"}},
	}}}).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	cache := newSeriesCache(10)
	requireSameDecode(t, raw, cache)
	series, _, _, _, err := decodeRemoteWriteV1(raw, len(raw), cache)
	if err != nil || series[0].rawLabels == nil {
		t.Fatalf("not from the cache: %v", err)
	}
	series[0].expand()
	payload, err := EncodePeerMetrics(PeerMetricsPayload{Tenant: "t1", Series: series})
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodePeerMetrics(payload, 1<<20)
	want := model.Labels{{Name: "__name__", Value: "up"}, {Name: "job", Value: "a"}}
	if err != nil || !slices.Equal(got.Series[0].Labels, want) {
		t.Fatalf("the peer got %+v, %v", got, err)
	}
}
