package ingest_test

import (
	"context"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

func TestWriteNativeHistograms(t *testing.T) {
	st := testutil.Store(t, nil)
	w := ingest.NewMetricsWriter(st, nil, 0, &ingest.Stats{})
	ls := model.Labels{{Name: "__name__", Value: "nh_write"}, {Name: "job", Value: "test"}}
	ts := time.Now().Truncate(time.Second).UnixMilli()
	res, err := w.Write("t1", []ingest.Series{{
		Labels:  ls,
		Samples: []ingest.Sample{{T: ts, V: 1}},
		Histograms: []ingest.HistogramSample{{
			T: ts, Schema: 0, ZeroThreshold: 0.001, ZeroCount: 1, Count: 2, Sum: 3,
			CounterResetHint: 1, PosSpans: []store.HistogramSpan{{O: 0, L: 1}}, PosBuckets: []float64{2},
		}},
	}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.Samples != 1 || res.Histograms != 1 || res.Rejected != 0 {
		t.Fatalf("Result = %+v", res)
	}
	sn, err := st.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sn.Release()
	var floats, hists int
	if err := st.DB.QueryRowContext(context.Background(), "SELECT count(*) FROM "+sn.From(t.Context(), store.MetricsSamples).String()+" WHERE series_id = ?", ls.Hash()).Scan(&floats); err != nil {
		t.Fatal(err)
	}
	if err := st.DB.QueryRowContext(context.Background(), "SELECT count(*) FROM "+sn.From(t.Context(), store.MetricsHistograms).String()+" WHERE series_id = ?", ls.Hash()).Scan(&hists); err != nil {
		t.Fatal(err)
	}
	if floats != 1 || hists != 1 {
		t.Fatalf("visible rows: floats=%d histograms=%d", floats, hists)
	}
}

func TestWriteHistogramOnlySeries(t *testing.T) {
	st := testutil.Store(t, nil)
	w := ingest.NewMetricsWriter(st, nil, 0, &ingest.Stats{})
	ls := model.Labels{{Name: "__name__", Value: "nh_only"}}
	ts := time.Now().UnixMilli()
	res, err := w.Write("t1", []ingest.Series{{
		Labels:     ls,
		Histograms: []ingest.HistogramSample{{T: ts, Schema: 0, Count: 1, Sum: 1}},
	}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.Histograms != 1 || res.Samples != 0 || res.Rejected != 0 {
		t.Fatalf("Result = %+v", res)
	}
}

func TestWriteRejectsSeriesWithNoPoints(t *testing.T) {
	st := testutil.Store(t, nil)
	w := ingest.NewMetricsWriter(st, nil, 0, &ingest.Stats{})
	res, err := w.Write("t1", []ingest.Series{{Labels: model.Labels{{Name: "__name__", Value: "empty"}}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.Rejected != 0 || res.Samples != 0 || res.Histograms != 0 {
		t.Fatalf("Result = %+v", res)
	}
}
