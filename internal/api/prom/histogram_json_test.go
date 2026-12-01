package prom

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/prompb"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/promql"
)

// goldenHistogram decodes the checked-in remote-write body and returns the
// label set, timestamp and float histogram of its single series. The same
// body produced the Prometheus API fixtures next to it.
func goldenHistogram(t *testing.T) (model.Labels, int64, *histogram.FloatHistogram) {
	t.Helper()
	raw, err := os.ReadFile("../../../test/upstream/testdata/prom/native_histogram.bin")
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := snappy.Decode(nil, raw)
	if err != nil {
		t.Fatal(err)
	}
	var wr prompb.WriteRequest
	if err := wr.Unmarshal(decoded); err != nil {
		t.Fatal(err)
	}
	if len(wr.Timeseries) != 1 || len(wr.Timeseries[0].Histograms) != 1 {
		t.Fatalf("fixture has %d series", len(wr.Timeseries))
	}
	ts := &wr.Timeseries[0]
	ls := make(model.Labels, len(ts.Labels))
	for i, l := range ts.Labels {
		ls[i] = model.Label{Name: l.Name, Value: l.Value}
	}
	hp := &ts.Histograms[0]
	return ls.Normalize(), hp.Timestamp, hp.ToFloatHistogram()
}

func fixtureData(t *testing.T, name string) any {
	t.Helper()
	b, err := os.ReadFile("../../../test/upstream/testdata/prom/" + name)
	if err != nil {
		t.Fatal(err)
	}
	var env struct {
		Data any `json:"data"`
	}
	if err := json.Unmarshal(b, &env); err != nil {
		t.Fatal(err)
	}
	return env.Data
}

func asJSON(t *testing.T, v any) any {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var out any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestHistogramJSONMatchesPrometheus(t *testing.T) {
	ls, ts, h := goldenHistogram(t)
	for _, tc := range []struct {
		name string
		res  *promql.Result
		file string
	}{
		{
			name: "instant",
			res: &promql.Result{Type: promql.TypeVector, Series: []promql.Series{{
				Labels: ls, Histograms: []promql.HistogramPoint{{T: ts, H: h}},
			}}},
			file: "native_histogram_instant.json",
		},
		{
			name: "range",
			res: &promql.Result{Type: promql.TypeMatrix, Series: []promql.Series{{
				Labels: ls, Histograms: []promql.HistogramPoint{{T: ts, H: h}},
			}}},
			file: "native_histogram_range.json",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, want := asJSON(t, encodeResult(tc.res)), fixtureData(t, tc.file)
			if !reflect.DeepEqual(got, want) {
				gotJSON, _ := json.MarshalIndent(got, "", " ")
				wantJSON, _ := json.MarshalIndent(want, "", " ")
				t.Fatalf("JSON differs from Prometheus:\n got %s\nwant %s", gotJSON, wantJSON)
			}
		})
	}
}

// A matrix series may hold float and histogram points at once; the API emits
// both arrays for it.
func TestHistogramJSONMixedMatrix(t *testing.T) {
	ls := model.Labels{{Name: "__name__", Value: "mixed"}}
	h := &histogram.FloatHistogram{
		Schema: 0, Count: 1, Sum: 2,
		PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []float64{1},
	}
	res := &promql.Result{Type: promql.TypeMatrix, Series: []promql.Series{{
		Labels:     ls,
		Points:     []promql.Point{{T: 1000, V: 1.5}},
		Histograms: []promql.HistogramPoint{{T: 2000, H: h}},
	}}}
	b, err := json.Marshal(encodeResult(res))
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Result []struct {
			Values     [][]any `json:"values"`
			Histograms [][]any `json:"histograms"`
		} `json:"result"`
	}
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Result) != 1 || len(got.Result[0].Values) != 1 || len(got.Result[0].Histograms) != 1 {
		t.Fatalf("mixed matrix encoding: %s", b)
	}
}

func TestHistogramFloatFormatting(t *testing.T) {
	for _, tc := range []struct {
		f    float64
		want string
	}{
		{0, "0"},
		{1, "1"},
		{0.001, "0.001"},
		{23.5, "23.5"},
		{1e-7, "1e-07"},
		{1e21, "1e+21"},
	} {
		if got := histFloat(tc.f); got != tc.want {
			t.Errorf("histFloat(%v) = %q, want %q", tc.f, got, tc.want)
		}
	}
}
