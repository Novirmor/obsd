package ruler

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	promqlref "github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

func readState(t *testing.T, s *stateQueryable, maxt time.Time) (map[string][]float64, error) {
	t.Helper()
	q, err := s.Querier(maxt.Add(-time.Hour).UnixMilli(), maxt.UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	set := q.Select(t.Context(), false, nil, labels.MustNewMatcher(labels.MatchEqual, "__name__", "ALERTS_FOR_STATE"))
	out := map[string][]float64{}
	for set.Next() {
		it := set.At().Iterator(nil)
		for it.Next() == chunkenc.ValFloat {
			_, v := it.At()
			out[set.At().Labels().Get("job")] = append(out[set.At().Labels().Get("job")], v)
		}
	}
	return out, set.Err()
}

// A range selector does not show that a series ended, so the reader asks again
// just inside the lookback: job b was resolved before the restart.
func TestStateMarksEndedSeries(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	a := labels.FromStrings("__name__", "ALERTS_FOR_STATE", "job", "a")
	b := labels.FromStrings("__name__", "ALERTS_FOR_STATE", "job", "b")
	last := now.Add(-20 * time.Minute).UnixMilli()
	var asked []time.Time
	s := &stateQueryable{
		stop: t.Context(), retry: time.Second, backoff: time.Millisecond, log: slog.New(slog.DiscardHandler),
		matrix: func(_ context.Context, q string, at time.Time) (promqlref.Matrix, error) {
			if want := `{__name__="ALERTS_FOR_STATE"}[3600000ms]`; q != want || !at.Equal(now) {
				t.Errorf("asked %s at %v, want %s at %v", q, at, want, now)
			}
			return promqlref.Matrix{
				{Metric: a, Floats: []promqlref.FPoint{{T: last - 1000, F: 6}, {T: last, F: 7}}},
				{Metric: b, Floats: []promqlref.FPoint{{T: last, F: 8}}},
			}, nil
		},
		vector: func(_ context.Context, _ string, at time.Time) (promqlref.Vector, error) {
			asked = append(asked, at)
			return promqlref.Vector{{T: last, F: 7, Metric: a}}, nil
		},
	}
	got, err := readState(t, s, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(got["a"]) != 1 || got["a"][0] != 7 {
		t.Errorf("job a: %v, want its last value 7", got["a"])
	}
	if n := len(got["b"]); n != 2 || !value.IsStaleNaN(got["b"][1]) {
		t.Errorf("job b: %v, want 8 and a stale marker", got["b"])
	}
	if len(asked) != 1 || asked[0].UnixMilli() != last+staleLookback.Milliseconds()-1 {
		t.Errorf("checked at %v, want once, just inside the lookback of %d", asked, last)
	}
}

func TestStateWaitsForTheQueryAPI(t *testing.T) {
	calls := 0
	s := &stateQueryable{
		stop: t.Context(), retry: 5 * time.Second, backoff: time.Millisecond, log: slog.New(slog.DiscardHandler),
		matrix: func(context.Context, string, time.Time) (promqlref.Matrix, error) {
			if calls++; calls < 3 {
				return nil, errors.New("connection refused")
			}
			return nil, nil
		},
	}
	if _, err := readState(t, s, time.Now()); err != nil || calls != 3 {
		t.Fatalf("err %v after %d calls, want success on the third", err, calls)
	}
	// A stopped runner does not wait for the retries.
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	s.stop, s.retry, calls = stopped, time.Hour, -1000
	s.backoff = time.Hour
	if _, err := readState(t, s, time.Now()); err == nil {
		t.Fatal("no error from a stopped runner")
	}
}

func TestRemoteMatrix(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"job":"a"},"values":[[1700000000.29,"5"]]}]}}`))
	}))
	defer srv.Close()
	src := RemoteSource(srv.URL, "", "", nil)
	m, err := src.Matrix(t.Context(), "x[1h]", time.Now())
	if err != nil || len(m) != 1 || m[0].Metric.Get("job") != "a" || m[0].Floats[0] != (promqlref.FPoint{T: 1700000000290, F: 5}) {
		t.Fatalf("got %v, %v", m, err)
	}
	if _, err := src.Vector(t.Context(), "x", time.Now()); err == nil || !strings.Contains(err.Error(), "matrix") {
		t.Fatalf("a matrix as a vector: %v", err)
	}
}
