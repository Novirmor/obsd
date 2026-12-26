package upstream_test

import (
	"encoding/json"
	"maps"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"strconv"
	"testing"
)

// Adapted from Grafana Loki's TestEngine_RangeQuery (see testdata/SOURCES.md).
// Its mock supplies already-extracted samples; push real lines at the same
// offsets instead. Anchor the clock after 1970 to avoid ambiguous epoch units.
const epoch = 1700000000

func pushLines(t *testing.T, h http.Handler, app string, lines map[int]string) {
	t.Helper()
	var values [][2]string
	for sec := 0; sec <= 180; sec++ {
		if line, ok := lines[sec]; ok {
			values = append(values, [2]string{strconv.FormatInt(int64(epoch+sec)*1e9, 10), line})
		}
	}
	b, err := json.Marshal(map[string]any{"streams": []any{map[string]any{"stream": map[string]string{"app": app}, "values": values}}})
	if err != nil {
		t.Fatal(err)
	}
	request(t, h, "POST", "/loki/api/v1/push", "application/json", b, 204)
}

type matrixCase struct {
	query     string
	end, step int
	want      map[string][]float64 // app -> samples, empty key for ungrouped results
}

func (c matrixCase) check(t *testing.T, h http.Handler, ungroupedStream bool) {
	t.Helper()
	q := url.Values{"query": {c.query}, "start": {strconv.Itoa(epoch + 60)}, "end": {strconv.Itoa(epoch + c.end)}, "step": {strconv.Itoa(c.step)}}
	b := request(t, h, "GET", "/loki/api/v1/query_range?"+q.Encode(), "", nil, 200)
	r := decode[struct {
		Data struct {
			ResultType string
			Result     []struct {
				Metric map[string]string
				Values [][]json.RawMessage
			}
		}
	}](t, b)
	if r.Data.ResultType != "matrix" || len(r.Data.Result) != len(c.want) {
		t.Fatalf("unexpected matrix for %s: %s", c.query, b)
	}
	seen := map[string]bool{}
	for _, s := range r.Data.Result {
		app := s.Metric["app"]
		want, ok := c.want[app]
		if !ok || seen[app] || len(s.Values) != len(want) {
			t.Fatalf("unexpected series for %s: %s", c.query, b)
		}
		seen[app] = true
		wantLabels := map[string]string{}
		if app != "" {
			wantLabels["app"] = app
		}
		// The upstream storage mock has no push-time label enrichment.
		if ungroupedStream {
			wantLabels["service_name"], wantLabels["detected_level"] = app, "unknown"
		}
		if !maps.Equal(s.Metric, wantLabels) {
			t.Fatalf("labels: got %v, want %v", s.Metric, wantLabels)
		}
		for i, p := range s.Values {
			if len(p) != 2 {
				t.Fatalf("invalid sample: %s", p)
			}
			ts := decode[int](t, p[0])
			v, err := strconv.ParseFloat(decode[string](t, p[1]), 64)
			if ts != epoch+60+i*c.step || err != nil || v != want[i] {
				t.Fatalf("%s app=%s step %d: got (%d,%v), want (%d,%v)", c.query, app, i, ts, v, epoch+60+i*c.step, want[i])
			}
		}
	}
}

func TestLokiRangeQuery(t *testing.T) {
	t.Run("filtered_rates", func(t *testing.T) {
		h := backend(t)
		for app, every := range map[string]int{"foo": 10, "bar": 5} {
			lines := map[int]string{}
			for i := 0; i <= 180; i += every {
				lines[i] = "a bar"
			}
			lines[1] = "ignore me" // not part of the upstream filtered series
			pushLines(t, h, app, lines)
		}
		cases := []matrixCase{
			{`max by (app) (rate({app=~"foo|bar"} |~".+bar" [1m]))`, 180, 30, map[string][]float64{"foo": {.1, .1, .1, .1, .1}, "bar": {.2, .2, .2, .2, .2}}},
			{`max(rate({app=~"foo|bar"} |~".+bar" [1m]))`, 180, 30, map[string][]float64{"": {.2, .2, .2, .2, .2}}},
			{`sum(count_over_time({app=~"foo|bar"} |~".+bar" [1m])) by (app)`, 180, 30, map[string][]float64{"foo": {6, 6, 6, 6, 6}, "bar": {12, 12, 12, 12, 12}}},
		}
		hotAndLake(t, h, func(t *testing.T) {
			for _, c := range cases {
				t.Run(c.query, func(t *testing.T) { c.check(t, h, false) })
			}
		})
	})
	t.Run("byte_windows", func(t *testing.T) {
		h := backend(t)
		pushLines(t, h, "foo", map[int]string{45: "12345", 60: "", 75: "", 90: "", 105: "1234"})
		cases := []matrixCase{
			{`bytes_over_time({app="foo"}[30s])`, 120, 15, map[string][]float64{"foo": {5, 0, 0, 4, 4}}},
			{`bytes_over_time({app="foo"}[30s]) > bool 1`, 120, 15, map[string][]float64{"foo": {1, 0, 0, 1, 1}}},
		}
		hotAndLake(t, h, func(t *testing.T) {
			for _, c := range cases {
				t.Run(c.query, func(t *testing.T) { c.check(t, h, true) })
			}
		})
	})
}

// Answers recorded from Loki 3.5.0 for the same push. Loki returns the lists in
// random order; the fixture and obsd sort them.
func TestLokiDetected(t *testing.T) {
	raw, err := os.ReadFile("testdata/loki/detected.json")
	if err != nil {
		t.Fatal(err)
	}
	f := decode[struct {
		Push  json.RawMessage
		Cases []struct {
			Path     string
			Params   map[string]string
			Response any
		}
	}](t, raw)
	h := backend(t)
	request(t, h, "POST", "/loki/api/v1/push", "application/json", f.Push, 204)
	hotAndLake(t, h, func(t *testing.T) {
		for _, c := range f.Cases {
			t.Run(c.Path+" "+c.Params["query"], func(t *testing.T) {
				q := url.Values{}
				for k, v := range c.Params {
					q.Set(k, v)
				}
				got := decode[any](t, request(t, h, "GET", "/loki/api/v1/"+c.Path+"?"+q.Encode(), "", nil, 200))
				if !reflect.DeepEqual(got, c.Response) {
					g, _ := json.Marshal(got)
					w, _ := json.Marshal(c.Response)
					t.Errorf("got  %s\nwant %s", g, w)
				}
			})
		}
	})
}
