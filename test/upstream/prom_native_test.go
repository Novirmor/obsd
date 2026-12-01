package upstream_test

import (
	"bytes"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"testing"
)

// TestNativeHistogramAPI replays the checked-in Prometheus 3.7 remote-write
// body and requires query/query_range to return Prometheus' own JSON, both
// from the hot buffer and after a flush.
func TestNativeHistogramAPI(t *testing.T) {
	h := backend(t)
	body, err := os.ReadFile("testdata/prom/native_histogram.bin")
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequestWithContext(t.Context(), "POST", "/api/v1/write", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "snappy")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusNoContent {
		t.Fatalf("remote write: %d %s", w.Code, w.Body.String())
	}

	var instant, ranged struct {
		Status string `json:"status"`
		Data   any    `json:"data"`
	}
	ib, err := os.ReadFile("testdata/prom/native_histogram_instant.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(ib, &instant); err != nil {
		t.Fatal(err)
	}
	rb, err := os.ReadFile("testdata/prom/native_histogram_range.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(rb, &ranged); err != nil {
		t.Fatal(err)
	}
	// The sample timestamp is part of the Prometheus fixture.
	var sampleTime int64
	{
		m := instant.Data.(map[string]any)
		result := m["result"].([]any)
		hp := result[0].(map[string]any)["histogram"].([]any)
		sampleTime = int64(hp[0].(float64))
	}

	check := func(t *testing.T) {
		query := func(path string, q url.Values) any {
			req := httptest.NewRequestWithContext(t.Context(), "GET", path+"?"+q.Encode(), nil)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if w.Code != http.StatusOK {
				t.Fatalf("%s: %d %s", path, w.Code, w.Body.String())
			}
			var env struct {
				Status string          `json:"status"`
				Data   json.RawMessage `json:"data"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
				t.Fatal(err)
			}
			if env.Status != "success" {
				t.Fatalf("%s: %s", path, w.Body.String())
			}
			var data any
			if err := json.Unmarshal(env.Data, &data); err != nil {
				t.Fatal(err)
			}
			return data
		}
		sec := strconv.FormatInt(sampleTime, 10)
		gotInstant := query("/api/v1/query", url.Values{"query": {"nh_golden_seconds"}, "time": {sec}})
		if !jsonEqual(gotInstant, instant.Data) {
			got, _ := json.Marshal(gotInstant)
			want, _ := json.Marshal(instant.Data)
			t.Fatalf("instant JSON differs from Prometheus:\n got %s\nwant %s", got, want)
		}
		gotRange := query("/api/v1/query_range", url.Values{
			"query": {"nh_golden_seconds"}, "start": {sec}, "end": {sec}, "step": {"1s"},
		})
		if !jsonEqual(gotRange, ranged.Data) {
			got, _ := json.Marshal(gotRange)
			want, _ := json.Marshal(ranged.Data)
			t.Fatalf("range JSON differs from Prometheus:\n got %s\nwant %s", got, want)
		}
	}
	t.Run("hot", check)
	request(t, h, "POST", "/api/v1/admin/flush", "", nil, http.StatusNoContent)
	t.Run("lake", check)
}

// jsonEqual compares decoded API payloads, treating numbers by value.
func jsonEqual(a, b any) bool {
	af, aok := a.(float64)
	bf, bok := b.(float64)
	if aok && bok {
		if math.IsNaN(af) || math.IsNaN(bf) {
			return math.IsNaN(af) && math.IsNaN(bf)
		}
		return af == bf
	}
	switch av := a.(type) {
	case map[string]any:
		bv, ok := b.(map[string]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for k, v := range av {
			if !jsonEqual(v, bv[k]) {
				return false
			}
		}
		return true
	case []any:
		bv, ok := b.([]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for i := range av {
			if !jsonEqual(av[i], bv[i]) {
				return false
			}
		}
		return true
	}
	return a == b
}
