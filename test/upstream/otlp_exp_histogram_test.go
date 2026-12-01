package upstream_test

import (
	"encoding/json"
	"net/url"
	"testing"

	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
)

// TestOTLPExpHistogramNative ingests an OTLP exponential histogram with
// OBSD_OTLP_EXP_HISTOGRAMS=native and requires Prometheus 3.7's own answers
// to the same body, hot and after a flush: the selector, query_range,
// histogram_quantile over rate, histogram_count/sum and a sum by.
func TestOTLPExpHistogramNative(t *testing.T) {
	t.Setenv("OBSD_OTLP_EXP_HISTOGRAMS", "native")
	h := backend(t)
	body := request(t, h, "POST", "/otlp/v1/metrics", "application/json", fixture(t, "otlp/exp_histogram.json"), 200)
	reply := pmetricotlp.NewExportResponse()
	if err := reply.UnmarshalJSON(body); err != nil {
		t.Fatal(err)
	}
	if n := reply.PartialSuccess().RejectedDataPoints(); n != 0 {
		t.Fatalf("%d points rejected", n)
	}
	var golden struct {
		Cases []struct {
			Endpoint string            `json:"endpoint"`
			Params   map[string]string `json:"params"`
			Data     any               `json:"data"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(fixture(t, "prom/otlp_exp_histogram_queries.json"), &golden); err != nil {
		t.Fatal(err)
	}
	hotAndLake(t, h, func(t *testing.T) {
		for _, c := range golden.Cases {
			q := url.Values{}
			for k, v := range c.Params {
				q.Set(k, v)
			}
			b := request(t, h, "GET", c.Endpoint+"?"+q.Encode(), "", nil, 200)
			got := decode[struct {
				Status string `json:"status"`
				Data   any    `json:"data"`
			}](t, b)
			if got.Status != "success" || !jsonEqual(got.Data, c.Data) {
				want, _ := json.Marshal(c.Data)
				t.Errorf("%s %s differs from Prometheus:\n got %s\nwant %s", c.Endpoint, c.Params["query"], b, want)
			}
		}
	})
}

// Without the variable the same body is stored as classic series, as
// before: dashboards keep their _bucket, _sum and _count queries.
func TestOTLPExpHistogramClassicByDefault(t *testing.T) {
	t.Setenv("OBSD_OTLP_EXP_HISTOGRAMS", "")
	h := backend(t)
	request(t, h, "POST", "/otlp/v1/metrics", "application/json", fixture(t, "otlp/exp_histogram.json"), 200)
	var golden struct {
		Cases []struct {
			Params map[string]string `json:"params"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(fixture(t, "prom/otlp_exp_histogram_queries.json"), &golden); err != nil {
		t.Fatal(err)
	}
	at := golden.Cases[0].Params["time"]
	for query, want := range map[string]int{
		"rpc_server_duration_seconds":        0,
		"rpc_server_duration_seconds_count":  1,
		"rpc_server_duration_seconds_sum":    1,
		"rpc_server_duration_seconds_bucket": 9, // le="0", 7 positive bounds, +Inf
	} {
		b := request(t, h, "GET", "/api/v1/query?"+url.Values{"query": {query}, "time": {at}}.Encode(), "", nil, 200)
		r := decode[struct {
			Data struct {
				Result []struct {
					Histogram any `json:"histogram"`
				}
			}
		}](t, b)
		if len(r.Data.Result) != want {
			t.Errorf("%s: %d series, want %d: %s", query, len(r.Data.Result), want, b)
		}
		for _, s := range r.Data.Result {
			if s.Histogram != nil {
				t.Errorf("%s: native histogram stored by default", query)
			}
		}
	}
}
