// Package ruler evaluates Prometheus alerting and recording rules using
// Prometheus' rules.Manager and dispatches alerts via notifier.Manager.
package ruler

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	promqlref "github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/rules"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/promql"
)

// LocalQueryFunc adapts obsd's in-process PromQL Engine to rules.QueryFunc.
func LocalQueryFunc(engine *promql.Engine, tenant string) rules.QueryFunc {
	return func(ctx context.Context, qs string, t time.Time) (promqlref.Vector, error) {
		res, err := engine.Instant(ctx, tenant, qs, t)
		if err != nil {
			return nil, err
		}
		switch res.Type {
		case promql.TypeVector:
			return toPromVector(res.Series), nil
		case promql.TypeScalar:
			return promqlref.Vector{{
				T:      res.Scalar.T,
				F:      res.Scalar.V,
				Metric: labels.EmptyLabels(),
			}}, nil
		default:
			return nil, fmt.Errorf("rule result is not a vector or scalar (got %s)", res.Type)
		}
	}
}

func toPromVector(series []promql.Series) promqlref.Vector {
	out := make(promqlref.Vector, 0, len(series))
	var b labels.Builder
	for _, s := range series {
		ls := toPromLabels(&b, s.Labels)
		if n := len(s.Points); n > 0 {
			p := s.Points[n-1]
			out = append(out, promqlref.Sample{T: p.T, F: p.V, Metric: ls})
			continue
		}
		if n := len(s.Histograms); n > 0 {
			h := s.Histograms[n-1]
			out = append(out, promqlref.Sample{T: h.T, H: h.H, Metric: ls})
		}
	}
	return out
}

func toPromLabels(b *labels.Builder, ml model.Labels) labels.Labels {
	b.Reset(labels.EmptyLabels())
	for _, l := range ml {
		b.Set(l.Name, l.Value)
	}
	return b.Labels()
}

// RemoteQueryFunc queries a remote Prometheus HTTP API (/api/v1/query).
func RemoteQueryFunc(baseURL, tenant, tenantHeader string, client *http.Client) rules.QueryFunc {
	base := strings.TrimRight(baseURL, "/")
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	return func(ctx context.Context, qs string, t time.Time) (promqlref.Vector, error) {
		u := fmt.Sprintf("%s/api/v1/query?query=%s&time=%s",
			base, url.QueryEscape(qs), strconv.FormatFloat(float64(t.UnixMilli())/1000.0, 'f', 3, 64))
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return nil, err
		}
		if tenant != "" && tenantHeader != "" {
			req.Header.Set(tenantHeader, tenant)
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("remote query HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		}
		return decodeRemoteQueryResponse(body)
	}
}

type remoteQueryResp struct {
	Status string `json:"status"`
	Error  string `json:"error"`
	Data   struct {
		ResultType string          `json:"resultType"`
		Result     json.RawMessage `json:"result"`
	} `json:"data"`
}

type remoteVectorSample struct {
	Metric map[string]string `json:"metric"`
	Value  [2]any            `json:"value"`
}

func decodeRemoteQueryResponse(body []byte) (promqlref.Vector, error) {
	var parsed remoteQueryResp
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("decode remote query response: %w", err)
	}
	if parsed.Status != "success" {
		return nil, fmt.Errorf("remote query error: %s", parsed.Error)
	}
	switch parsed.Data.ResultType {
	case "vector":
		var items []remoteVectorSample
		if err := json.Unmarshal(parsed.Data.Result, &items); err != nil {
			return nil, err
		}
		out := make(promqlref.Vector, 0, len(items))
		var b labels.Builder
		for _, it := range items {
			ts, val, err := parseJSONPair(it.Value)
			if err != nil {
				return nil, err
			}
			b.Reset(labels.EmptyLabels())
			for k, v := range it.Metric {
				b.Set(k, v)
			}
			out = append(out, promqlref.Sample{T: ts, F: val, Metric: b.Labels()})
		}
		return out, nil
	case "scalar":
		var pair [2]any
		if err := json.Unmarshal(parsed.Data.Result, &pair); err != nil {
			return nil, err
		}
		ts, val, err := parseJSONPair(pair)
		if err != nil {
			return nil, err
		}
		return promqlref.Vector{{T: ts, F: val, Metric: labels.EmptyLabels()}}, nil
	default:
		return nil, fmt.Errorf("remote rule result is not a vector or scalar (got %s)", parsed.Data.ResultType)
	}
}

func parseJSONPair(pair [2]any) (int64, float64, error) {
	tsFloat, ok := pair[0].(float64)
	if !ok {
		return 0, 0, fmt.Errorf("unexpected timestamp type %T", pair[0])
	}
	valStr, ok := pair[1].(string)
	if !ok {
		return 0, 0, fmt.Errorf("unexpected value type %T", pair[1])
	}
	val, err := strconv.ParseFloat(valStr, 64)
	if err != nil {
		return 0, 0, err
	}
	return int64(tsFloat * 1000), val, nil
}
