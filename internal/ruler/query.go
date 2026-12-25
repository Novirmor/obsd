// Package ruler evaluates Prometheus alerting and recording rules using
// Prometheus' rules.Manager and dispatches alerts via notifier.Manager.
package ruler

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	promqlref "github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/rules"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/logql"
	"github.com/novirmor/obsd/internal/query/promql"
)

// Source evaluates the queries of the ruler.
type Source struct {
	Vector rules.QueryFunc // PromQL rule expressions
	Logs   rules.QueryFunc // LogQL rule expressions
	Matrix MatrixFunc      // the alert state after a restart
}

// LocalSource evaluates queries with obsd's in-process engines.
func LocalSource(engine *promql.Engine, logs *logql.Engine, tenant string) Source {
	return Source{
		Vector: func(ctx context.Context, qs string, t time.Time) (promqlref.Vector, error) {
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
		},
		Logs: func(ctx context.Context, qs string, t time.Time) (promqlref.Vector, error) {
			res, err := logs.Query(ctx, tenant, logql.Request{Query: qs, Start: t, End: t, Instant: true})
			if err != nil {
				return nil, err
			}
			switch res.Type {
			case promql.TypeVector:
				return toPromVector(res.Series), nil
			case promql.TypeScalar:
				return promqlref.Vector{{T: res.Scalar.T, F: res.Scalar.V, Metric: labels.EmptyLabels()}}, nil
			default:
				return nil, fmt.Errorf("log rule result is not a vector or scalar (got %s)", res.Type)
			}
		},
		Matrix: func(ctx context.Context, qs string, t time.Time) (promqlref.Matrix, error) {
			res, err := engine.Instant(ctx, tenant, qs, t)
			if err != nil {
				return nil, err
			}
			if res.Type != promql.TypeMatrix {
				return nil, fmt.Errorf("query result is not a matrix (got %s)", res.Type)
			}
			out := make(promqlref.Matrix, 0, len(res.Series))
			var b labels.Builder
			for _, s := range res.Series {
				fs := make([]promqlref.FPoint, len(s.Points))
				for i, p := range s.Points {
					fs[i] = promqlref.FPoint{T: p.T, F: p.V}
				}
				out = append(out, promqlref.Series{Metric: toPromLabels(&b, s.Labels), Floats: fs})
			}
			return out, nil
		},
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

// RemoteSource queries a remote obsd, or any server with the Prometheus and,
// for LogQL rules, the Loki query API.
func RemoteSource(baseURL, tenant, tenantHeader string, client *http.Client) Source {
	base := strings.TrimRight(baseURL, "/")
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	get := func(ctx context.Context, path, qs string, t time.Time) (*remoteQueryResp, error) {
		u := fmt.Sprintf("%s%s?query=%s&time=%s",
			base, path, url.QueryEscape(qs), strconv.FormatFloat(float64(t.UnixMilli())/1000.0, 'f', 3, 64))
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
		var parsed remoteQueryResp
		if err := json.Unmarshal(body, &parsed); err != nil {
			return nil, fmt.Errorf("decode remote query response: %w", err)
		}
		if parsed.Status != "success" {
			return nil, fmt.Errorf("remote query error: %s", parsed.Error)
		}
		return &parsed, nil
	}
	return Source{
		Vector: func(ctx context.Context, qs string, t time.Time) (promqlref.Vector, error) {
			resp, err := get(ctx, "/api/v1/query", qs, t)
			if err != nil {
				return nil, err
			}
			return resp.vector()
		},
		Logs: func(ctx context.Context, qs string, t time.Time) (promqlref.Vector, error) {
			resp, err := get(ctx, "/loki/api/v1/query", qs, t)
			if err != nil {
				return nil, err
			}
			return resp.vector()
		},
		Matrix: func(ctx context.Context, qs string, t time.Time) (promqlref.Matrix, error) {
			resp, err := get(ctx, "/api/v1/query", qs, t)
			if err != nil {
				return nil, err
			}
			return resp.matrix()
		},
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

type remoteMatrixSeries struct {
	Metric map[string]string `json:"metric"`
	Values [][2]any          `json:"values"`
}

func (parsed *remoteQueryResp) matrix() (promqlref.Matrix, error) {
	if parsed.Data.ResultType != "matrix" {
		return nil, fmt.Errorf("remote query result is not a matrix (got %s)", parsed.Data.ResultType)
	}
	var items []remoteMatrixSeries
	if err := json.Unmarshal(parsed.Data.Result, &items); err != nil {
		return nil, err
	}
	out := make(promqlref.Matrix, 0, len(items))
	for _, it := range items {
		fs := make([]promqlref.FPoint, len(it.Values))
		for i, p := range it.Values {
			ts, val, err := parseJSONPair(p)
			if err != nil {
				return nil, err
			}
			fs[i] = promqlref.FPoint{T: ts, F: val}
		}
		out = append(out, promqlref.Series{Metric: labels.FromMap(it.Metric), Floats: fs})
	}
	return out, nil
}

func (parsed *remoteQueryResp) vector() (promqlref.Vector, error) {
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
	return int64(math.Round(tsFloat * 1000)), val, nil
}
