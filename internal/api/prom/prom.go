// Package prom implements the Prometheus HTTP API (query side and remote write).
package prom

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/prometheus/model/histogram"

	"github.com/novirmor/obsd/internal/api/apiutil"
	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/promql"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/tenant"
)

type API struct {
	Engine        *promql.Engine
	Ingest        *ingest.Service
	Log           *slog.Logger
	Retention     time.Duration
	Version       string
	Targets       func() map[string]any
	Rules         func(ruleType string) map[string]any
	Alerts        func() map[string]any
	Alertmanagers func() map[string]any
}

type response struct {
	Status    string   `json:"status"`
	Data      any      `json:"data,omitempty"`
	ErrorType string   `json:"errorType,omitempty"`
	Error     string   `json:"error,omitempty"`
	Warnings  []string `json:"warnings,omitempty"`
}

func ok(w http.ResponseWriter, data any) {
	apiutil.WriteJSON(w, http.StatusOK, response{Status: "success", Data: data})
}

func okWithWarnings(w http.ResponseWriter, data any, warnings []string) {
	apiutil.WriteJSON(w, http.StatusOK, response{Status: "success", Data: data, Warnings: warnings})
}

func fail(w http.ResponseWriter, err error) {
	code, typ := http.StatusInternalServerError, "internal"
	switch {
	case errors.Is(err, promql.ErrBadData):
		code, typ = http.StatusBadRequest, "bad_data"
	case errors.Is(err, promql.ErrTimeout):
		code, typ = http.StatusServiceUnavailable, "timeout"
	case errors.Is(err, promql.ErrExecution):
		code, typ = http.StatusUnprocessableEntity, "execution"
	}
	apiutil.WriteJSON(w, code, response{Status: "error", ErrorType: typ, Error: err.Error()})
}

func badData(w http.ResponseWriter, err error) {
	apiutil.WriteJSON(w, http.StatusBadRequest, response{Status: "error", ErrorType: "bad_data", Error: err.Error()})
}

func (a *API) RegisterWrite(mux *http.ServeMux, wrap func(http.Handler) http.Handler) {
	mux.Handle("POST /api/v1/write", wrap(http.HandlerFunc(a.remoteWrite)))
}

func (a *API) RegisterRead(mux *http.ServeMux, wrap func(http.Handler) http.Handler) {
	h := func(pattern string, fn http.HandlerFunc) { mux.Handle(pattern, wrap(fn)) }
	h("/api/v1/query", a.query)
	h("/api/v1/query_range", a.queryRange)
	h("/api/v1/series", a.series)
	h("/api/v1/labels", a.labels)
	h("/api/v1/label/{name}/values", a.labelValues)
	h("/api/v1/metadata", a.metadata)
	h("/api/v1/query_exemplars", func(w http.ResponseWriter, r *http.Request) { ok(w, []any{}) })
	h("/api/v1/format_query", a.formatQuery)
	h("/api/v1/parse_query", a.formatQuery)
	h("/api/v1/rules", func(w http.ResponseWriter, r *http.Request) {
		if a.Rules != nil {
			ok(w, a.Rules(r.URL.Query().Get("type")))
			return
		}
		ok(w, map[string]any{"groups": []any{}})
	})
	h("/api/v1/alerts", func(w http.ResponseWriter, r *http.Request) {
		if a.Alerts != nil {
			ok(w, a.Alerts())
			return
		}
		ok(w, map[string]any{"alerts": []any{}})
	})
	h("/api/v1/alertmanagers", func(w http.ResponseWriter, r *http.Request) {
		if a.Alertmanagers != nil {
			ok(w, a.Alertmanagers())
			return
		}
		ok(w, map[string]any{"activeAlertmanagers": []any{}, "droppedAlertmanagers": []any{}})
	})
	h("/api/v1/targets", func(w http.ResponseWriter, r *http.Request) {
		if a.Targets != nil {
			ok(w, a.Targets())
			return
		}
		ok(w, map[string]any{"activeTargets": []any{}, "droppedTargets": []any{}})
	})
	h("/api/v1/status/buildinfo", func(w http.ResponseWriter, r *http.Request) {
		ok(w, map[string]any{"version": "3.0.0", "revision": a.Version, "branch": "obsd", "buildUser": "obsd", "buildDate": "", "goVersion": ""})
	})
	h("/api/v1/status/runtimeinfo", func(w http.ResponseWriter, r *http.Request) {
		ok(w, map[string]any{"startTime": startTime, "storageRetention": a.Retention.String()})
	})
	h("/api/v1/status/flags", func(w http.ResponseWriter, r *http.Request) { ok(w, map[string]string{}) })
	h("/api/v1/status/config", func(w http.ResponseWriter, r *http.Request) { ok(w, map[string]string{"yaml": ""}) })
}

var startTime = time.Now().UTC()

func (a *API) parseRange(r *http.Request) (time.Time, time.Time, error) {
	now := time.Now()
	start, err := apiutil.ParsePromTime(r.FormValue("start"), now.Add(-a.Retention))
	if err != nil {
		return start, start, err
	}
	end, err := apiutil.ParsePromTime(r.FormValue("end"), now)
	if err != nil {
		return start, end, err
	}
	if end.Before(start) {
		return start, end, fmt.Errorf("end timestamp must not be before start timestamp")
	}
	return start, end, nil
}

func (a *API) query(w http.ResponseWriter, r *http.Request) {
	if err := apiutil.Form(r); err != nil {
		badData(w, err)
		return
	}
	ts, err := apiutil.ParsePromTime(r.FormValue("time"), time.Now())
	if err != nil {
		badData(w, err)
		return
	}
	res, err := a.Engine.Instant(r.Context(), tenant.From(r.Context()), r.FormValue("query"), ts)
	if err != nil {
		fail(w, err)
		return
	}
	okWithWarnings(w, encodeResult(res), res.Warnings)
}

func (a *API) queryRange(w http.ResponseWriter, r *http.Request) {
	if err := apiutil.Form(r); err != nil {
		badData(w, err)
		return
	}
	start, err := apiutil.ParsePromTime(r.FormValue("start"), time.Time{})
	if err != nil || start.IsZero() {
		badData(w, fmt.Errorf("invalid parameter \"start\": %w", err))
		return
	}
	end, err := apiutil.ParsePromTime(r.FormValue("end"), time.Time{})
	if err != nil || end.IsZero() {
		badData(w, fmt.Errorf("invalid parameter \"end\": %w", err))
		return
	}
	step, err := apiutil.ParseDuration(r.FormValue("step"))
	if err != nil {
		badData(w, fmt.Errorf("invalid parameter \"step\": %w", err))
		return
	}
	res, err := a.Engine.Range(r.Context(), tenant.From(r.Context()), r.FormValue("query"), start, end, step)
	if err != nil {
		fail(w, err)
		return
	}
	okWithWarnings(w, encodeResult(res), res.Warnings)
}

type sample struct {
	Metric     map[string]string `json:"metric"`
	Value      []any             `json:"value,omitempty"`
	Values     [][]any           `json:"values,omitempty"`
	Histogram  []any             `json:"histogram,omitempty"`
	Histograms [][]any           `json:"histograms,omitempty"`
}

func point(p promql.Point) []any {
	return []any{apiutil.TimeSeconds(p.T), apiutil.FormatFloat(p.V)}
}

// histJSON is the Prometheus API's histogram object. Field order matches the
// upstream encoder (count, sum, buckets).
type histJSON struct {
	Count   string  `json:"count"`
	Sum     string  `json:"sum"`
	Buckets [][]any `json:"buckets,omitempty"`
}

// histFloat renders a histogram number exactly like Prometheus'
// jsonutil.MarshalFloat: 'f' except for very small or very large magnitudes.
func histFloat(f float64) string {
	abs := math.Abs(f)
	format := byte('f')
	if abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	return strconv.FormatFloat(f, format, -1, 64)
}

func histogramJSON(h *histogram.FloatHistogram) histJSON {
	out := histJSON{Count: histFloat(h.Count), Sum: histFloat(h.Sum)}
	it := h.AllBucketIterator()
	for it.Next() {
		b := it.At()
		if b.Count == 0 {
			continue // Prometheus does not expose empty buckets
		}
		boundaries := 2 // exclusive on both sides
		switch {
		case b.LowerInclusive && b.UpperInclusive:
			boundaries = 3
		case b.LowerInclusive:
			boundaries = 1
		case b.UpperInclusive:
			boundaries = 0
		}
		out.Buckets = append(out.Buckets, []any{boundaries, histFloat(b.Lower), histFloat(b.Upper), histFloat(b.Count)})
	}
	return out
}

func histogramPoint(p promql.HistogramPoint) []any {
	return []any{apiutil.TimeSeconds(p.T), histogramJSON(p.H)}
}

func labelsMap(ls model.Labels) map[string]string {
	m := ls.Map()
	return m
}

func encodeResult(res *promql.Result) map[string]any {
	out := map[string]any{"resultType": res.Type}
	switch res.Type {
	case promql.TypeScalar:
		out["result"] = point(res.Scalar)
	case promql.TypeString:
		out["result"] = []any{apiutil.TimeSeconds(res.Scalar.T), res.String}
	case promql.TypeVector:
		rs := make([]sample, 0, len(res.Series))
		for _, s := range res.Series {
			sm := sample{Metric: labelsMap(s.Labels)}
			if len(s.Histograms) > 0 {
				sm.Histogram = histogramPoint(s.Histograms[len(s.Histograms)-1])
			} else {
				sm.Value = point(s.Points[len(s.Points)-1])
			}
			rs = append(rs, sm)
		}
		out["result"] = rs
	default:
		rs := make([]sample, 0, len(res.Series))
		for _, s := range res.Series {
			sm := sample{Metric: labelsMap(s.Labels)}
			if len(s.Points) > 0 {
				vals := make([][]any, len(s.Points))
				for i, p := range s.Points {
					vals[i] = point(p)
				}
				sm.Values = vals
			}
			if len(s.Histograms) > 0 {
				vals := make([][]any, len(s.Histograms))
				for i, p := range s.Histograms {
					vals[i] = histogramPoint(p)
				}
				sm.Histograms = vals
			}
			rs = append(rs, sm)
		}
		out["result"] = rs
	}
	return out
}

func (a *API) series(w http.ResponseWriter, r *http.Request) {
	if err := apiutil.Form(r); err != nil {
		badData(w, err)
		return
	}
	ms := r.Form["match[]"]
	if len(ms) == 0 {
		badData(w, errors.New("no match[] parameter provided"))
		return
	}
	sets, err := a.Engine.ParseMatchers(ms)
	if err != nil {
		fail(w, err)
		return
	}
	start, end, err := a.parseRange(r)
	if err != nil {
		badData(w, err)
		return
	}
	res, err := a.Engine.Series(r.Context(), tenant.From(r.Context()), sets, start, end, apiutil.IntParam(r, "limit", 0))
	if err != nil {
		fail(w, err)
		return
	}
	out := make([]map[string]string, len(res))
	for i, ls := range res {
		out[i] = ls.Map()
	}
	ok(w, out)
}

func (a *API) labels(w http.ResponseWriter, r *http.Request) {
	if err := apiutil.Form(r); err != nil {
		badData(w, err)
		return
	}
	sets, err := a.Engine.ParseMatchers(r.Form["match[]"])
	if err != nil {
		fail(w, err)
		return
	}
	start, end, err := a.parseRange(r)
	if err != nil {
		badData(w, err)
		return
	}
	res, err := a.Engine.LabelNames(r.Context(), tenant.From(r.Context()), sets, start, end, apiutil.IntParam(r, "limit", 0))
	if err != nil {
		fail(w, err)
		return
	}
	ok(w, res)
}

func (a *API) labelValues(w http.ResponseWriter, r *http.Request) {
	if err := apiutil.Form(r); err != nil {
		badData(w, err)
		return
	}
	name := r.PathValue("name")
	sets, err := a.Engine.ParseMatchers(r.Form["match[]"])
	if err != nil {
		fail(w, err)
		return
	}
	start, end, err := a.parseRange(r)
	if err != nil {
		badData(w, err)
		return
	}
	res, err := a.Engine.LabelValues(r.Context(), tenant.From(r.Context()), name, sets, start, end, apiutil.IntParam(r, "limit", 0))
	if err != nil {
		fail(w, err)
		return
	}
	ok(w, res)
}

func (a *API) metadata(w http.ResponseWriter, r *http.Request) {
	if err := apiutil.Form(r); err != nil {
		badData(w, err)
		return
	}
	res, err := a.Engine.Metadata(r.Context(), tenant.From(r.Context()), r.FormValue("metric"), apiutil.IntParam(r, "limit", 0))
	if err != nil {
		fail(w, err)
		return
	}
	ok(w, res)
}

func (a *API) formatQuery(w http.ResponseWriter, r *http.Request) {
	if err := apiutil.Form(r); err != nil {
		badData(w, err)
		return
	}
	expr, err := a.Engine.Parse(r.FormValue("query"))
	if err != nil {
		fail(w, err)
		return
	}
	if r.URL.Path == "/api/v1/parse_query" {
		ok(w, json.RawMessage(fmt.Sprintf("%q", expr.String())))
		return
	}
	ok(w, expr.Pretty(0))
}

func setRW2Headers(w http.ResponseWriter, samples, histograms int) {
	w.Header().Set("X-Prometheus-Remote-Write-Written-Samples", strconv.Itoa(samples))
	w.Header().Set("X-Prometheus-Remote-Write-Written-Histograms", strconv.Itoa(histograms))
	w.Header().Set("X-Prometheus-Remote-Write-Written-Exemplars", "0")
}

func (a *API) remoteWrite(w http.ResponseWriter, r *http.Request) {
	t, err := tenantFromWrite(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	v2 := ingest.IsRemoteWriteV2(r)
	series, meta, size, rejected, err := a.Ingest.DecodeRemoteWrite(r)
	if rejected > 0 {
		// Same counter as samples rejected later in the write path.
		a.Ingest.Stats.Rejected.Add(int64(rejected))
	}
	if err != nil {
		if v2 {
			setRW2Headers(w, 0, 0)
		}
		code := http.StatusBadRequest
		if errors.Is(err, ingest.ErrDecodedTooLarge) {
			code = http.StatusRequestEntityTooLarge
		}
		http.Error(w, err.Error(), code)
		return
	}
	res, err := a.Ingest.WriteSeries(t, series, meta, size)
	if err != nil {
		if v2 {
			setRW2Headers(w, res.Samples, res.Histograms)
		}
		code := http.StatusInternalServerError
		switch {
		case errors.Is(err, ingest.ErrLimited):
			code = http.StatusTooManyRequests
			w.Header().Set("Retry-After", "1")
		case errors.Is(err, store.ErrInvalidUTF8):
			code = http.StatusBadRequest
		case errors.Is(err, store.ErrRequestTooLarge):
			code = http.StatusRequestEntityTooLarge
		case errors.Is(err, store.ErrBacklog), errors.Is(err, store.ErrDiskLow):
			code = http.StatusServiceUnavailable
			w.Header().Set("Retry-After", ingest.BacklogRetryAfter)
		case errors.Is(err, ingest.ErrPeerUncertain):
			code = http.StatusServiceUnavailable
			w.Header().Set("Retry-After", "1")
		}
		http.Error(w, err.Error(), code)
		return
	}
	if v2 {
		setRW2Headers(w, res.Samples, res.Histograms)
	}
	if res.Rejected > 0 && res.Reason != "" {
		// Some samples were dropped; remote write treats 4xx as non-retryable.
		http.Error(w, fmt.Sprintf("%d samples rejected: %s", res.Rejected, res.Reason), http.StatusBadRequest)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func tenantFromWrite(r *http.Request) (string, error) {
	t := tenant.From(r.Context())
	if t == "" {
		return "", tenant.ErrMissing
	}
	return t, nil
}
