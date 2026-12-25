// Package loki implements the Loki HTTP API (push and query).
package loki

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/novirmor/obsd/internal/api/apiutil"
	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/query/logql"
	"github.com/novirmor/obsd/internal/query/promql"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/tenant"
)

type API struct {
	Engine  *logql.Engine
	Ingest  *ingest.Service
	Version string
}

type resp struct {
	Status    string `json:"status"`
	Data      any    `json:"data,omitempty"`
	ErrorType string `json:"errorType,omitempty"`
	Error     string `json:"error,omitempty"`
}

func ok(w http.ResponseWriter, data any) {
	apiutil.WriteJSON(w, http.StatusOK, resp{Status: "success", Data: data})
}

func fail(w http.ResponseWriter, err error) {
	code, typ := http.StatusInternalServerError, "internal"
	if errors.Is(err, logql.ErrBadQuery) {
		code, typ = http.StatusBadRequest, "bad_data"
	}
	if strings.Contains(err.Error(), "timed out") || strings.Contains(err.Error(), "context deadline") {
		code, typ = http.StatusServiceUnavailable, "timeout"
	}
	apiutil.WriteJSON(w, code, resp{Status: "error", ErrorType: typ, Error: err.Error()})
}

func badRequest(w http.ResponseWriter, err error) {
	apiutil.WriteJSON(w, http.StatusBadRequest, resp{Status: "error", ErrorType: "bad_data", Error: err.Error()})
}

func (a *API) RegisterWrite(mux *http.ServeMux, wrap func(http.Handler) http.Handler) {
	mux.Handle("POST /loki/api/v1/push", wrap(http.HandlerFunc(a.push)))
}

func (a *API) RegisterRead(mux *http.ServeMux, wrap func(http.Handler) http.Handler) {
	h := func(p string, fn http.HandlerFunc) {
		mux.Handle(p, wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Loki refuses a malformed form; running with the parameters that
			// did parse would answer another query than the one asked.
			if err := apiutil.Form(r); err != nil {
				badRequest(w, err)
				return
			}
			fn(w, r)
		})))
	}
	h("/loki/api/v1/query", a.query)
	h("/loki/api/v1/query_range", a.queryRange)
	h("/loki/api/v1/labels", a.labels)
	h("/loki/api/v1/label", a.labels)
	h("/loki/api/v1/label/{name}/values", a.labelValues)
	h("/loki/api/v1/series", a.series)
	h("/loki/api/v1/index/stats", a.stats)
	h("/loki/api/v1/index/volume", a.volume)
	h("/loki/api/v1/index/volume_range", a.volume)
	h("/loki/api/v1/detected_labels", func(w http.ResponseWriter, r *http.Request) {
		apiutil.WriteJSON(w, 200, map[string]any{"detectedLabels": []any{}})
	})
	h("/loki/api/v1/detected_fields", func(w http.ResponseWriter, r *http.Request) {
		apiutil.WriteJSON(w, 200, map[string]any{"fields": []any{}, "limit": 1000})
	})
	h("/loki/api/v1/patterns", func(w http.ResponseWriter, r *http.Request) { ok(w, []any{}) })
	h("/loki/api/v1/format_query", func(w http.ResponseWriter, r *http.Request) {
		if _, err := logql.Parse(r.FormValue("query")); err != nil {
			badRequest(w, err)
			return
		}
		ok(w, r.FormValue("query"))
	})
	h("/loki/api/v1/status/buildinfo", a.buildinfo)
	h("/loki/api/v1/drilldown-limits", func(w http.ResponseWriter, r *http.Request) {
		apiutil.WriteJSON(w, 200, map[string]any{"limits": map[string]any{}, "version": a.Version})
	})
}

func (a *API) buildinfo(w http.ResponseWriter, r *http.Request) {
	apiutil.WriteJSON(w, 200, map[string]string{"version": "3.0.0", "revision": a.Version, "branch": "obsd", "buildUser": "obsd", "goVersion": ""})
}

func (a *API) push(w http.ResponseWriter, r *http.Request) {
	t := tenant.From(r.Context())
	req, size, err := ingest.DecodeLokiPush(r, a.Ingest.MaxBody)
	if err != nil {
		code := http.StatusBadRequest
		if errors.Is(err, ingest.ErrDecodedTooLarge) {
			code = http.StatusRequestEntityTooLarge
		}
		http.Error(w, err.Error(), code)
		return
	}
	if err := a.Ingest.Limits.AllowBytes(t, size); err != nil {
		w.Header().Set("Retry-After", "1")
		http.Error(w, err.Error(), http.StatusTooManyRequests)
		return
	}
	b, n, err := a.Ingest.LConv.ConvertLoki(t, req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if n > 0 {
		if err := a.Ingest.WriteLogs(r.Context(), b, n); err != nil {
			code := http.StatusServiceUnavailable
			switch {
			case errors.Is(err, store.ErrInvalidUTF8), errors.Is(err, ingest.ErrBadRequest):
				code = http.StatusBadRequest
			case errors.Is(err, store.ErrRequestTooLarge):
				code = http.StatusRequestEntityTooLarge
			case errors.Is(err, ingest.ErrLimited):
				code = http.StatusTooManyRequests
				w.Header().Set("Retry-After", "1")
			case errors.Is(err, store.ErrBacklog):
				w.Header().Set("Retry-After", ingest.BacklogRetryAfter)
			case errors.Is(err, ingest.ErrPeerUncertain):
				w.Header().Set("Retry-After", "1")
			}
			http.Error(w, err.Error(), code)
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

func timeParam(r *http.Request, name string, def time.Time) (time.Time, error) {
	return apiutil.ParseTime(r.FormValue(name), def)
}

func (a *API) parseRange(r *http.Request) (time.Time, time.Time, error) {
	end, err := timeParam(r, "end", time.Now())
	if err != nil {
		return end, end, err
	}
	since := time.Hour
	if v := r.FormValue("since"); v != "" {
		if d, err := apiutil.ParseDuration(v); err == nil {
			since = d
		}
	}
	start, err := timeParam(r, "start", end.Add(-since))
	return start, end, err
}

func (a *API) run(w http.ResponseWriter, r *http.Request, req logql.Request) {
	res, err := a.Engine.Query(r.Context(), tenant.From(r.Context()), req)
	if err != nil {
		fail(w, err)
		return
	}
	ok(w, encode(res))
}

func (a *API) query(w http.ResponseWriter, r *http.Request) {
	ts, err := timeParam(r, "time", time.Now())
	if err != nil {
		badRequest(w, err)
		return
	}
	a.run(w, r, logql.Request{
		Query: r.FormValue("query"), Start: ts, End: ts, Instant: true,
		Limit: apiutil.IntParam(r, "limit", 100), Forward: r.FormValue("direction") == "forward",
	})
}

func (a *API) queryRange(w http.ResponseWriter, r *http.Request) {
	start, end, err := a.parseRange(r)
	if err != nil {
		badRequest(w, err)
		return
	}
	var step time.Duration
	if v := r.FormValue("step"); v != "" {
		if step, err = apiutil.ParseDuration(v); err != nil {
			badRequest(w, err)
			return
		}
	}
	a.run(w, r, logql.Request{
		Query: r.FormValue("query"), Start: start, End: end, Step: step,
		Limit: apiutil.IntParam(r, "limit", 100), Forward: r.FormValue("direction") == "forward",
	})
}

type stream struct {
	Stream map[string]string `json:"stream"`
	Values [][2]string       `json:"values"`
}

type series struct {
	Metric map[string]string `json:"metric"`
	Value  []any             `json:"value,omitempty"`
	Values [][]any           `json:"values,omitempty"`
}

func point(p promql.Point) []any {
	return []any{apiutil.TimeSeconds(p.T), apiutil.FormatFloat(p.V)}
}

func encode(res *logql.Result) map[string]any {
	stats := map[string]any{"summary": map[string]any{
		"bytesProcessedPerSecond": 0, "linesProcessedPerSecond": 0,
		"totalBytesProcessed": res.Stats.BytesScanned, "totalLinesProcessed": res.Stats.LinesScanned,
		"execTime": res.Stats.Duration.Seconds(), "queueTime": 0, "subqueries": 0, "totalEntriesReturned": 0,
	}}
	out := map[string]any{"resultType": res.Type, "stats": stats}
	switch res.Type {
	case logql.TypeStreams:
		ss := make([]stream, 0, len(res.Streams))
		total := 0
		for _, s := range res.Streams {
			vals := make([][2]string, len(s.Entries))
			for i, e := range s.Entries {
				vals[i] = [2]string{strconv.FormatInt(e.Ts, 10), e.Line}
			}
			total += len(vals)
			ss = append(ss, stream{Stream: s.Labels.Map(), Values: vals})
		}
		stats["summary"].(map[string]any)["totalEntriesReturned"] = total
		out["result"] = ss
	case logql.TypeScalar:
		out["result"] = point(res.Scalar)
	case logql.TypeVector:
		vs := make([]series, 0, len(res.Series))
		for _, s := range res.Series {
			vs = append(vs, series{Metric: s.Labels.Map(), Value: point(s.Points[len(s.Points)-1])})
		}
		out["result"] = vs
	default:
		ms := make([]series, 0, len(res.Series))
		for _, s := range res.Series {
			vals := make([][]any, len(s.Points))
			for i, p := range s.Points {
				vals[i] = point(p)
			}
			ms = append(ms, series{Metric: s.Labels.Map(), Values: vals})
		}
		out["result"] = ms
	}
	return out
}

func (a *API) labels(w http.ResponseWriter, r *http.Request) {
	start, end, err := a.parseRange(r)
	if err != nil {
		badRequest(w, err)
		return
	}
	res, err := a.Engine.LabelNames(r.Context(), tenant.From(r.Context()), r.FormValue("query"), start, end)
	if err != nil {
		fail(w, err)
		return
	}
	ok(w, res)
}

func (a *API) labelValues(w http.ResponseWriter, r *http.Request) {
	start, end, err := a.parseRange(r)
	if err != nil {
		badRequest(w, err)
		return
	}
	res, err := a.Engine.LabelValues(r.Context(), tenant.From(r.Context()), r.PathValue("name"), r.FormValue("query"), start, end)
	if err != nil {
		fail(w, err)
		return
	}
	ok(w, res)
}

func (a *API) series(w http.ResponseWriter, r *http.Request) {
	start, end, err := a.parseRange(r)
	if err != nil {
		badRequest(w, err)
		return
	}
	res, err := a.Engine.Series(r.Context(), tenant.From(r.Context()), r.Form["match[]"], start, end)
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

func (a *API) stats(w http.ResponseWriter, r *http.Request) {
	start, end, err := a.parseRange(r)
	if err != nil {
		badRequest(w, err)
		return
	}
	st, err := a.Engine.Stats(r.Context(), tenant.From(r.Context()), r.FormValue("query"), start, end)
	if err != nil {
		fail(w, err)
		return
	}
	apiutil.WriteJSON(w, 200, st)
}

func (a *API) volume(w http.ResponseWriter, r *http.Request) {
	start, end, err := a.parseRange(r)
	if err != nil {
		badRequest(w, err)
		return
	}
	var targets []string
	if v := r.FormValue("targetLabels"); v != "" {
		targets = strings.Split(v, ",")
	}
	res, err := a.Engine.Volume(r.Context(), tenant.From(r.Context()), r.FormValue("query"), start, end, targets, apiutil.IntParam(r, "limit", 100))
	if err != nil {
		fail(w, err)
		return
	}
	vs := make([]series, 0, len(res))
	for _, s := range res {
		vs = append(vs, series{Metric: s.Labels.Map(), Value: point(s.Points[0])})
	}
	ok(w, map[string]any{"resultType": "vector", "result": vs})
}
