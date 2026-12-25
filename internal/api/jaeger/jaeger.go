// Package jaeger implements the Jaeger query HTTP API used by Jaeger UI and
// Grafana's Jaeger data source.
package jaeger

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-logfmt/logfmt"

	"github.com/novirmor/obsd/internal/api/apiutil"
	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/traces"
	"github.com/novirmor/obsd/internal/tenant"
)

type API struct {
	Engine        *traces.Engine
	DefaultWindow time.Duration
	SearchLimit   int
}

type envelope struct {
	Data   any        `json:"data"`
	Total  int        `json:"total"`
	Limit  int        `json:"limit"`
	Offset int        `json:"offset"`
	Errors []apiError `json:"errors"`
}

type apiError struct {
	Code    int    `json:"code"`
	Msg     string `json:"msg"`
	TraceID string `json:"traceID,omitempty"`
}

func ok(w http.ResponseWriter, data any, total int) {
	apiutil.WriteJSON(w, http.StatusOK, envelope{Data: data, Total: total})
}

func fail(w http.ResponseWriter, code int, err error) {
	apiutil.WriteJSON(w, code, envelope{Errors: []apiError{{Code: code, Msg: err.Error()}}})
}

// Register mounts the API under each prefix ("" and "/jaeger" typically).
func (a *API) Register(mux *http.ServeMux, wrap func(http.Handler) http.Handler, prefixes ...string) {
	for _, p := range prefixes {
		mux.Handle("GET "+p+"/api/services", wrap(http.HandlerFunc(a.services)))
		mux.Handle("GET "+p+"/api/services/{service}/operations", wrap(http.HandlerFunc(a.serviceOperations)))
		mux.Handle("GET "+p+"/api/operations", wrap(http.HandlerFunc(a.operations)))
		mux.Handle("GET "+p+"/api/traces", wrap(http.HandlerFunc(a.find)))
		mux.Handle("GET "+p+"/api/traces/{id}", wrap(http.HandlerFunc(a.get)))
		mux.Handle("GET "+p+"/api/dependencies", wrap(http.HandlerFunc(a.dependencies)))
	}
}

func micros(s string) (time.Time, bool) {
	if s == "" {
		return time.Time{}, false
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.UnixMicro(n).UTC(), true
}

func (a *API) window(r *http.Request) (time.Time, time.Time) {
	end, ok := micros(r.FormValue("end"))
	if !ok {
		end = time.Now().UTC()
	}
	start, ok := micros(r.FormValue("start"))
	if !ok {
		lb := a.DefaultWindow
		if v := r.FormValue("lookback"); v != "" && v != "custom" {
			if d, err := apiutil.ParseDuration(v); err == nil {
				lb = d
			}
		}
		start = end.Add(-lb)
	}
	return start, end
}

func (a *API) services(w http.ResponseWriter, r *http.Request) {
	start, end := a.window(r)
	s, err := a.Engine.Services(r.Context(), tenant.From(r.Context()), start, end)
	if err != nil {
		fail(w, http.StatusInternalServerError, err)
		return
	}
	ok(w, s, len(s))
}

func (a *API) serviceOperations(w http.ResponseWriter, r *http.Request) {
	start, end := a.window(r)
	ops, err := a.Engine.Operations(r.Context(), tenant.From(r.Context()), r.PathValue("service"), r.FormValue("spanKind"), start, end)
	if err != nil {
		fail(w, http.StatusInternalServerError, err)
		return
	}
	names := []string{}
	seen := map[string]bool{}
	for _, o := range ops {
		if !seen[o.Name] {
			seen[o.Name] = true
			names = append(names, o.Name)
		}
	}
	ok(w, names, len(names))
}

func (a *API) operations(w http.ResponseWriter, r *http.Request) {
	svc := r.FormValue("service")
	if svc == "" {
		fail(w, http.StatusBadRequest, fmt.Errorf("parameter 'service' is required"))
		return
	}
	start, end := a.window(r)
	ops, err := a.Engine.Operations(r.Context(), tenant.From(r.Context()), svc, r.FormValue("spanKind"), start, end)
	if err != nil {
		fail(w, http.StatusInternalServerError, err)
		return
	}
	ok(w, ops, len(ops))
}

// parseTags accepts JSON ({"k":"v"}), logfmt ("k=v k2=v2") and repeated tag=k:v.
func parseTags(r *http.Request) (map[string]string, error) {
	tags := map[string]string{}
	if raw := strings.TrimSpace(r.FormValue("tags")); raw != "" {
		if strings.HasPrefix(raw, "{") {
			var m map[string]any
			if err := json.Unmarshal([]byte(raw), &m); err != nil {
				return nil, fmt.Errorf("malformed 'tags' parameter: %w", err)
			}
			for k, v := range m {
				tags[k] = fmt.Sprint(v)
			}
		} else {
			d := logfmt.NewDecoder(strings.NewReader(raw))
			for d.ScanRecord() {
				for d.ScanKeyval() {
					tags[string(d.Key())] = string(d.Value())
				}
			}
			if err := d.Err(); err != nil {
				return nil, fmt.Errorf("malformed 'tags' parameter: %w", err)
			}
		}
	}
	for _, t := range r.Form["tag"] {
		k, v, found := strings.Cut(t, ":")
		if !found {
			return nil, fmt.Errorf("malformed 'tag' parameter %q, expected key:value", t)
		}
		tags[k] = v
	}
	return tags, nil
}

func (a *API) find(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm() // as Jaeger: a malformed pair counts as absent
	if ids := r.Form["traceID"]; len(ids) > 0 {
		var out []any
		for _, id := range ids {
			t, err := a.Engine.Get(r.Context(), tenant.From(r.Context()), ingest.NormalizeTraceID(id), time.Time{}, time.Time{})
			if err != nil {
				fail(w, http.StatusInternalServerError, err)
				return
			}
			if t != nil {
				out = append(out, toJaeger(t))
			}
		}
		ok(w, out, len(out))
		return
	}
	tags, err := parseTags(r)
	if err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	start, end := a.window(r)
	p := traces.FindParams{
		Service: r.FormValue("service"), Operation: r.FormValue("operation"), Tags: tags,
		Start: start, End: end, Limit: apiutil.IntParam(r, "limit", a.SearchLimit),
	}
	if p.Operation == "all" {
		p.Operation = ""
	}
	for name, dst := range map[string]*time.Duration{"minDuration": &p.MinDuration, "maxDuration": &p.MaxDuration} {
		if v := r.FormValue(name); v != "" {
			d, err := time.ParseDuration(v)
			if err != nil {
				fail(w, http.StatusBadRequest, fmt.Errorf("invalid %s: %w", name, err))
				return
			}
			*dst = d
		}
	}
	ts, err := a.Engine.Find(r.Context(), tenant.From(r.Context()), p)
	if err != nil {
		fail(w, http.StatusInternalServerError, err)
		return
	}
	out := make([]any, len(ts))
	for i := range ts {
		out[i] = toJaeger(&ts[i])
	}
	ok(w, out, len(out))
}

func (a *API) get(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm() // as Jaeger: a malformed pair counts as absent
	var start, end time.Time
	if s, ok := micros(r.FormValue("start")); ok {
		start = s
	}
	if e, ok := micros(r.FormValue("end")); ok {
		end = e
	}
	id := ingest.NormalizeTraceID(r.PathValue("id"))
	t, err := a.Engine.Get(r.Context(), tenant.From(r.Context()), id, start, end)
	if err != nil {
		fail(w, http.StatusInternalServerError, err)
		return
	}
	if t == nil {
		apiutil.WriteJSON(w, http.StatusNotFound, envelope{Errors: []apiError{{Code: 404, Msg: "trace not found", TraceID: id}}})
		return
	}
	ok(w, []any{toJaeger(t)}, 1)
}

func (a *API) dependencies(w http.ResponseWriter, r *http.Request) {
	end, ok2 := time.Now().UTC(), false
	if v := r.FormValue("endTs"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			end, ok2 = time.UnixMilli(n).UTC(), true
		}
	}
	_ = ok2
	lb := 24 * time.Hour
	if v := r.FormValue("lookback"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			lb = time.Duration(n) * time.Millisecond
		}
	}
	deps, err := a.Engine.Dependencies(r.Context(), tenant.From(r.Context()), end.Add(-lb), end)
	if err != nil {
		fail(w, http.StatusInternalServerError, err)
		return
	}
	ok(w, deps, len(deps))
}

// ---- Jaeger UI JSON model ----

type kv struct {
	Key   string `json:"key"`
	Type  string `json:"type"`
	Value any    `json:"value"`
}

type ref struct {
	RefType string `json:"refType"`
	TraceID string `json:"traceID"`
	SpanID  string `json:"spanID"`
}

type logEntry struct {
	Timestamp int64 `json:"timestamp"`
	Fields    []kv  `json:"fields"`
}

type span struct {
	TraceID       string     `json:"traceID"`
	SpanID        string     `json:"spanID"`
	OperationName string     `json:"operationName"`
	References    []ref      `json:"references"`
	StartTime     int64      `json:"startTime"`
	Duration      int64      `json:"duration"`
	Tags          []kv       `json:"tags"`
	Logs          []logEntry `json:"logs"`
	ProcessID     string     `json:"processID"`
	Warnings      []string   `json:"warnings"`
	Flags         int        `json:"flags"`
}

type process struct {
	ServiceName string `json:"serviceName"`
	Tags        []kv   `json:"tags"`
}

type trace struct {
	TraceID   string             `json:"traceID"`
	Spans     []span             `json:"spans"`
	Processes map[string]process `json:"processes"`
	Warnings  []string           `json:"warnings"`
}

// typed infers a Jaeger tag type from a stored string value.
func typed(k, v string) kv {
	switch v {
	case "true":
		return kv{k, "bool", true}
	case "false":
		return kv{k, "bool", false}
	}
	if n, err := strconv.ParseInt(v, 10, 64); err == nil && (len(v) < 16) {
		return kv{k, "int64", n}
	}
	if f, err := strconv.ParseFloat(v, 64); err == nil && strings.ContainsAny(v, ".eE") && !strings.ContainsAny(v, "xX") {
		return kv{k, "float64", f}
	}
	return kv{k, "string", v}
}

func tagsOf(ls model.Labels) []kv {
	out := make([]kv, 0, len(ls))
	for _, l := range ls {
		out = append(out, typed(l.Name, l.Value))
	}
	return out
}

func ensureJaegerProcess(out *trace, procIDs map[uint64]string, s *traces.Span) string {
	h := s.Resource.Hash() ^ model.Labels{{Name: "s", Value: s.Service}}.Hash()
	if pid, ok := procIDs[h]; ok {
		return pid
	}
	pid := fmt.Sprintf("p%d", len(procIDs)+1)
	procIDs[h] = pid
	var ptags []kv
	for _, l := range s.Resource {
		if l.Name != "service.name" {
			ptags = append(ptags, typed(l.Name, l.Value))
		}
	}
	if ptags == nil {
		ptags = []kv{}
	}
	out.Processes[pid] = process{ServiceName: s.Service, Tags: ptags}
	return pid
}

func jaegerSpanRefs(s *traces.Span) []ref {
	refs := []ref{}
	if s.ParentSpanID != "" {
		refs = append(refs, ref{"CHILD_OF", s.TraceID, s.ParentSpanID})
	}
	if s.LinksJSON == "" {
		return refs
	}
	var links []struct {
		TraceID string `json:"trace_id"`
		SpanID  string `json:"span_id"`
	}
	if json.Unmarshal([]byte(s.LinksJSON), &links) == nil {
		for _, l := range links {
			refs = append(refs, ref{"FOLLOWS_FROM", l.TraceID, l.SpanID})
		}
	}
	return refs
}

func jaegerSpanTags(s *traces.Span) []kv {
	tags := tagsOf(s.Attrs)
	if s.Kind != "" && s.Kind != "unspecified" && s.Kind != "internal" {
		tags = append(tags, kv{"span.kind", "string", s.Kind})
	}
	switch s.StatusCode {
	case "error":
		tags = append(tags, kv{"error", "bool", true}, kv{"otel.status_code", "string", "ERROR"})
	case "ok":
		tags = append(tags, kv{"otel.status_code", "string", "OK"})
	}
	if s.StatusMessage != "" {
		tags = append(tags, kv{"otel.status_description", "string", s.StatusMessage})
	}
	if s.ScopeName != "" {
		tags = append(tags, kv{"otel.scope.name", "string", s.ScopeName})
	}
	if s.ScopeVersion != "" {
		tags = append(tags, kv{"otel.scope.version", "string", s.ScopeVersion})
	}
	return tags
}

func jaegerSpanLogs(eventsJSON string) []logEntry {
	if eventsJSON == "" {
		return []logEntry{}
	}
	var evs []struct {
		TimeUnixNano int64             `json:"time_unix_nano"`
		Name         string            `json:"name"`
		Attributes   map[string]string `json:"attributes"`
	}
	if json.Unmarshal([]byte(eventsJSON), &evs) != nil {
		return []logEntry{}
	}
	logs := make([]logEntry, 0, len(evs))
	for _, ev := range evs {
		le := logEntry{Timestamp: ev.TimeUnixNano / 1000, Fields: []kv{{"event", "string", ev.Name}}}
		le.Fields = append(le.Fields, tagsOf(model.FromMap(ev.Attributes))...)
		logs = append(logs, le)
	}
	return logs
}

func toJaeger(t *traces.Trace) trace {
	out := trace{TraceID: t.TraceID, Processes: map[string]process{}}
	procIDs := map[uint64]string{}
	for i := range t.Spans {
		s := &t.Spans[i]
		pid := ensureJaegerProcess(&out, procIDs, s)
		js := span{
			TraceID: s.TraceID, SpanID: s.SpanID, OperationName: s.Name, StartTime: s.StartNs / 1000,
			Duration: s.DurationNs / 1000, ProcessID: pid, Flags: 1,
			References: jaegerSpanRefs(s),
			Tags:       jaegerSpanTags(s),
			Logs:       jaegerSpanLogs(s.EventsJSON),
		}
		out.Spans = append(out.Spans, js)
	}
	return out
}
