package logql

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/dustin/go-humanize"
	"github.com/google/uuid"

	"github.com/novirmor/obsd/internal/store"
)

// Detected labels and fields: what Grafana's Logs Drilldown offers as filters.
// The rules follow Loki 3.5; fixtures are in test/upstream/testdata/loki.

// DetectedLabel is a stream label worth a filter.
type DetectedLabel struct {
	Label       string `json:"label"`
	Cardinality int    `json:"cardinality"`
}

// DetectedField is a field of structured metadata or of the parsed lines.
type DetectedField struct {
	Label       string   `json:"label"`
	Type        string   `json:"type"`
	Cardinality int      `json:"cardinality"`
	Parsers     []string `json:"parsers"` // null for structured metadata
	JSONPath    []string `json:"jsonPath,omitempty"`
}

// alwaysDetected are offered even if their values look like ids.
var alwaysDetected = map[string]bool{"cluster": true, "namespace": true, "instance": true, "pod": true}

// DetectedLabels returns the labels of the matching streams, without those
// whose values are all numbers or UUIDs.
func (e *Engine) DetectedLabels(ctx context.Context, tenant, selector string, start, end time.Time) ([]DetectedLabel, error) {
	streams, err := e.matchStreams(ctx, tenant, []string{selector}, start, end)
	if err != nil {
		return nil, err
	}
	values := map[string]map[string]struct{}{}
	for _, ls := range streams {
		for _, l := range ls {
			if values[l.Name] == nil {
				values[l.Name] = map[string]struct{}{}
			}
			values[l.Name][l.Value] = struct{}{}
		}
	}
	out := []DetectedLabel{}
	for name, vs := range values {
		if alwaysDetected[name] || !allIDs(vs) {
			out = append(out, DetectedLabel{Label: name, Cardinality: len(vs)})
		}
	}
	slices.SortFunc(out, func(a, b DetectedLabel) int { return strings.Compare(a.Label, b.Label) })
	return out, nil
}

func allIDs(vs map[string]struct{}) bool {
	for v := range vs {
		if _, err := strconv.ParseFloat(v, 64); err == nil {
			continue
		}
		if _, err := uuid.Parse(v); err != nil {
			return false
		}
	}
	return true
}

type fieldStats struct {
	values   map[string]struct{}
	typ      string
	parsers  []string
	jsonPath []string
}

// DetectedFields looks at up to lines matching lines and returns up to limit
// fields. A query without a parser gets JSON or logfmt, whichever fits a line.
func (e *Engine) DetectedFields(ctx context.Context, tenant, query string, start, end time.Time, lines, limit int) ([]DetectedField, error) {
	fields, err := e.detectFields(ctx, tenant, query, start, end, lines)
	if err != nil {
		return nil, err
	}
	out := make([]DetectedField, 0, len(fields))
	for name, f := range fields {
		out = append(out, DetectedField{Label: name, Type: f.typ, Cardinality: len(f.values), Parsers: f.parsers, JSONPath: f.jsonPath})
	}
	slices.SortFunc(out, func(a, b DetectedField) int { return strings.Compare(a.Label, b.Label) })
	return out[:min(len(out), max(limit, 0))], nil
}

// DetectedFieldValues returns up to limit values of one field.
func (e *Engine) DetectedFieldValues(ctx context.Context, tenant, query, name string, start, end time.Time, lines, limit int) ([]string, error) {
	fields, err := e.detectFields(ctx, tenant, query, start, end, lines)
	if err != nil || fields[name] == nil {
		return nil, err
	}
	out := sortedKeys(fields[name].values)
	return out[:min(len(out), max(limit, 0))], nil
}

func (e *Engine) detectFields(ctx context.Context, tenant, query string, start, end time.Time, lines int) (map[string]*fieldStats, error) {
	expr, err := Parse(query)
	if err != nil {
		return nil, bad(err)
	}
	le, ok := expr.(*LogExpr)
	if !ok {
		return nil, bad(errors.New("only log selector is supported"))
	}
	if err := ValidateSelector(le.Matchers); err != nil {
		return nil, bad(err)
	}
	pushed, rest := SplitPushdown(le.Stages)
	pl, err := Compile(rest)
	if err != nil {
		return nil, bad(err)
	}
	if e.opts.MaxQueryLength > 0 && end.Sub(start) > e.opts.MaxQueryLength {
		start = end.Add(-e.opts.MaxQueryLength)
	}
	lines = max(1, min(lines, e.opts.MaxLines))
	var parsers []string
	for _, s := range le.Stages {
		if p, ok := s.(*ParserStage); ok && !slices.Contains(parsers, p.Kind) {
			parsers = append(parsers, p.Kind)
		}
	}
	fields := map[string]*fieldStats{}
	err = e.withSnapshot(ctx, func(ctx context.Context, sn *store.Snapshot) error {
		ev := &evaluator{e: e, ctx: ctx, sn: sn, tenant: tenant, markStream: true}
		n := 0
		return ev.scan(le, pushed, start.UnixNano(), end.UnixNano(), false, false, max(lines, 1000), func(l *Line) bool {
			before, body := maps.Clone(l.Labels), l.Body
			if !pl.Process(l) {
				return true
			}
			addLine(fields, l, before, body, parsers)
			n++
			return n < lines
		})
	})
	return fields, err
}

// addLine adds the fields of one line. before and body are its labels and text
// ahead of the pipeline, parsers the kinds the query names.
func addLine(fields map[string]*fieldStats, l *Line, before map[string]string, body string, parsers []string) {
	for k, v := range before {
		if !l.stream[k] {
			addField(fields, k, v, nil, nil)
		}
	}
	parsed := l.Labels
	if parsers == nil {
		body = l.Body
		parsers, parsed = parseLine(body, before)
	}
	var paths map[string][]string
	if slices.Contains(parsers, "json") {
		paths = jsonPaths(body)
	}
	for k, v := range parsed {
		if _, known := before[k]; known || strings.HasPrefix(k, "__error") {
			continue
		}
		addField(fields, k, v, parsers, paths[strings.TrimSuffix(k, "_extracted")])
	}
}

// parseLine tries JSON, then logfmt.
func parseLine(body string, labels map[string]string) ([]string, map[string]string) {
	for _, p := range []struct {
		name string
		fn   stageFn
	}{{"json", jsonParserStage(nil)}, {"logfmt", logfmtParserStage(nil)}} {
		l := &Line{Body: body, Labels: maps.Clone(labels)}
		p.fn(l)
		if l.Labels["__error__"] == "" || p.name == "logfmt" {
			return []string{p.name}, l.Labels
		}
	}
	return nil, nil
}

func addField(fields map[string]*fieldStats, name, value string, parsers, path []string) {
	typ := fieldType(value)
	f := fields[name]
	if f == nil {
		f = &fieldStats{values: map[string]struct{}{}, typ: typ}
		fields[name] = f
	}
	f.values[value] = struct{}{}
	if f.typ != typ {
		if (f.typ == "int" || f.typ == "float") && (typ == "int" || typ == "float") {
			f.typ = "float"
		} else {
			f.typ = "string"
		}
	}
	for _, p := range parsers {
		if !slices.Contains(f.parsers, p) {
			f.parsers = append(f.parsers, p)
		}
	}
	if f.jsonPath == nil {
		f.jsonPath = path
	}
}

func fieldType(v string) string {
	if _, err := strconv.ParseInt(v, 10, 64); err == nil {
		return "int"
	}
	if _, err := strconv.ParseFloat(v, 64); err == nil {
		return "float"
	}
	if _, err := strconv.ParseBool(v); err == nil {
		return "boolean"
	}
	if _, err := time.ParseDuration(v); err == nil {
		return "duration"
	}
	if _, err := humanize.ParseBytes(v); err == nil {
		return "bytes"
	}
	return "string"
}

// jsonPaths maps the label of every scalar in a JSON object to its path.
func jsonPaths(body string) map[string][]string {
	var m map[string]any
	if json.Unmarshal([]byte(body), &m) != nil {
		return nil
	}
	out := map[string][]string{}
	var walk func(path []string, m map[string]any)
	walk = func(path []string, m map[string]any) {
		for k, v := range m {
			p := append(slices.Clone(path), k)
			if sub, ok := v.(map[string]any); ok {
				walk(p, sub)
				continue
			}
			out[sanitizeKey(strings.Join(p, "_"))] = p
		}
	}
	walk(nil, m)
	return out
}
