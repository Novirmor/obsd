package ingest

import (
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/grafana/loki/pkg/push"
	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
)

// LogsConverter maps OTLP logs and Loki pushes onto log rows.
type LogsConverter struct {
	streamAttrs map[string]bool
}

func NewLogsConverter(streamAttrs []string) *LogsConverter {
	m := map[string]bool{}
	for _, a := range streamAttrs {
		m[a] = true
	}
	return &LogsConverter{streamAttrs: m}
}

// LokiLabelName sanitizes an attribute name the way Loki's OTLP endpoint does.
func LokiLabelName(s string) string {
	var b strings.Builder
	for i, r := range s {
		ok := r == '_' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (i > 0 && r >= '0' && r <= '9')
		if ok {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

// NormalizeLevel maps severity names to Loki's detected_level values.
func NormalizeLevel(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	switch {
	case s == "":
		return ""
	case strings.HasPrefix(s, "trace"):
		return "trace"
	case strings.HasPrefix(s, "debug") || s == "dbg":
		return "debug"
	case strings.HasPrefix(s, "info") || s == "inf" || s == "notice":
		return "info"
	case strings.HasPrefix(s, "warn") || s == "wrn":
		return "warn"
	case strings.HasPrefix(s, "err") || s == "eror":
		return "error"
	case strings.HasPrefix(s, "crit") || strings.HasPrefix(s, "fatal") || s == "panic" || s == "emerg" || s == "alert":
		return "critical"
	}
	return s
}

func levelFromNumber(n int32) string {
	switch {
	case n <= 0:
		return ""
	case n <= 4:
		return "trace"
	case n <= 8:
		return "debug"
	case n <= 12:
		return "info"
	case n <= 16:
		return "warn"
	case n <= 20:
		return "error"
	}
	return "critical"
}

var (
	levelRe     = regexp.MustCompile(`(?i)(?:\blevel|\blvl|\bseverity)["']?\s*[=:]\s*["']?([a-zA-Z]+)`)
	levelWordRe = regexp.MustCompile(`\b(TRACE|DEBUG|INFO|WARN|WARNING|ERROR|ERR|FATAL|CRITICAL|PANIC)\b`)
)

// DetectLevel guesses a level from a log line (logfmt/json fields, then keywords).
func DetectLevel(line string) string {
	if m := levelRe.FindStringSubmatch(line); m != nil {
		return NormalizeLevel(m[1])
	}
	if m := levelWordRe.FindStringSubmatch(line); m != nil {
		return NormalizeLevel(m[1])
	}
	return "unknown"
}

func (c *LogsConverter) splitOTLPResource(rl plog.ResourceLogs) (stream, resMeta model.Labels, svc string, streamID uint64) {
	res := attrLabels(rl.Resource().Attributes())
	for _, l := range res {
		if c.streamAttrs[l.Name] {
			stream = append(stream, model.Label{Name: LokiLabelName(l.Name), Value: l.Value})
		} else {
			resMeta = append(resMeta, model.Label{Name: LokiLabelName(l.Name), Value: l.Value})
		}
	}
	svc = res.Get("service.name")
	if svc == "" {
		svc = "unknown_service"
		stream = append(stream, model.Label{Name: "service_name", Value: svc})
	}
	stream = stream.Normalize()
	return stream, resMeta, svc, stream.Hash()
}

func otlpLogRecord(tenant, svc, scopeName string, stream, resMeta model.Labels, streamID uint64, now time.Time, lr plog.LogRecord) store.LogRecord {
	ts := lr.Timestamp().AsTime()
	if lr.Timestamp() == 0 {
		ts = lr.ObservedTimestamp().AsTime()
	}
	if ts.UnixNano() <= 0 {
		ts = now
	}
	obs := lr.ObservedTimestamp().AsTime()
	if lr.ObservedTimestamp() == 0 {
		obs = now
	}
	attrs := append(model.Labels{}, resMeta...)
	for _, l := range attrLabels(lr.Attributes()) {
		attrs = append(attrs, model.Label{Name: LokiLabelName(l.Name), Value: l.Value})
	}
	if scopeName != "" {
		attrs = append(attrs, model.Label{Name: "scope_name", Value: scopeName})
	}
	rec := store.LogRecord{
		Tenant: tenant, Ts: ts, ObservedTs: obs, StreamID: streamID, ServiceName: svc,
		SeverityText: lr.SeverityText(), SeverityNumber: int32(lr.SeverityNumber()),
		Labels: stream, Body: lr.Body().AsString(),
	}
	if !lr.TraceID().IsEmpty() {
		rec.TraceID = lr.TraceID().String()
		attrs = append(attrs, model.Label{Name: "trace_id", Value: rec.TraceID})
	}
	if !lr.SpanID().IsEmpty() {
		rec.SpanID = lr.SpanID().String()
		attrs = append(attrs, model.Label{Name: "span_id", Value: rec.SpanID})
	}
	if rec.SeverityText != "" {
		attrs = append(attrs, model.Label{Name: "severity_text", Value: rec.SeverityText})
	}
	lvl := NormalizeLevel(rec.SeverityText)
	if lvl == "" {
		lvl = levelFromNumber(rec.SeverityNumber)
	}
	if lvl == "" {
		lvl = DetectLevel(rec.Body)
	}
	attrs = append(attrs, model.Label{Name: "detected_level", Value: lvl})
	rec.Attrs = attrs.Normalize()
	return rec
}

// ConvertOTLP converts OTLP logs into rows.
func (c *LogsConverter) ConvertOTLP(tenant string, ld plog.Logs) (*store.Batch, int) {
	var b store.Batch
	page := make([]any, 0, ld.LogRecordCount()*store.LogRowLen)
	n := 0
	now := time.Now()
	rls := ld.ResourceLogs()
	for i := 0; i < rls.Len(); i++ {
		rl := rls.At(i)
		stream, resMeta, svc, streamID := c.splitOTLPResource(rl)
		sls := rl.ScopeLogs()
		for j := 0; j < sls.Len(); j++ {
			sl := sls.At(j)
			scopeName := sl.Scope().Name()
			recs := sl.LogRecords()
			for k := 0; k < recs.Len(); k++ {
				rec := otlpLogRecord(tenant, svc, scopeName, stream, resMeta, streamID, now, recs.At(k))
				var row []any
				page, row = store.AppendLogRow(page, &rec)
				b.Add(store.Logs, row)
				b.Bytes += int64(100 + len(rec.Body) + rec.Attrs.Size() + stream.Size())
				n++
			}
		}
	}
	return &b, n
}

var serviceNameLabels = []string{
	"service_name", "service", "app", "application", "name", "app_kubernetes_io_name",
	"container", "container_name", "k8s_container_name", "component", "workload", "job",
}

// DecodeLokiPush parses a Loki push request (protobuf+snappy or JSON).
func DecodeLokiPush(r *http.Request, maxBytes int64) (*push.PushRequest, int, error) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
	if err != nil {
		return nil, 0, err
	}
	if int64(len(raw)) > maxBytes {
		return nil, 0, fmt.Errorf("request body larger than %d bytes", maxBytes)
	}
	var req push.PushRequest
	ct := r.Header.Get("Content-Type")
	if strings.HasPrefix(ct, "application/json") {
		if err := decodeLokiJSON(raw, &req); err != nil {
			return nil, 0, err
		}
		return &req, len(raw), nil
	}
	if err := checkSnappyLen(raw, maxBytes); err != nil {
		return nil, 0, err
	}
	buf, err := snappy.Decode(nil, raw)
	if err != nil {
		return nil, 0, fmt.Errorf("snappy: %w", err)
	}
	if err := proto.Unmarshal(buf, &req); err != nil {
		return nil, 0, fmt.Errorf("protobuf: %w", err)
	}
	return &req, len(raw), nil
}

func parseLokiStreamLabels(raw string) (stream model.Labels, svc string, streamID uint64, err error) {
	pl, err := promParser.ParseMetric(raw)
	if err != nil {
		return nil, "", 0, fmt.Errorf("invalid stream labels %q: %w", raw, err)
	}
	pl.Range(func(l labels.Label) { stream = append(stream, model.Label{Name: l.Name, Value: l.Value}) })
	stream = stream.Normalize()
	svc = stream.Get("service_name")
	if svc == "" {
		for _, k := range serviceNameLabels {
			if v := stream.Get(k); v != "" {
				svc = v
				break
			}
		}
		if svc == "" {
			svc = "unknown_service"
		}
		stream = append(stream, model.Label{Name: "service_name", Value: svc}).Normalize()
	}
	return stream, svc, stream.Hash(), nil
}

func lokiLogRecord(tenant, svc string, stream model.Labels, streamID uint64, now time.Time, e push.Entry) store.LogRecord {
	var attrs model.Labels
	lvl := ""
	for _, m := range e.StructuredMetadata {
		attrs = append(attrs, model.Label{Name: m.Name, Value: m.Value})
		if m.Name == "level" || m.Name == "severity" || m.Name == "detected_level" {
			lvl = NormalizeLevel(m.Value)
		}
	}
	if v := stream.Get("level"); lvl == "" && v != "" {
		lvl = NormalizeLevel(v)
	}
	if lvl == "" {
		lvl = DetectLevel(e.Line)
	}
	if attrs.Get("detected_level") == "" {
		attrs = append(attrs, model.Label{Name: "detected_level", Value: lvl})
	}
	attrs = attrs.Normalize()
	return store.LogRecord{
		Tenant: tenant, Ts: e.Timestamp, ObservedTs: now, StreamID: streamID, ServiceName: svc,
		SeverityText: lvl, Labels: stream, Attrs: attrs, Body: e.Line,
		TraceID: attrs.Get("trace_id"), SpanID: attrs.Get("span_id"),
	}
}

// ConvertLoki converts a Loki push request into rows.
func (c *LogsConverter) ConvertLoki(tenant string, req *push.PushRequest) (*store.Batch, int, error) {
	var b store.Batch
	lines := 0
	for _, s := range req.Streams {
		lines += len(s.Entries)
	}
	page := make([]any, 0, lines*store.LogRowLen)
	n := 0
	now := time.Now()
	for _, s := range req.Streams {
		stream, svc, streamID, err := parseLokiStreamLabels(s.Labels)
		if err != nil {
			return nil, 0, err
		}
		for _, e := range s.Entries {
			rec := lokiLogRecord(tenant, svc, stream, streamID, now, e)
			var row []any
			page, row = store.AppendLogRow(page, &rec)
			b.Add(store.Logs, row)
			b.Bytes += int64(100 + len(e.Line) + rec.Attrs.Size() + stream.Size())
			n++
		}
	}
	return &b, n, nil
}

var promParser = parser.NewParser(parser.Options{})
