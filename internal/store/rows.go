package store

import (
	"time"

	"github.com/novirmor/obsd/internal/model"
)

// Row builders keep the hot column order in one place.

func SampleRow(tenant string, seriesID uint64, tsMs int64, value float64, stale bool) []any {
	var v any = value
	if stale {
		v = nil
	}
	return []any{tenant, seriesID, time.UnixMilli(tsMs).UTC(), v}
}

func SeriesRow(tenant string, day time.Time, seriesID uint64, metric string, ls model.Labels) []any {
	k, v := ls.KV()
	return []any{tenant, day, seriesID, metric, k, v}
}

func MetadataRow(tenant string, day time.Time, metric, typ, unit, help string) []any {
	return []any{tenant, day, metric, typ, unit, help}
}

// HistogramSpan is one native-histogram span. The db tags match the hot
// STRUCT(o INTEGER, l UINTEGER) field names.
type HistogramSpan struct {
	O int32  `db:"o"`
	L uint32 `db:"l"`
}

// HistogramPoint is one native histogram in float-histogram form, with
// absolute bucket counts. CounterResetHint is Prometheus' ResetHint enum.
type HistogramPoint struct {
	SeriesID         uint64
	T                int64 // Unix milliseconds
	Schema           int32
	ZeroThreshold    float64
	ZeroCount        float64
	Count            float64
	Sum              float64
	CounterResetHint uint8
	PosSpans         []HistogramSpan
	PosBuckets       []float64
	NegSpans         []HistogramSpan
	NegBuckets       []float64
	CustomValues     []float64
	Stale            bool
}

// HistogramRow keeps the hot column order in one place.
func HistogramRow(tenant string, p HistogramPoint) []any {
	return []any{
		tenant, p.SeriesID, time.UnixMilli(p.T).UTC(), p.Schema, p.ZeroThreshold, p.ZeroCount,
		p.Count, p.Sum, p.CounterResetHint, p.PosSpans, p.PosBuckets, p.NegSpans, p.NegBuckets,
		p.CustomValues, p.Stale,
	}
}

type LogRecord struct {
	Tenant         string
	Ts, ObservedTs time.Time
	StreamID       uint64
	ServiceName    string
	SeverityText   string
	SeverityNumber int32
	Labels         model.Labels
	Attrs          model.Labels
	TraceID        string
	SpanID         string
	Body           string
}

var (
	emptyStrAny  any = ""
	zeroInt32Any any = int32(0)

	sevTraceAny    any = "trace"
	sevDebugAny    any = "debug"
	sevInfoAny     any = "info"
	sevWarnAny     any = "warn"
	sevErrorAny    any = "error"
	sevCriticalAny any = "critical"
	sevUnknownAny  any = "unknown"

	kindServerAny      any = "server"
	kindClientAny      any = "client"
	kindProducerAny    any = "producer"
	kindConsumerAny    any = "consumer"
	kindInternalAny    any = "internal"
	kindUnspecifiedAny any = "unspecified"

	statusOKAny    any = "ok"
	statusErrorAny any = "error"
	statusUnsetAny any = "unset"
)

func boxedStr(s string) any {
	if s == "" {
		return emptyStrAny
	}
	return s
}

func boxedSeverity(s string) any {
	switch s {
	case "":
		return emptyStrAny
	case "trace":
		return sevTraceAny
	case "debug":
		return sevDebugAny
	case "info":
		return sevInfoAny
	case "warn":
		return sevWarnAny
	case "error":
		return sevErrorAny
	case "critical":
		return sevCriticalAny
	case "unknown":
		return sevUnknownAny
	default:
		return s
	}
}

func boxedSpanKind(s string) any {
	switch s {
	case "server":
		return kindServerAny
	case "client":
		return kindClientAny
	case "producer":
		return kindProducerAny
	case "consumer":
		return kindConsumerAny
	case "internal":
		return kindInternalAny
	case "unspecified":
		return kindUnspecifiedAny
	default:
		return s
	}
}

func boxedStatusCode(s string) any {
	switch s {
	case "ok":
		return statusOKAny
	case "error":
		return statusErrorAny
	case "unset":
		return statusUnsetAny
	default:
		return s
	}
}

// LogStreamRowTemplate pre-boxes the stream-level fields shared by every log
// row in a stream, avoiding per-line interface boxing allocations.
type LogStreamRowTemplate struct {
	tenant       any
	observedTime time.Time
	observedTs   any
	streamID     any
	serviceName  any
	labels       any
}

// NewLogStreamRowTemplate returns a template for appending log rows sharing
// stream metadata.
func NewLogStreamRowTemplate(tenant string, observedTs time.Time, streamID uint64, serviceName string, labels model.Labels) LogStreamRowTemplate {
	obsUTC := observedTs.UTC()
	return LogStreamRowTemplate{
		tenant:       boxedStr(tenant),
		observedTime: obsUTC,
		observedTs:   obsUTC,
		streamID:     streamID,
		serviceName:  boxedStr(serviceName),
		labels:       labels,
	}
}

// Append appends one log row to page using the pre-boxed stream fields and
// returns the extended page and row slice.
func (t LogStreamRowTemplate) Append(page []any, ts, observedTs time.Time, sevText string, sevNum int32, attrs model.Labels, traceID, spanID, body string) ([]any, []any) {
	off := len(page)
	obsAny := t.observedTs
	if !observedTs.IsZero() && !observedTs.Equal(t.observedTime) {
		obsAny = observedTs.UTC()
	}
	var sevNumAny any = zeroInt32Any
	if sevNum != 0 {
		sevNumAny = sevNum
	}
	page = append(page, t.tenant, ts.UTC(), obsAny, t.streamID, t.serviceName, boxedSeverity(sevText), sevNumAny,
		t.labels, attrs, boxedStr(traceID), boxedStr(spanID), boxedStr(body))
	return page, page[off:]
}

// SpanScopeRowTemplate pre-boxes the resource/scope fields shared by every span
// in a ScopeSpans batch, avoiding per-span interface boxing allocations.
type SpanScopeRowTemplate struct {
	tenant        any
	serviceName   any
	scopeName     any
	scopeVersion  any
	resourceAttrs any
}

// NewSpanScopeRowTemplate returns a template for appending span rows sharing
// resource and scope metadata.
func NewSpanScopeRowTemplate(tenant, serviceName, scopeName, scopeVersion string, resourceAttrs model.Labels) SpanScopeRowTemplate {
	return SpanScopeRowTemplate{
		tenant:        boxedStr(tenant),
		serviceName:   boxedStr(serviceName),
		scopeName:     boxedStr(scopeName),
		scopeVersion:  boxedStr(scopeVersion),
		resourceAttrs: resourceAttrs,
	}
}

// Append appends one span row to page using the pre-boxed resource/scope
// fields and returns the extended page and row slice.
func (t SpanScopeRowTemplate) Append(page []any, r *SpanRecord) ([]any, []any) {
	off := len(page)
	page = append(page, t.tenant, boxedStr(r.TraceID), boxedStr(r.SpanID), boxedStr(r.ParentSpanID), boxedStr(r.TraceState),
		t.serviceName, boxedStr(r.Name), boxedSpanKind(r.Kind),
		r.Start.UTC(), r.End.UTC(), r.End.Sub(r.Start).Nanoseconds(),
		boxedStatusCode(r.StatusCode), boxedStr(r.StatusMessage),
		t.scopeName, t.scopeVersion, t.resourceAttrs, r.Attrs,
		boxedStr(r.EventsJSON), boxedStr(r.LinksJSON))
	return page, page[off:]
}

// LogRowLen is the number of values in one logs hot row.
const LogRowLen = 12

// AppendLogRow appends r's hot row to page and returns the extended page
// and the row. The converters fill one page per request, so the rows of a
// batch share one allocation instead of one per line.
func AppendLogRow(page []any, r *LogRecord) ([]any, []any) {
	off := len(page)
	page = append(page, r.Tenant, r.Ts.UTC(), r.ObservedTs.UTC(), r.StreamID, r.ServiceName, r.SeverityText, r.SeverityNumber,
		r.Labels, r.Attrs, r.TraceID, r.SpanID, r.Body)
	return page, page[off:]
}

func LogRow(r *LogRecord) []any {
	_, row := AppendLogRow(make([]any, 0, LogRowLen), r)
	return row
}

type SpanRecord struct {
	Tenant, TraceID, SpanID, ParentSpanID, TraceState string
	ServiceName, Name, Kind                           string
	Start, End                                        time.Time
	StatusCode, StatusMessage                         string
	ScopeName, ScopeVersion                           string
	ResourceAttrs, Attrs                              model.Labels
	EventsJSON, LinksJSON                             string
}

// SpanRowLen is the number of values in one spans hot row.
const SpanRowLen = 19

// AppendSpanRow appends r's hot row to page and returns the extended page
// and the row. ConvertTraces fills one page per request, so the rows of a
// batch share one allocation instead of one per span.
func AppendSpanRow(page []any, r *SpanRecord) ([]any, []any) {
	off := len(page)
	page = append(page, r.Tenant, r.TraceID, r.SpanID, r.ParentSpanID, r.TraceState, r.ServiceName, r.Name, r.Kind,
		r.Start.UTC(), r.End.UTC(), r.End.Sub(r.Start).Nanoseconds(), r.StatusCode, r.StatusMessage,
		r.ScopeName, r.ScopeVersion, r.ResourceAttrs, r.Attrs, r.EventsJSON, r.LinksJSON)
	return page, page[off:]
}

// SpanRow keeps the hot column order in one place.
func SpanRow(r *SpanRecord) []any {
	_, row := AppendSpanRow(make([]any, 0, SpanRowLen), r)
	return row
}

// Day truncates a time to its UTC date.
func Day(t time.Time) time.Time {
	t = t.UTC()
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
}
