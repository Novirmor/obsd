package ingest

import (
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
)

// attrLabels flattens an attribute map into a sorted label set. Complex
// values (maps, slices) are encoded as JSON strings.
func attrLabels(m pcommon.Map) model.Labels {
	if m.Len() == 0 {
		return nil
	}
	ls := make(model.Labels, 0, m.Len())
	m.Range(func(k string, v pcommon.Value) bool {
		s := v.AsString()
		if s != "" {
			ls = append(ls, model.Label{Name: k, Value: s})
		}
		return true
	})
	if len(ls) <= 1 {
		return ls
	}
	return ls.Normalize()
}

func spanKind(k ptrace.SpanKind) string {
	switch k {
	case ptrace.SpanKindServer:
		return "server"
	case ptrace.SpanKindClient:
		return "client"
	case ptrace.SpanKindProducer:
		return "producer"
	case ptrace.SpanKindConsumer:
		return "consumer"
	case ptrace.SpanKindInternal:
		return "internal"
	}
	return "unspecified"
}

func statusCode(c ptrace.StatusCode) string {
	switch c {
	case ptrace.StatusCodeOk:
		return "ok"
	case ptrace.StatusCodeError:
		return "error"
	}
	return "unset"
}

// ConvertTraces turns OTLP traces into span rows.
func ConvertTraces(tenant string, td ptrace.Traces) (*store.Batch, int) {
	total := td.SpanCount()
	b := store.Batch{
		Rows: map[*store.Table][][]any{
			store.Spans: make([][]any, 0, total),
		},
	}
	// One page backs every row of the request: the store keeps rows as
	// []any, and one allocation per request beats one per span.
	page := make([]any, 0, total*store.SpanRowLen)
	var evbuf, lkbuf []byte
	var r store.SpanRecord
	n := 0
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		rs := rss.At(i)
		res := attrLabels(rs.Resource().Attributes())
		svc := res.Get("service.name")
		if svc == "" {
			svc = "unknown_service"
		}
		sss := rs.ScopeSpans()
		for j := 0; j < sss.Len(); j++ {
			ss := sss.At(j)
			scopeName := ss.Scope().Name()
			scopeVer := ss.Scope().Version()
			tmpl := store.NewSpanScopeRowTemplate(tenant, svc, scopeName, scopeVer, res)
			spans := ss.Spans()
			for k := 0; k < spans.Len(); k++ {
				sp := spans.At(k)
				r = store.SpanRecord{
					Tenant:        tenant,
					TraceID:       sp.TraceID().String(),
					SpanID:        sp.SpanID().String(),
					TraceState:    sp.TraceState().AsRaw(),
					ServiceName:   svc,
					Name:          sp.Name(),
					Kind:          spanKind(sp.Kind()),
					Start:         sp.StartTimestamp().AsTime(),
					End:           sp.EndTimestamp().AsTime(),
					StatusCode:    statusCode(sp.Status().Code()),
					StatusMessage: sp.Status().Message(),
					ScopeName:     scopeName,
					ScopeVersion:  scopeVer,
					ResourceAttrs: res,
					Attrs:         attrLabels(sp.Attributes()),
				}
				r.ParentSpanID = ""
				if !sp.ParentSpanID().IsEmpty() {
					r.ParentSpanID = sp.ParentSpanID().String()
				}
				if r.End.Before(r.Start) {
					r.End = r.Start
				}
				if sp.Events().Len() > 0 {
					evbuf = appendSpanEventsJSON(evbuf[:0], sp.Events())
					r.EventsJSON = string(evbuf)
				} else {
					r.EventsJSON = ""
				}
				if sp.Links().Len() > 0 {
					lkbuf = appendSpanLinksJSON(lkbuf[:0], sp.Links())
					r.LinksJSON = string(lkbuf)
				} else {
					r.LinksJSON = ""
				}
				var row []any
				page, row = tmpl.Append(page, &r)
				b.Add(store.Spans, row)
				b.Bytes += int64(200 + len(r.Name) + res.Size() + r.Attrs.Size() + len(r.EventsJSON) + len(r.LinksJSON))
				n++
			}
		}
	}
	return &b, n
}

// NormalizeTraceID lower-cases and left-pads a hex trace id to 32 chars.
func NormalizeTraceID(id string) string {
	id = strings.ToLower(strings.TrimSpace(id))
	if len(id) < 32 {
		id = strings.Repeat("0", 32-len(id)) + id
	}
	return id
}

var _ = time.Now
