package traces_test

import (
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/traces"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

// The first scan of a search reads only the columns its conditions name. A
// condition whose column is missing there fails, so every kind of tag is
// searched, in the hot buffer and in the lake.
func TestFindByEveryKindOfTag(t *testing.T) {
	st := testutil.Store(t, nil)
	t0 := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	b := &store.Batch{}
	for _, r := range []*store.SpanRecord{
		{
			TraceID: "aa", ServiceName: "api", Name: "GET", Kind: "server", StatusCode: "error", StatusMessage: "boom", ScopeName: "lib",
			ResourceAttrs: model.Labels{{Name: "host", Value: "h1"}}, Attrs: model.Labels{{Name: "route", Value: "/a"}},
			EventsJSON: `[{"attributes":{"stage":"retry"}}]`,
		},
		{TraceID: "bb", ServiceName: "db", Name: "SELECT", Kind: "client", StatusCode: "ok"},
	} {
		r.Tenant, r.SpanID, r.Start, r.End = "t1", r.TraceID+"01", t0, t0.Add(20*time.Millisecond)
		b.Add(store.Spans, store.SpanRow(r))
	}
	if err := st.Append(store.SignalTraces, b); err != nil {
		t.Fatal(err)
	}
	eng := traces.NewEngine(st, time.Minute, 24*time.Hour)
	for _, where := range []string{"hot", "lake"} {
		for tag, value := range map[string]string{
			"error": "true", "span.kind": "server", "otel.status_code": "ERROR", "otel.status_description": "boom",
			"otel.scope.name": "lib", "otel.library.name": "lib", "service.name": "api", "host": "h1", "route": "/a", "stage": "retry",
		} {
			p := traces.FindParams{Start: t0.Add(-time.Minute), End: t0.Add(time.Minute), Tags: map[string]string{tag: value}}
			found, err := eng.Find(t.Context(), "t1", p)
			if err != nil || len(found) != 1 || found[0].TraceID != "aa" || len(found[0].Spans[0].Attrs) != 1 {
				t.Errorf("%s: %s=%s: %+v, %v", where, tag, value, found, err)
			}
		}
		p := traces.FindParams{Start: t0.Add(-time.Minute), End: t0.Add(time.Minute), Service: "db", Operation: "SELECT", MinDuration: time.Millisecond, MaxDuration: time.Second}
		if found, err := eng.Find(t.Context(), "t1", p); err != nil || len(found) != 1 || found[0].TraceID != "bb" {
			t.Errorf("%s: by service: %+v, %v", where, found, err)
		}
		if err := st.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
}
