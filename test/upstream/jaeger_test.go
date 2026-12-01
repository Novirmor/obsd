package upstream_test

import (
	"encoding/hex"
	"encoding/json"
	"net/url"
	"slices"
	"strconv"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
)

// These structs read Jaeger's storage integration fixtures, not obsd's model.
type searchCase struct {
	Caption string
	Query   struct {
		ServiceName, OperationName string
		Tags                       map[string]string
		StartTimeMin, StartTimeMax time.Time
		DurationMin, DurationMax   time.Duration
		NumTraces                  int
	}
	ExpectedFixtures []string
}

type jaegerTag struct {
	Key, VType, VStr string
	VInt64           int64
	VFloat64         float64
	VBool            bool
	VBinary          []byte
}

type fixtureSpan struct {
	TraceID, SpanID         []byte // base64 in upstream's protobuf JSON
	OperationName, Duration string
	StartTime               time.Time
	Tags                    []jaegerTag
	Process                 struct {
		ServiceName string
		Tags        []jaegerTag
	}
	Logs []struct {
		Timestamp time.Time
		Fields    []jaegerTag
	}
	References []struct {
		RefType         string
		TraceID, SpanID []byte
	}
}

func putTags(t *testing.T, dst pcommon.Map, tags []jaegerTag) {
	t.Helper()
	for _, a := range tags {
		switch a.VType {
		case "STRING":
			dst.PutStr(a.Key, a.VStr)
		case "INT64":
			dst.PutInt(a.Key, a.VInt64)
		case "FLOAT64":
			dst.PutDouble(a.Key, a.VFloat64)
		case "BOOL":
			dst.PutBool(a.Key, a.VBool)
		case "BINARY":
			dst.PutEmptyBytes(a.Key).FromRaw(a.VBinary)
		default:
			t.Fatalf("unknown Jaeger fixture tag type %q", a.VType)
		}
	}
}

func (s fixtureSpan) addToOTLP(t *testing.T, td ptrace.Traces) {
	t.Helper()
	rs := td.ResourceSpans().AppendEmpty()
	res := rs.Resource().Attributes()
	res.PutStr("service.name", s.Process.ServiceName)
	putTags(t, res, s.Process.Tags)
	sp := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetTraceID(pcommon.TraceID(s.TraceID))
	sp.SetSpanID(pcommon.SpanID(s.SpanID))
	sp.SetName(s.OperationName)
	d, err := time.ParseDuration(s.Duration)
	if err != nil {
		t.Fatal(err)
	}
	sp.SetStartTimestamp(pcommon.NewTimestampFromTime(s.StartTime))
	sp.SetEndTimestamp(pcommon.NewTimestampFromTime(s.StartTime.Add(d)))
	putTags(t, sp.Attributes(), s.Tags)
	for _, l := range s.Logs {
		ev := sp.Events().AppendEmpty()
		ev.SetTimestamp(pcommon.NewTimestampFromTime(l.Timestamp))
		putTags(t, ev.Attributes(), l.Fields)
	}
	for _, r := range s.References {
		if r.RefType == "CHILD_OF" && slices.Equal(s.TraceID, r.TraceID) && sp.ParentSpanID().IsEmpty() {
			sp.SetParentSpanID(pcommon.SpanID(r.SpanID))
		} else {
			link := sp.Links().AppendEmpty()
			link.SetTraceID(pcommon.TraceID(r.TraceID))
			link.SetSpanID(pcommon.SpanID(r.SpanID))
		}
	}
}

func TestJaegerFindTraces(t *testing.T) {
	cases := decode[[]searchCase](t, fixture(t, "jaeger/queries.json"))
	if len(cases) != 22 {
		t.Fatalf("expected the 22 upstream query fixtures, got %d", len(cases))
	}
	h := backend(t)
	td := ptrace.NewTraces()
	fixtures := map[string][]fixtureSpan{}
	// As in Jaeger's testFindTraces, load the union of all traces first so
	// fixtures for other cases are present as counterexamples.
	for _, tc := range cases {
		for _, name := range tc.ExpectedFixtures {
			if _, ok := fixtures[name]; ok {
				continue
			}
			tr := decode[struct{ Spans []fixtureSpan }](t, fixture(t, "jaeger/traces/"+name+".json"))
			if len(tr.Spans) == 0 {
				t.Fatalf("empty fixture %s", name)
			}
			fixtures[name] = tr.Spans
			for _, sp := range tr.Spans {
				sp.addToOTLP(t, td)
			}
		}
	}
	payload, err := ptraceotlp.NewExportRequestFromTraces(td).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	request(t, h, "POST", "/otlp/v1/traces", "application/x-protobuf", payload, 200)
	hotAndLake(t, h, func(t *testing.T) {
		for _, tc := range cases {
			t.Run(tc.Caption, func(t *testing.T) {
				q := tc.Query
				tags, err := json.Marshal(q.Tags)
				if err != nil {
					t.Fatal(err)
				}
				params := url.Values{
					"service": {q.ServiceName}, "operation": {q.OperationName},
					"start": {strconv.FormatInt(q.StartTimeMin.UnixMicro(), 10)}, "end": {strconv.FormatInt(q.StartTimeMax.UnixMicro(), 10)},
					"limit": {strconv.Itoa(q.NumTraces)}, "minDuration": {q.DurationMin.String()}, "maxDuration": {q.DurationMax.String()},
				}
				if len(q.Tags) > 0 {
					params.Set("tags", string(tags))
				}
				result := decode[struct {
					Data []struct {
						TraceID string
						Spans   []struct{ TraceID, SpanID, OperationName string }
					}
				}](t, request(t, h, "GET", "/jaeger/api/traces?"+params.Encode(), "", nil, 200))
				if len(result.Data) != len(tc.ExpectedFixtures) {
					t.Fatalf("got %d traces, expected %v", len(result.Data), tc.ExpectedFixtures)
				}
				type match struct{ Trace, Span, Operation string }
				var want, got []match
				for _, name := range tc.ExpectedFixtures {
					for _, sp := range fixtures[name] {
						want = append(want, match{hex.EncodeToString(sp.TraceID), hex.EncodeToString(sp.SpanID), sp.OperationName})
					}
				}
				for _, tr := range result.Data {
					for _, sp := range tr.Spans {
						if tr.TraceID != sp.TraceID {
							t.Fatalf("trace %s contains span from %s", tr.TraceID, sp.TraceID)
						}
						got = append(got, match{tr.TraceID, sp.SpanID, sp.OperationName})
					}
				}
				// Upstream does not prescribe an order. Compare as multisets.
				for _, m := range want {
					i := slices.Index(got, m)
					if i < 0 {
						t.Fatalf("missing %+v; remaining spans: %v", m, got)
					}
					got = slices.Delete(got, i, i+1)
				}
				if len(got) > 0 {
					t.Fatalf("unexpected spans: %v", got)
				}
				// The upstream cases have different services. Check a mismatched
				// tag on the *same* service to catch ignored tag predicates.
				if len(q.Tags) > 0 {
					params.Set("tags", `{"sameplacetag1":"not-the-fixture-value"}`)
					miss := decode[struct{ Data []json.RawMessage }](t, request(t, h, "GET", "/jaeger/api/traces?"+params.Encode(), "", nil, 200))
					if len(miss.Data) != 0 {
						t.Fatalf("wrong tag matched %d traces", len(miss.Data))
					}
				}
			})
		}
	})
}
