package upstream_test

import (
	"net/url"
	"testing"

	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
)

func TestOTLPExamples(t *testing.T) {
	h := backend(t)
	request(t, h, "POST", "/otlp/v1/traces", "application/json", fixture(t, "otlp/trace.json"), 200)
	request(t, h, "POST", "/otlp/v1/logs", "application/json", fixture(t, "otlp/logs.json"), 200)
	body := request(t, h, "POST", "/otlp/v1/metrics", "application/json", fixture(t, "otlp/metrics.json"), 200)
	reply := pmetricotlp.NewExportResponse()
	if err := reply.UnmarshalJSON(body); err != nil {
		t.Fatal(err)
	}
	if n := reply.PartialSuccess().RejectedDataPoints(); n != 3 {
		t.Fatalf("fixture has one gauge and three delta points; got %d rejected points", n)
	}

	const traceID = "5b8efff798038103d269b633813fc60c"
	const spanID = "eee19b7ec3c1b174"
	hotAndLake(t, h, func(t *testing.T) {
		t.Run("trace", func(t *testing.T) {
			b := request(t, h, "GET", "/jaeger/api/traces/"+traceID+"?start=1544712660000000&end=1544712661000000", "", nil, 200)
			tr := decode[struct {
				Data []struct {
					Spans []struct {
						TraceID, SpanID, OperationName string
						StartTime, Duration            int64
						References                     []struct{ RefType, SpanID string }
					}
				}
			}](t, b)
			if len(tr.Data) != 1 || len(tr.Data[0].Spans) != 1 {
				t.Fatalf("trace: %s", b)
			}
			s := tr.Data[0].Spans[0]
			if s.TraceID != traceID || s.SpanID != spanID || s.OperationName != "I'm a server span" || s.StartTime != 1544712660000000 || s.Duration != 1000000 ||
				len(s.References) != 1 || s.References[0].RefType != "CHILD_OF" || s.References[0].SpanID != "eee19b7ec3c1b173" {
				t.Fatalf("span: %+v", s)
			}
		})
		t.Run("logs", func(t *testing.T) {
			q := url.Values{"query": {`{service_name="my.service"}`}, "start": {"1544712660"}, "end": {"1544712661"}}
			b := request(t, h, "GET", "/loki/api/v1/query_range?"+q.Encode(), "", nil, 200)
			r := decode[struct {
				Data struct {
					Result []struct {
						Stream map[string]string
						Values [][2]string
					}
				}
			}](t, b)
			if len(r.Data.Result) != 1 {
				t.Fatalf("logs: %s", b)
			}
			s := r.Data.Result[0]
			if s.Stream["trace_id"] != traceID || s.Stream["span_id"] != spanID || s.Stream["severity_text"] != "Information" ||
				len(s.Values) != 1 || s.Values[0] != [2]string{"1544712660300000000", "Example log record"} {
				t.Fatalf("log: %+v", s)
			}
		})
		t.Run("metrics", func(t *testing.T) {
			q := url.Values{"query": {`{job="my.service"}`}, "time": {"1544712660.3"}}
			b := request(t, h, "GET", "/api/v1/query?"+q.Encode(), "", nil, 200)
			r := decode[struct {
				Data struct {
					Result []struct {
						Metric map[string]string
						Value  []any
					}
				}
			}](t, b)
			if len(r.Data.Result) != 1 || r.Data.Result[0].Metric["__name__"] != "my_gauge_ratio" ||
				r.Data.Result[0].Metric["my_gauge_attr"] != "some value" || len(r.Data.Result[0].Value) != 2 ||
				r.Data.Result[0].Value[0] != 1544712660.3 || r.Data.Result[0].Value[1] != "10" {
				t.Fatalf("gauge: %s", b)
			}
		})
	})
}
