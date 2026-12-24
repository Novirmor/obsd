package e2e

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Failed spans sent over OTLP are counted, and the example rule of
// examples/ruler/span-rules.yml alerts on their share.
func TestSpanMetricsAlert(t *testing.T) {
	c := stack(t)
	grpcAddr := os.Getenv("OBS_E2E_OTLP_GRPC")
	if grpcAddr == "" {
		t.Skip("OBS_E2E_OTLP_GRPC not set")
	}
	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	service := fmt.Sprintf("spanmetrics-%d", time.Now().UnixNano())
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", service)
	spans := rs.ScopeSpans().AppendEmpty().Spans()
	for i := range 20 {
		sp := spans.AppendEmpty()
		sp.SetTraceID(mkTraceID())
		sp.SetSpanID(mkSpanID())
		sp.SetName("GET /pay")
		sp.SetKind(ptrace.SpanKindServer)
		sp.SetStartTimestamp(pcommon.NewTimestampFromTime(time.Now().Add(-20 * time.Millisecond)))
		sp.SetEndTimestamp(pcommon.NewTimestampFromTime(time.Now()))
		if i < 5 {
			sp.Status().SetCode(ptrace.StatusCodeError)
		}
	}
	if _, err := ptraceotlp.NewGRPCClient(conn).Export(context.Background(), ptraceotlp.NewExportRequestFromTraces(td)); err != nil {
		t.Fatalf("otlp grpc export: %v", err)
	}

	eventually(t, 30*time.Second, "20 counted spans", func() bool {
		v, ok := c.queryValue(fmt.Sprintf(`sum(traces_span_metrics_calls_total{service_name=%q})`, service), time.Now())
		return ok && v == 20
	})
	eventually(t, 2*time.Minute, "the firing alert", func() bool {
		for _, a := range anyList(anyMap(c.get("/api/v1/alerts", nil))["alerts"]) {
			labels := anyMap(anyMap(a)["labels"])
			if labels["alertname"] == "ServiceSpanErrors" && labels["service_name"] == service {
				return anyMap(a)["state"] == "firing"
			}
		}
		return false
	})
}
