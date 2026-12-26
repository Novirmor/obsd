package e2e

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// The LogQL rule of examples/ruler/log-rules.yml alerts on error lines.
func TestLogAlert(t *testing.T) {
	c := stack(t)
	if os.Getenv("OBS_E2E_OTLP_GRPC") == "" {
		t.Skip("OBS_E2E_OTLP_GRPC not set: this stack has no ruler")
	}
	service := fmt.Sprintf("logalert-%d", time.Now().UnixNano())
	now, values := time.Now().UnixNano(), make([]string, 12)
	for i := range values {
		values[i] = fmt.Sprintf(`["%d","level=error msg=\"payment %d failed\""]`, now-int64(i), i)
	}
	push := fmt.Sprintf(`{"streams":[{"stream":{"service_name":%q},"values":[%s]}]}`, service, strings.Join(values, ","))
	if code, b := c.raw("POST", "/loki/api/v1/push", nil, "application/json", []byte(push), nil); code != 204 {
		t.Fatalf("push: %d %s", code, b)
	}
	eventually(t, 2*time.Minute, "the firing log alert", func() bool {
		for _, a := range anyList(anyMap(c.get("/api/v1/alerts", nil))["alerts"]) {
			labels := anyMap(anyMap(a)["labels"])
			if labels["alertname"] == "ServiceErrorLines" && labels["service_name"] == service {
				return anyMap(a)["state"] == "firing"
			}
		}
		return false
	})
}
