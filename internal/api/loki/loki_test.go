package loki

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/limits"
	"github.com/novirmor/obsd/internal/tenant"
)

// A request over the tenant's ingest rate gets 429 with Retry-After, so a
// client knows to retry instead of dropping the batch (W6.3).
func TestPushRateLimitedSetsRetryAfter(t *testing.T) {
	svc := &ingest.Service{
		Limits:  limits.New(config.TenantLimits{IngestRateBytes: 1, IngestBurst: 1}),
		MaxBody: 1 << 20,
	}
	a := &API{Ingest: svc}
	body := `{"streams":[{"stream":{"job":"t"},"values":[["1700000000000000000","hello"]]}]}`
	req := httptest.NewRequest("POST", "/loki/api/v1/push", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req = req.WithContext(tenant.With(req.Context(), "t1"))
	rec := httptest.NewRecorder()
	a.push(rec, req)
	if rec.Code != 429 {
		t.Logf("body: %s", rec.Body.String())
		t.Fatalf("status = %d, want 429", rec.Code)
	}
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Fatalf("Retry-After = %q, want 1", got)
	}
}
