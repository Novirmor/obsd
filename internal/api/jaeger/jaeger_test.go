package jaeger

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/traces"
)

func TestMicros(t *testing.T) {
	if _, ok := micros(""); ok {
		t.Fatal("micros(\"\") should be false")
	}
	if _, ok := micros("not-a-number"); ok {
		t.Fatal("micros(invalid) should be false")
	}
	got, ok := micros("1700000000123456")
	if !ok {
		t.Fatal("micros(valid) should be true")
	}
	want := time.UnixMicro(1700000000123456).UTC()
	if !got.Equal(want) {
		t.Fatalf("micros = %v, want %v", got, want)
	}
}

func TestParseTags(t *testing.T) {
	req := httptest.NewRequest("GET", `/api/traces?tags=%7B%22http.status%22%3A200%2C%22env%22%3A%22prod%22%7D&tag=region:eu`, nil)
	tags, err := parseTags(req)
	if err != nil {
		t.Fatalf("parseTags(json) unexpected error: %v", err)
	}
	if tags["http.status"] != "200" || tags["env"] != "prod" || tags["region"] != "eu" {
		t.Fatalf("parseTags(json) = %v", tags)
	}

	reqLogfmt := httptest.NewRequest("GET", `/api/traces?tags=service%3Dapi%20method%3DGET`, nil)
	tags, err = parseTags(reqLogfmt)
	if err != nil {
		t.Fatalf("parseTags(logfmt) unexpected error: %v", err)
	}
	if tags["service"] != "api" || tags["method"] != "GET" {
		t.Fatalf("parseTags(logfmt) = %v", tags)
	}

	reqBad := httptest.NewRequest("GET", `/api/traces?tags=%7Bbad`, nil)
	if _, err := parseTags(reqBad); err == nil {
		t.Fatal("parseTags(bad json) expected error")
	}
}

func TestToJaeger(t *testing.T) {
	tr := &traces.Trace{
		TraceID: "0123456789abcdef0123456789abcdef",
		Spans: []traces.Span{
			{
				TraceID:    "0123456789abcdef0123456789abcdef",
				SpanID:     "1111111111111111",
				Service:    "api",
				Name:       "GET /users",
				Kind:       "server",
				StartNs:    1_000_000_000,
				DurationNs: 5_000_000,
				StatusCode: "ok",
				Resource:   model.FromMap(map[string]string{"service.name": "api", "host.name": "node-1"}),
				Attrs:      model.FromMap(map[string]string{"http.method": "GET"}),
			},
			{
				TraceID:       "0123456789abcdef0123456789abcdef",
				SpanID:        "2222222222222222",
				ParentSpanID:  "1111111111111111",
				Service:       "api",
				Name:          "db.query",
				Kind:          "client",
				StartNs:       1_001_000_000,
				DurationNs:    2_000_000,
				StatusCode:    "error",
				StatusMessage: "timeout",
				Resource:      model.FromMap(map[string]string{"service.name": "api", "host.name": "node-1"}),
				EventsJSON:    `[{"time_unix_nano":1001500000,"name":"retry","attributes":{"attempt":"1"}}]`,
			},
		},
	}

	out := toJaeger(tr)
	if len(out.Processes) != 1 {
		t.Fatalf("Processes len = %d, want 1 deduplicated process", len(out.Processes))
	}
	if len(out.Spans) != 2 {
		t.Fatalf("Spans len = %d, want 2", len(out.Spans))
	}
	child := out.Spans[1]
	if len(child.References) != 1 || child.References[0].RefType != "CHILD_OF" || child.References[0].SpanID != "1111111111111111" {
		t.Fatalf("child References = %+v", child.References)
	}
	if len(child.Logs) != 1 || child.Logs[0].Timestamp != 1001500 {
		t.Fatalf("child Logs = %+v", child.Logs)
	}
}
