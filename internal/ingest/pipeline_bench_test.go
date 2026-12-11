package ingest_test

// Stage benchmarks for the logs and traces ingest pipelines, shaped like the
// replay corpus (200-entry Loki JSON pushes, 100-span OTLP exports).
// Run: go test -tags duckdb_arrow -bench . -benchmem ./internal/ingest

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/grafana/loki/pkg/push"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

func lokiBody(n int) []byte {
	return lokiBodySize(n, 0)
}

// lokiBodySize builds a 200-line-shaped Loki JSON push; size > 0 pads every
// line to exactly that many bytes (the 4 KiB case in the G3 benchmark).
func lokiBodySize(n, size int) []byte {
	var b strings.Builder
	b.WriteString(`{"streams":[{"stream":{"job":"bench","host":"h0"},"values":[`)
	now := time.Now().UnixNano()
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		line := fmt.Sprintf("level=info order=%d state=%s", i, "accepted")
		if size > 0 {
			line = sizedLine(size, i)
		}
		fmt.Fprintf(&b, `["%d","%s"]`, now+int64(i)*1000000, line)
	}
	b.WriteString(`]}]}`)
	return []byte(b.String())
}

func sizedLine(size, i int) string {
	prefix := fmt.Sprintf("level=info order=%d msg=", i)
	if size <= len(prefix) {
		return prefix[:size]
	}
	pad := strings.Repeat("abcdefgh", (size-len(prefix)+7)/8)
	return prefix + pad[:size-len(prefix)]
}

func lokiPush(t testing.TB, n int) *push.PushRequest {
	t.Helper()
	req, _, err := ingest.DecodeLokiPush(lokiHTTPBody(t, lokiBody(n)), 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	return req
}

func lokiHTTPBody(t testing.TB, raw []byte) *http.Request {
	t.Helper()
	r, err := http.NewRequest("POST", "/loki/api/v1/push", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Content-Type", "application/json")
	return r
}

func BenchmarkLokiDecodeJSON(b *testing.B) {
	raw := lokiBody(200)
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, _, err := ingest.DecodeLokiPush(lokiHTTPBody(b, raw), 4<<20); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLokiConvert(b *testing.B) {
	req := lokiPush(b, 200)
	c := ingest.NewLogsConverter(nil)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		batch, n, err := c.ConvertLoki("t1", req)
		if err != nil || n != 200 {
			b.Fatal(n, err)
		}
		_ = batch
	}
}

// BenchmarkLokiDecodeConvert measures the JSON decode plus row conversion,
// for 200-line requests with 100 B and 4 KiB lines.
func BenchmarkLokiDecodeConvert100(b *testing.B) {
	benchmarkLokiDecodeConvert(b, 100)
}

func BenchmarkLokiDecodeConvert4096(b *testing.B) {
	benchmarkLokiDecodeConvert(b, 4096)
}

func benchmarkLokiDecodeConvert(b *testing.B, size int) {
	raw := lokiBodySize(200, size)
	c := ingest.NewLogsConverter(nil)
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	for b.Loop() {
		req, _, err := ingest.DecodeLokiPush(lokiHTTPBody(b, raw), 4<<20)
		if err != nil {
			b.Fatal(err)
		}
		batch, n, err := c.ConvertLoki("t1", req)
		if err != nil || n != 200 {
			b.Fatal(n, err)
		}
		_ = batch
	}
}

func BenchmarkLokiAppend(b *testing.B) {
	s := testutil.Store(b, nil)
	req := lokiPush(b, 200)
	c := ingest.NewLogsConverter(nil)
	batch, n, err := c.ConvertLoki("t1", req)
	if err != nil || n != 200 {
		b.Fatal(n, err)
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := s.Append(store.SignalLogs, batch); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLokiAppend1600(b *testing.B) {
	s := testutil.Store(b, nil)
	req := lokiPush(b, 1600)
	c := ingest.NewLogsConverter(nil)
	batch, n, err := c.ConvertLoki("t1", req)
	if err != nil || n != 1600 {
		b.Fatal(n, err)
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := s.Append(store.SignalLogs, batch); err != nil {
			b.Fatal(err)
		}
	}
}

func benchTraces(n int) ptrace.Traces {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "bench")
	spans := rs.ScopeSpans().AppendEmpty().Spans()
	for i := 0; i < n; i++ {
		p := spans.AppendEmpty()
		p.SetTraceID(pcommon.TraceID([16]byte{1, byte(i >> 8), byte(i)}))
		p.SetSpanID(pcommon.SpanID([8]byte{byte(i)}))
		p.SetName("checkout")
		p.SetStartTimestamp(pcommon.NewTimestampFromTime(time.Now()))
		p.SetEndTimestamp(pcommon.NewTimestampFromTime(time.Now().Add(time.Millisecond)))
		p.Attributes().PutStr("result", "ok")
		e := p.Events().AppendEmpty()
		e.SetName("work")
		e.Attributes().PutStr("stage", "ok")
	}
	return td
}

func BenchmarkSpanConvert(b *testing.B) {
	td := benchTraces(100)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		batch, n := ingest.ConvertTraces("t1", td)
		if n != 100 {
			b.Fatal(n)
		}
		_ = batch
	}
}

func BenchmarkSpanAppend(b *testing.B) {
	s := testutil.Store(b, nil)
	batch, _ := ingest.ConvertTraces("t1", benchTraces(100))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := s.Append(store.SignalTraces, batch); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkSpanAppendUnique appends spans whose attribute sets are all new,
// so every row also writes two dictionary entries (attrs and the resource
// attributes of its batch), as with per-request ids in span attributes.
func BenchmarkSpanAppendUnique(b *testing.B) {
	s := testutil.Store(b, nil)
	batches := make([]*store.Batch, b.N)
	for i := range batches {
		td := benchTraces(100)
		rs := td.ResourceSpans().At(0)
		rs.Resource().Attributes().PutStr("instance", fmt.Sprintf("%08x", i))
		spans := rs.ScopeSpans().At(0).Spans()
		for j := 0; j < spans.Len(); j++ {
			spans.At(j).Attributes().PutStr("request", fmt.Sprintf("%08x", i*100+j))
		}
		batches[i], _ = ingest.ConvertTraces("t1", td)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := s.Append(store.SignalTraces, batches[i]); err != nil {
			b.Fatal(err)
		}
	}
}

var _ = io.Discard
