package ingest

import (
	"fmt"
	"strings"
	"testing"

	"github.com/grafana/loki/pkg/push"
)

func BenchmarkDetectLevel(b *testing.B) {
	lines := []string{
		`ts=2026-12-09T01:00:00Z level=info msg="request handled" dur=12ms`,
		`{"time":"2026-12-09T01:00:00Z","severity":"WARN","msg":"slow query"}`,
		`2026-12-09 01:00:00 ERROR failed to connect to upstream`,
		`plain log message without any level keyword at all`,
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = DetectLevel(lines[i&3])
	}
}

func BenchmarkDecodeLokiJSON(b *testing.B) {
	var sb strings.Builder
	sb.WriteString(`{"streams":[{"stream":{"job":"api","env":"prod"},"values":[`)
	for i := range 200 {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, `["%d","level=info msg=\"ok\" req=%d"]`, 1700000000000000000+int64(i), i)
	}
	sb.WriteString(`]}]}`)
	raw := []byte(sb.String())

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var req push.PushRequest
		if err := decodeLokiJSON(raw, &req); err != nil {
			b.Fatal(err)
		}
	}
}
