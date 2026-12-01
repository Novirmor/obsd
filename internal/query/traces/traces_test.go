package traces

import (
	"testing"
	"time"
)

func TestTraceHelpers(t *testing.T) {
	tm := time.Date(2026, 12, 1, 10, 0, 0, 123456789, time.FixedZone("UTC+2", 2*3600))
	if got, want := ts(tm).String(), "TIMESTAMP_NS '2026-12-01 08:00:00.123456789'"; got != want {
		t.Fatalf("ts() = %q, want %q", got, want)
	}

	if got := q("a'b").String(); got != "'a''b'" {
		t.Fatalf("q() = %q, want 'a''b'", got)
	}

	tr := Trace{
		Spans: []Span{
			{StartNs: 100},
			{StartNs: 500},
			{StartNs: 250},
		},
	}
	if got := lastStart(tr); got != 500 {
		t.Fatalf("lastStart() = %d, want 500", got)
	}
	if got := lastStart(Trace{}); got != 0 {
		t.Fatalf("lastStart(empty) = %d, want 0", got)
	}
}
