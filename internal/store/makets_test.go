package store_test

import (
	"testing"

	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

// TestMakeTimestampNs documents DuckDB's make_timestamp_ns constructor for
// nanosecond timestamps stored as BIGINT.
func TestMakeTimestampNs(t *testing.T) {
	s := testutil.Store(t, nil)
	var out int64
	err := s.DB.QueryRow("SELECT epoch_ns(make_timestamp_ns(1732152000123456789))").Scan(&out)
	if err != nil {
		t.Fatal(err)
	}
	if out != 1732152000123456789 {
		t.Fatalf("make_timestamp_ns broken: %d", out)
	}
	_ = store.MetricsSamples
}
