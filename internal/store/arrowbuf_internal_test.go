package store

import (
	"strings"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/model"
)

// The columnar path covers every table whose hot columns are scalar, Dict
// or Map; list/struct columns keep the appender.
func TestArrowCoverage(t *testing.T) {
	for _, tb := range AllTables {
		_, ok := newArrowBuf(tb)
		if want := tb != MetricsHistograms; ok != want {
			t.Errorf("%s: columnar=%v, want %v", tb.Name, ok, want)
		}
	}
}

// Map columns encode as two string lists; a wrong value type names the
// column and leaves the buffered row count unchanged.
func TestArrowEncoding(t *testing.T) {
	buf, ok := newArrowBuf(MetricsSeries)
	if !ok {
		t.Fatal("metrics_series not columnar")
	}
	defer buf.release()
	day := time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC)
	ls := model.Labels{{Name: "__name__", Value: "m"}}
	if err := appendArrowRows(buf, [][]any{SeriesRow("t1", day, 7, "m", ls)}, nil); err != nil {
		t.Fatal(err)
	}
	if buf.rows != 1 {
		t.Fatalf("buffered %d rows, want 1", buf.rows)
	}
	bad := SeriesRow("t1", day, 7, "m", ls)
	bad[2] = "seven" // series_id
	if err := appendArrowRows(buf, [][]any{bad}, nil); err == nil || !strings.Contains(err.Error(), "series_id") {
		t.Fatalf("wrong-typed series_id = %v, want a series_id error", err)
	}
	if buf.rows != 1 {
		t.Fatalf("buffered rows changed by a refused row: %d", buf.rows)
	}
}
