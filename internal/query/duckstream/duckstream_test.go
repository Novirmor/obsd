//go:build duckdb_arrow

package duckstream_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	"github.com/duckdb/duckdb-go/v2"

	"github.com/novirmor/obsd/internal/query/duckstream"
)

func conn(t *testing.T) *sql.Conn {
	t.Helper()
	cn, err := duckdb.NewConnector("", nil)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(cn)
	t.Cleanup(func() { db.Close() })
	c, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func scan(ctx context.Context, c *sql.Conn, q string, fn func([]uint64, []int64, []float64) error) error {
	return c.Raw(func(raw any) error { return duckstream.ScanU64I64F64(ctx, raw.(driver.Conn), q, fn) })
}

// The pinned driver must be the linked one, or every caller silently runs
// its fallback: bumping duckdb-go has to revisit duckstream.
func TestPinnedDriverLinked(t *testing.T) {
	if !duckstream.Available() {
		t.Fatal("duckstream unavailable: duckdb-go was bumped; check that duckdb.Conn still starts with the C connection and update pinned")
	}
}

func TestScanValuesAcrossChunks(t *testing.T) {
	c := conn(t)
	const n = 10_000 // several 2048-row chunks
	var rows int
	var sumA uint64
	var sumB int64
	var sumC float64
	err := scan(t.Context(), c, "SELECT range::UBIGINT, (range * 2)::BIGINT, range / 2.0 FROM range(10000)", func(a []uint64, b []int64, f []float64) error {
		for i := range a {
			sumA += a[i]
			sumB += b[i]
			sumC += f[i]
		}
		rows += len(a)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := uint64(n * (n - 1) / 2)
	if rows != n || sumA != want || sumB != int64(2*want) || sumC != float64(want)/2 {
		t.Fatalf("rows %d sums %d %d %v", rows, sumA, sumB, sumC)
	}
}

func TestScanRejectsWrongShapeAndNulls(t *testing.T) {
	c := conn(t)
	nop := func([]uint64, []int64, []float64) error { return nil }
	if err := scan(t.Context(), c, "SELECT 1::INTEGER, 2::BIGINT, 3.0", nop); err == nil || !strings.Contains(err.Error(), "type") {
		t.Fatalf("wrong type: %v", err)
	}
	if err := scan(t.Context(), c, "SELECT 1::UBIGINT, 2::BIGINT", nop); err == nil {
		t.Fatal("wrong column count accepted")
	}
	err := scan(t.Context(), c, "SELECT range::UBIGINT, range::BIGINT, CASE WHEN range = 3000 THEN NULL ELSE 1.0::DOUBLE END FROM range(5000)", nop)
	if err == nil || !strings.Contains(err.Error(), "NULL") {
		t.Fatalf("null: %v", err)
	}
	if err := scan(t.Context(), c, "SELECT error('boom')::UBIGINT, 1::BIGINT, 1.0::DOUBLE", nop); err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("execution error: %v", err)
	}
	stop := errors.New("stop")
	if err := scan(t.Context(), c, "SELECT range::UBIGINT, range::BIGINT, 1.0::DOUBLE FROM range(100000)", func([]uint64, []int64, []float64) error { return stop }); !errors.Is(err, stop) {
		t.Fatalf("callback error: %v", err)
	}
	// The connection stays usable after an abandoned stream.
	var v int
	if err := c.QueryRowContext(t.Context(), "SELECT 42").Scan(&v); err != nil || v != 42 {
		t.Fatalf("connection after abandoned stream: %v %v", v, err)
	}
}

func TestScanCancel(t *testing.T) {
	c := conn(t)
	ctx, cancel := context.WithCancel(t.Context())
	err := scan(ctx, c, "SELECT range::UBIGINT, range::BIGINT, 1.0::DOUBLE FROM range(10000000)", func([]uint64, []int64, []float64) error {
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
}
