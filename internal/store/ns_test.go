package store_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"testing"
	"time"

	"github.com/duckdb/duckdb-go/v2"
)

// TestAppenderNanosecondPrecision documents what the DuckDB appender does
// with nanosecond-precision time.Time values in a TIMESTAMP_NS column.
func TestAppenderNanosecondPrecision(t *testing.T) {
	cn, err := duckdb.NewConnector("", nil)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(cn)
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE t (ts TIMESTAMP_NS)"); err != nil {
		t.Fatal(err)
	}
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var app *duckdb.Appender
	err = conn.Raw(func(dc any) error {
		var e error
		app, e = duckdb.NewAppender(dc.(driver.Conn), "memory", "main", "t")
		return e
	})
	if err != nil {
		t.Fatal(err)
	}
	const in int64 = 1732152000123456789
	if err := app.AppendRow(time.Unix(0, in).UTC()); err != nil {
		t.Fatal(err)
	}
	if err := app.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	var out int64
	if err := db.QueryRow("SELECT epoch_ns(ts) FROM t").Scan(&out); err != nil {
		t.Fatal(err)
	}
	if out != in {
		t.Logf("go appender truncates TIMESTAMP_NS to microseconds: in=%d out=%d", in, out)
	}
}
