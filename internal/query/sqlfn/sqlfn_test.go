package sqlfn

import (
	"context"
	"database/sql"
	"testing"

	_ "github.com/duckdb/duckdb-go/v2"
)

func TestRegister(t *testing.T) {
	db, _ := sql.Open("duckdb", "")
	db.SetMaxOpenConns(4)
	if err := Register(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	// Run on several connections to prove UDFs/macros are database-wide.
	for i := 0; i < 3; i++ {
		c, _ := db.Conn(context.Background())
		defer c.Close()
		var a, b float64
		var s, m string
		err := c.QueryRowContext(context.Background(), `SELECT prom_ln(-1::DOUBLE), prom_bucket_quantile(0.5, ['1','2','+Inf'], [1.0, 2.0, 2.0]),
			prom_fmt(1.0::DOUBLE), prom_set(map(['b','a'],['1','2']), 'c', 'x')::VARCHAR`).Scan(&a, &b, &s, &m)
		if err != nil {
			t.Fatal(err)
		}
		if a == a || b != 1 || s != "1" || m != "{a=2, b=1, c=x}" {
			t.Fatalf("got %v %v %v %v", a, b, s, m)
		}
		var e string
		if err := c.QueryRowContext(context.Background(), `SELECT prom_drop(prom_set(prom_empty(), 'x', ''), ['a'])::VARCHAR || prom_eq('NaN'::DOUBLE, 'NaN'::DOUBLE)::VARCHAR`).Scan(&e); err != nil {
			t.Fatal(err)
		}
		if e != "{}false" {
			t.Fatal(e)
		}
	}
}
