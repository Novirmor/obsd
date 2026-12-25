// Verify a -write-shape replay outside its timed interval. Run against the
// just-closed DuckLake catalog, with the same -base epoch as the writer.
package main

import (
	"database/sql"
	"fmt"
	"os"
	"strconv"
	"strings"

	_ "github.com/duckdb/duckdb-go/v2"
)

func main() {
	if len(os.Args) != 4 {
		fmt.Fprintln(os.Stderr, "usage: verifyshape SHAPE CLOSED_CATALOG BASE_UNIX_SECONDS")
		os.Exit(2)
	}
	shape, catalog := os.Args[1], os.Args[2]
	db, err := sql.Open("duckdb", "")
	check(err)
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`LOAD ducklake; SET threads=2; ATTACH 'ducklake:` + strings.ReplaceAll(catalog, "'", "''") + `' AS lake (READ_ONLY)`)
	check(err)
	var query string
	var total, good, distinct, want int
	switch shape {
	case "logs-100", "logs-4096", "logs-4096-burst":
		size, err := strconv.Atoi(strings.Split(shape, "-")[1])
		check(err)
		epoch, err := strconv.ParseInt(os.Args[3], 10, 64)
		check(err)
		want = 100_000
		query = fmt.Sprintf(`WITH logs AS (
 SELECT *, epoch_ns(ts)-%d AS k FROM lake.logs
 ) SELECT count(*), count(DISTINCT k), count(*) FILTER (WHERE k BETWEEN 0 AND 99999
 AND labels['job']='shape' AND labels['host']=CAST(k%%4 AS VARCHAR)
 AND body=rpad(printf('level=info order=%%08x msg=',k),%d,'abcdefgh')) FROM logs`, epoch*1e9, size)
	case "spans-repeat", "spans-unique":
		want = 400_000
		key, request := "0", "0"
		if shape == "spans-unique" {
			key = "1+((round_no-1)*250+(x-1)//400)*4+(x-1)%4"
			request = "res*100+((x-1)//4)%100"
		}
		query = fmt.Sprintf(`WITH ids AS (
 SELECT *, ('0x'||left(trace_id,2))::BIGINT AS round_no, ('0x'||right(trace_id,8))::BIGINT AS x FROM lake.spans
 ), resource AS (SELECT *, %s AS res FROM ids)
 SELECT count(*), count(DISTINCT trace_id), count(*) FILTER (WHERE round_no BETWEEN 1 AND 4 AND x BETWEEN 1 AND 100000
 AND name='checkout' AND attrs['result']=IF(x%%10=0,'retry','ok')
 AND attrs['request']=printf('%%08x',%s) AND resource_attrs['instance']=printf('%%08x',res)) FROM resource`, key, request)
	default:
		panic("unknown shape")
	}
	check(db.QueryRow(query).Scan(&total, &distinct, &good))
	if total != want || distinct != want || good != want {
		panic(fmt.Sprintf("%s total=%d distinct=%d correct=%d want=%d", shape, total, distinct, good, want))
	}
	fmt.Printf("%s\trows=%d\tdistinct=%d\tcontent_ok=%d\n", shape, total, distinct, good)
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}
