---
name: query
description: How obsd answers PromQL, LogQL and Jaeger queries, and how to prove a query change matches upstream. Use before changing internal/query, adding a PromQL function or LogQL stage, or debugging a wrong query result.
---

## PromQL

- **Two engines.** `Engine.exec` (`engine.go`) checks whether the query
  touches a native-histogram metric of the tenant (`touchesHistogram`).
  If so it runs on the embedded Prometheus engine (`promengine.go`,
  `promstorage.go`); every other query compiles to DuckDB SQL
  (`compile.go` for the core, `selectors.go`, `functions.go`,
  `operators.go`), with `grouped_rate.go` as a fast path for grouped
  rates.
- **No silent fallback.** Valid PromQL the compiler cannot express returns
  `UnsupportedError`, which the API answers as a 400. Implement the
  construct in the compiler, or route it to the Prometheus engine on
  purpose.
- **Results cache** (`cache.go`, `cache_redis.go`): range results are cached
  per tenant and invalidated by late-write marks (see the
  [`store`](../store/SKILL.md) skill). Histogram queries bypass it.
- **Proof of a change:**
  1. Add the queries to `testutil.PromQueries`
     (`internal/testutil/promdata.go`); `TestCompareWithPrometheus`
     runs them on obsd and on Prometheus' engine over the same data
     (L2). Histogram queries go in `compare_hist_test.go`.
  2. `task test:compliance` runs the official PromQL suite against a real
     Prometheus 3.7 binary (L4; it needs `bin/prometheus`, which
     `task test:prometheus` fetches). Done when it reports every case
     passing, as before the change.

## Generated SQL

Every query becomes SQL through `internal/sqlb`: SQL text sits in
`sqlb.Fmt` format literals, values enter through `sqlb.Str`, `Int`,
`Float`, names through `Ident`. `test/sqlgolden` records all statements
for a fixed workload: a refactor keeps it byte-identical; an intended SQL
change reruns it with `go test -tags duckdb_arrow ./test/sqlgolden -update`
and the diff is reviewed in the same commit.

## LogQL

`lexer.go`, `parse.go` and `parse_stages.go` build the syntax tree
(`ast.go`) for the supported subset; `pipeline.go`, `parsers.go` and
`predicates.go` run stages per line; `engine.go` turns selectors and
filters into SQL, with log queries in `logs.go`, metric queries in
`metric.go`, `rangeagg.go` and `vector.go`, and metadata calls in
`meta.go`. Unit cases are in `logql_test.go`; behaviour against Loki is
checked by `test/upstream/loki_test.go` (L2). A new stage or function
gets a case in both, and a line in `docs/query-languages.md`.

## Traces

`internal/query/traces/traces.go` serves the Jaeger API from the `spans`
table. `test/upstream/jaeger_test.go` replays Jaeger's own storage
fixtures (L2).

## Results

- A query whose result differs from upstream is a bug in obsd unless
  `docs/query-languages.md` lists the difference.
- Expected values come from the upstream engine or binary, never from
  obsd's own output; see [`api-contract`](../api-contract/SKILL.md) for
  recorded fixtures.
