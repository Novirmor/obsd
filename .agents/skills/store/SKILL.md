---
name: store
description: Invariants, file map and required tests of obsd's storage engine (internal/store, internal/ingest). Use before changing ingest, the WAL, flush, snapshots, the hot buffer, late-write marks or the lake schema.
---

Read the package comment of `internal/store/store.go` first: it states the
read-consistency model the invariants protect.

## Files

| File | Path through the store |
|---|---|
| `store.go` | types, `Open`, `Close` |
| `setup.go` | DuckDB settings, extensions, catalog attach, lake tables |
| `hotgen.go` | a hot generation's tables, dictionaries and appenders |
| `append.go` | write path: validate, WAL record, hot-generation append, appender flush |
| `flush.go` | rotation, the lake commit and its resolution, GC of hot tables |
| `snapshot.go` | read path: `Acquire`, `Snapshot.From`, hot parts |
| `recover.go` | WAL replay at start-up |
| `backup.go` | backup and restore of a file catalog with local data |
| `wal.go` | WAL writer, sync loop, fsync |
| `wal_codec.go` | WAL record format (`walVersion`), encode and decode |
| `wal_segments.go` | segment files: read back, list, commit info |
| `late.go`, `late_redis.go` | late-write marks for the results cache |
| `remotehot.go` | split mode: serving and reading hot data over HTTP |
| `schema.go` | lake tables: a contract (see `AGENTS.md`) |

## Invariants

Each one has tests; a change that touches an invariant extends its tests
in the same commit.

| Invariant | How the code keeps it | Tests |
|---|---|---|
| **A row is seen exactly once.** | A flush commits whole generations under a commit token; readers pin a snapshot and add only generations it does not contain. A commit with an unknown outcome stays unresolved, readers on the pre-commit snapshot, until the next flush finds its token (`resolveCommit`). | `flush_resolve_internal_test.go`, `flush_snapshot_internal_test.go`, `snapshot_race_test.go` |
| **An acknowledged write survives SIGKILL.** | The ACK follows the WAL write; a lake commit names the segments it makes durable; one request never spans WAL records, and no record exceeds `walMaxRecord`. | `wal_test.go`, `crash_histograms_test.go` (kills a real process) |
| **Late-write marks reach Redis before their rows are readable** by a querier or in the lake. | Marks are published before ServeHot answers and before a flush commits; `publishLate` is serialized. While Redis is down, queries over those rows fail by design. | `late_redis_test.go`, `internal/server/split_test.go` |
| **A refused write leaves nothing behind.** | A request is validated before any row is appended; the metrics writer forgets the series it cached for a refused request (`MetricsWriter.forget`). | `write_group_test.go`, `dict_internal_test.go`, `internal/ingest/metrics_internal_test.go` |

## SQL

The store's SQL (set-up, flush, snapshots, remote hot reads) is built with
`internal/sqlb` like the query engines'. A table or column name from the
schema goes through `sqlb.Ident` or `sqlb.Expr`; a value through `sqlb.Str`
or `sqlb.Int`. `test/sqlgolden` covers flush and ServeHot statements too.

## Changing the WAL layout

1. Bump `walVersion` in `wal_codec.go` and teach the decoder the new layout while
   it still reads every older version.
2. Keep a test that replays a segment of the previous version
   (`TestWALReplaysVersion1Segment` in `histograms_test.go` is the model).
3. Note the change in `CHANGELOG.md`.

## Tests

- `package store` tests cannot import `internal/testutil` (it imports this
  package): use `openTestStore` (`dict_internal_test.go`); WAL tests use
  `walStore` and `crash` (`wal_test.go`). The same holds for
  `package ingest`.
- Run `go test -tags duckdb_arrow -race ./internal/store/` while working;
  the levels that verify a store change are in the
  [`verify`](../verify/SKILL.md) skill.
