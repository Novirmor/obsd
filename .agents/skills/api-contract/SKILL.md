---
name: api-contract
description: Records and checks upstream fixtures that pin obsd's Prometheus, Loki, Jaeger and OTLP API behaviour. Use when an API response, ingest format or encoder changes, or when adding or updating a file under test/upstream/testdata.
---

obsd answers like Prometheus, Loki and Jaeger byte for byte where a
fixture checks it. The fixtures and their provenance live in
`test/upstream/testdata/`; `SOURCES.md` there says where each came from
and what its test compares.

## Steps

1. **Record from upstream.** Take the expected output from the pinned
   upstream release: its own test fixtures, or a response captured from
   its real binary with the flags written down. Expected output never
   comes from obsd. Done when the file is in `test/upstream/testdata/<source>/`
   with the upstream license beside it.
2. **Record the source.** Add or update the row in `SOURCES.md`: pinned
   version or commit link, the flags used to capture it, and what the test
   compares (bytes, a multiset, selected vectors). Done when someone could
   recapture the file from that row alone.
3. **Test it hot and flushed.** The test ingests through the public API,
   compares once from the hot buffer and again after
   `POST /api/v1/admin/flush`, as the existing tests in `test/upstream/` do.
   Encoders with a fixed JSON shape also get a unit test next to the
   encoder (`internal/api/prom/histogram_json_test.go` is the model).
4. **Run** `go test -tags duckdb_arrow -count=1 ./test/upstream/` (L2) and,
   for PromQL, `task test:correctness` (L4). Done when both pass.

To update a fixture, replace it from the newer pinned source, review the
expected cases by hand, and update the links in `SOURCES.md`.
