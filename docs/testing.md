# Testing and benchmarks

The toolchain (Go, task and the profiling tools) is pinned in [`mise.toml`](../mise.toml).
Run `mise install` once, then use `task …`. `task --list` shows every
task.

## The local gate

The five levels are disjoint: each suite runs in exactly one level. The
git hooks run L1 and L2 locally; GitHub Actions runs L1, L2 and L3 as
three parallel jobs (`.github/workflows/ci.yml`), so a skipped or missing
hook is still caught. L4 and L5 run by hand.

```bash
mise install && task hooks   # once per clone: tools and git hooks
task check                   # L1 + L2, also the pre-push hook
task ci                      # L1 + L2 + L3 + L4, before a merge into main (Docker)
pre-commit run --all-files   # every commit hook over the whole tree
```

- **On commit:** whitespace and end-of-file fixes, YAML and JSON syntax,
  large files, merge markers, private keys, `gitleaks` on the staged
  changes, no `.env` files, `gofumpt`,
  `go mod tidy -diff`, `golangci-lint` (including `gocyclo` / `gocognit` <= 30),
  `ruff` (including `C901` <= 15) + `ty`, relative Markdown links and their heading
  anchors (`tools/checklinks.py`), docs against code (`tools/checkdocs.py`), and the
  GitHub workflows (`actionlint`, `zizmor`), third-party notices against the
  linked modules (`tools/checknotices.py`).
- **`task ci`** fetches `bin/prometheus` when it is missing.
- **Recorded data is never rewritten by the hooks:** upstream fixtures,
  `test/fixtures`, the SQL golden file and fuzz corpora are excluded.
- **False positives** of `gitleaks` can be added to `.gitleaksignore` with a
  comment.

## Test levels

```mermaid
flowchart LR
  L1["L1: static<br/>gofumpt, tidy, vet, lint,<br/>ruff/ty, links, checkdocs,<br/>actionlint, zizmor"] --> L2["L2: in-process<br/>unit + integration + py<br/>+ deadcode + security"]
  L2 --> L3["L3: binary<br/>build + smoke<br/>(no Docker)"]
  L3 --> L4["L4: Docker<br/>E2E + compliance (661+80)<br/>+ microbench + short PDF"]
  L4 --> L5["L5: dedicated VPS<br/>hostprobe + scoreboard<br/>+ full MD/PDF report"]
```

| Level | Command | Runs on | Scope & report |
|---|---|---|---|
| **L1 static** | `task test:l1` | pre-commit hook, pre-push hook, CI | `fmt-check` (`gofumpt`), `tidy-check` (both modules), `vet`, `lint` (`golangci-lint`: correctness, `gosec`, performance, `gocyclo`/`gocognit <= 30`), `lint-py` (`ruff` with `C901 <= 15` + `ty`), Markdown links, docs against code, workflows (`actionlint`, `zizmor`), third-party notices (`tools/checknotices.py`), no non-test Go file over 600 lines (`tools/checkgodfiles.py`) |
| **L2 in-process** | `task test:l2` | pre-push hook (after L1), CI | All in-process tests (`test:all`: Go unit and integration + Python), `task deadcode`, `task security` (`gitleaks`, `govulncheck`, `trivy`, Semgrep Community rules). The security scanners also run weekly on `main` (`.github/workflows/security.yml`) |
| **L3 binary** | `task test:l3` | CI, local | Builds `obsd` and runs the smoke test against the binary (`test:smoke`, no Docker) |
| **L4 Docker** | `task test:l4` | Developer machine (Docker) | Docker E2E (`e2e`, `e2e-split`, `e2e-redis`), conformance (`test:correctness`: upstream fixtures + PromQL compliance, 661/661 + 80/80), fuzzing (`test:fuzz`, 30 s per target), microbenchmarks at 100 iterations (a check that they run, not a measurement) + **short** MD/PDF report (`bench/l4/*/report.{md,pdf}`) |
| **L5 VPS** | `task test:l5` / `task vps:l5` | Dedicated VPS (`task vps:*`) | Host fingerprint (`hostprobe`), scoreboard of standalone/split/native on one build (3 passes, obsd results cache on) + **full** MD/PDF report (`bench/l5/*/report.{md,pdf}`). It backs claims against the native stack; a change between two builds is measured with `task perf:ab`, outside the levels |

Individual building-block tasks:

| Layer | Command | Needs | What it covers |
|---|---|---|---|
| Unit (Go) | `task test:unit` | Go + cgo | The packages that need no store: `internal/model`, `internal/config`, `internal/api`, `cmd/obsd`, `cmd/obsbench`, `test/taskfile` |
| Unit (Python) | `task test:py` | `uv` + `typst` | `test/perf/test_*.py` (scheduler, summarizer, Markdown/PDF report generator) and `tools/test_*.py` (the link and docs checks) |
| Integration | `task test:integration` | DuckDB in-process | Everything that opens a store or runs an engine: `internal/store`, `internal/ingest`, `internal/query/…`, `internal/server`, upstream fixture suite |
| All in-process | `task test:all` | as above | All three in-process layers together (`unit` + `integration` + `py`) |
| Smoke | `task test:smoke` | Go + cgo | Builds `obsd` and runs `examples/smoke.sh` against a temporary standalone instance (no Docker) |
| Image smoke | `test/image-smoke.sh IMAGE` | Docker | Checks the version, the license files and `examples/smoke.sh` in a standalone container. `.github/workflows/image.yml` runs it on amd64 and arm64 when a pull request touches the image, and before a release tag publishes to GHCR |
| Black-box e2e | `task test:e2e`, `test:e2e-split`, `test:e2e-redis`, `test:e2e-disk`, `test:helm` | Docker | The containerized stacks, a full volume, and the Helm chart on kind |
| Perf smoke | `task test:perf-smoke` | Go + cgo | Compiles and runs the hot-path Go benchmarks with fixed iterations, so they cannot bit-rot |
| Reports | `task perf:report RUN=bench/... [PROFILE=full\|short]` | `typst` for PDF | Renders `report.md` and `report.pdf` from a completed L4 or L5 run |
| Complexity | `task complexity` | `golangci-lint`, `ruff` | Checks cyclomatic and cognitive complexity (`gocyclo`, `gocognit <= 30`; `ruff C901 <= 15`) |
| Fuzzing | `task test:fuzz [FUZZTIME=5m]` (in L4) | Go | 10 targets: ingest decoders (remote write, Loki push proto and JSON, OTLP), query -> SQL (PromQL label values and whole queries, LogQL text), config and `OBSD_*` parsing. The seeds and every crash found (`testdata/fuzz/`, committed) run as plain tests in L2 |
| Generated SQL | `go test -tags duckdb_arrow ./test/sqlgolden/` (in `test:integration`) | DuckDB in-process | Records every statement obsd sends to DuckDB for a fixed workload and compares it with `test/sqlgolden/testdata/statements.sql`; `-update` rewrites it after an intended change |
| SQL policy | `go test ./internal/sqlb/` (in `test:unit`) | Go | SQL in the query and store packages is built only through `internal/sqlb`, with literal formats |
| Docs vs code | `uv run --no-project python tools/checkdocs.py` | `task` | Every `OBSD_*` variable in the code is in `docs/environment.md` and the reverse, every `task <name>` in the Markdown exists, every `obsd_*` metric is in `docs/configuration.md` |
| Dead code | `task deadcode` | `deadcode` | Fails if unreachable Go functions exist in `obsd`, `obsgen`, `obsbench` |
| Security | `task security` (`security:secrets`, `security:vuln`, `security:trivy`, `security:trivy-image`) | `gitleaks`, `govulncheck`, `trivy` | Scans git history for secrets, Go modules for CVEs, and repo/Dockerfiles for misconfigurations |

A test's layer follows its package: pure logic stays a unit test next to
the code; anything needing a store or the engines is integration; the
black-box suites live in `test/` and skip without their environment, so
`task test:all` stays hermetic.

## Correctness

```bash
task vet               # go vet over the production build (duckdb_arrow)
task test:all          # store consistency, catalogs, OTLP, LogQL, PromQL differential, HTTP end to end, Python
task test:e2e          # black-box tests against the containerized stack (builds the image)
task test:e2e-split    # the same for split roles over Postgres and S3, with hot reads and the Valkey cache
task test:e2e-redis-secure   # the same with TLS and tokens, also to Valkey; test:e2e-ha-secure adds admin listeners
task test:e2e-redis    # ingester + querier + real Valkey (Redis-compatible): unflushed reads, cache hits, late-write invalidation
task test:e2e-disk     # a small volume fills up: no acknowledged log line is lost, writes come back by themselves
task test:prometheus   # one-off: fetch the reference Prometheus into bin/
task test:correctness  # upstream Jaeger/Loki/OTLP cases + the full PromQL suite (with native histograms)
```

| Suite | Result |
|---|---:|
| Official PromQL compliance, 661 queries vs Prometheus 3.7.0 (including native histograms) | 661 / 661 |
| Upstream Prometheus, Jaeger, Loki and OTLP cases (`test/upstream`), including native histograms from remote write and OTLP | 80 / 80 |

How the suites run:
- **Fixture provenance:** [SOURCES.md](../test/upstream/testdata/SOURCES.md).
- **Helm:** `task test:helm` installs the [chart](helm.md#testing-the-chart) in
  both modes on a throwaway kind cluster.
- **e2e tasks:**
  - Each starts its own compose project on separate ports, so it can run
    next to `task dev:up`, and tears it down afterwards.
  - The tests in `test/e2e` skip unless `OBS_E2E_ADDR` is set, so
    `task test:all` stays hermetic.
- **Split mode:** [split Redis test](split-redis-test.md) describes the
  hot-read contract and what `test:e2e-redis` covers.

Native histograms carry an extra contract on top of this: WAL v2 replay,
SIGKILL-after-acknowledgement and mixed float/histogram series are covered
by the suites above.

## Example stacks

`examples/smoke.sh` writes a metric, a log line and a span over OTLP. It
then reads each one back through the Prometheus, Loki and Jaeger APIs. See
[examples](../examples/README.md).

## Compare stack: obsd vs the originals

`task dev:compare-up` runs a showdown on its own compose project
(`obs-compare`).
- **Traffic:** `obsgen` fans the same telemetry out to obsd and to
  Prometheus, Loki and Jaeger.
- **Dashboards:**
  - **Grafana** at `http://localhost:3300`, dashboard *observability
    showdown*: request rate, error ratio, p95, memory and log volume per
    contender, plus log panels and trace tables.
  - **Perses** at `http://localhost:38080`, dashboard *Observability
    Showdown*: the same queries per data source. Traces stay in Grafana,
    because Perses speaks Tempo, not Jaeger.
- **Endpoints:**
  - obsd-go `http://localhost:29090`
  - Prometheus `http://localhost:29095`
  - Loki `http://localhost:23100`
  - Jaeger UI `http://localhost:28686`
  - RustFS `http://localhost:29001`
- **Traffic counters:** `docker compose -p obs-compare logs obsgen` shows
  the fan-out counters. `obsgen -target` accepts any mix of OTLP gRPC/HTTP,
  remote write and Loki push endpoints (`obsgen -h`).
- **Teardown:** `task dev:compare-down` removes the stack **and its volumes**,
  and `task dev:down` includes it.

## Performance

| Tool | What |
|---|---|
| `task perf:stack-up`, `task perf:stack`, `task perf:stack-down` | obsd vs Prometheus, Loki and Jaeger on one host; markdown report under `bench/` |
| `test/perf/modes.py` | the replay harness behind every published scoreboard: standalone, split and native, balanced A/B with `--stage` |
| `test/perf/histbench` | native-histogram ingest rate and `histogram_quantile` latency |
| [Go performance tooling](go-perf-tooling.md) | profiling, benchstat, PGO |
| [VPS benchmark host](vps-benchmark-host.md) | running the harness on a disposable DigitalOcean droplet |

- **Methodology:** [benchmarks](benchmarks.md).
- **Outcome:** summarized in the [roadmap](roadmap.md) and the README;
  the session-by-session record lives in the development history.
- **Lessons:** [lessons learned](lessons-learned.md).
