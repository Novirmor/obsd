# obsd

[![CI](https://github.com/Novirmor/obsd/actions/workflows/ci.yml/badge.svg)](https://github.com/Novirmor/obsd/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Go](https://img.shields.io/badge/go-1.27-00ADD8.svg)](go.mod)

```text
        _           ____
  ___  | |__   ___ |  _ \
 / _ \ | '_ \ / __|| | | |
| (_) || |_) |\__ \| |_| |
 \___/ |_.__/ |___/|____/
 observability daemon · metrics · logs · traces
```

A small observability backend for **metrics, logs and traces** in one store.
Applications and collectors write to it with the protocols they already
use. Grafana reads from it through the Prometheus, Loki and Jaeger APIs. It is
written in Go.

- **In:**
  - Prometheus remote write 1.0
  - OTLP gRPC `:4317` and HTTP `:4318`, for metrics, logs and traces
  - Loki push
- **Out:**
  - the Prometheus HTTP API (PromQL)
  - the Loki HTTP API (a LogQL subset)
  - the Jaeger query API
- **Storage:** Parquet files tracked by a [DuckLake](https://ducklake.select)
  catalog, on a local disk (standalone) or in S3-compatible storage
  (split).
- **Query engine:** DuckDB embedded in-process. PromQL and LogQL are
  compiled to SQL.

![obsd architecture](docs/assets/architecture.png)

<details>
<summary>Text / Mermaid diagram</summary>

```mermaid
flowchart LR
  subgraph Collectors["Collectors & SDKs"]
    RW["Prometheus remote_write 1.0"]
    OTLP["OTLP gRPC :4317 / HTTP :4318"]
    LOKI["Loki push"]
  end

  subgraph Ingest["Ingest path"]
    NORM["Normalize & tenant limits"]
    WAL["Local WAL"]
    HOT["In-memory DuckDB hot buffer"]
  end

  subgraph Lake["Lake & Cache"]
    CAT["DuckLake catalog (DuckDB / SQLite / Postgres)"]
    PARQ["Parquet files (local disk or S3)"]
    VALKEY["Valkey results cache + late marks (split)"]
  end

  subgraph Query["Query path (DuckDB: lake ∪ hot)"]
    PROM["Prometheus HTTP API (PromQL → SQL)"]
    LOG["Loki HTTP API (LogQL → SQL)"]
    JAE["Jaeger HTTP API (Span SQL)"]
  end

  RW & OTLP & LOKI --> NORM
  NORM --> WAL
  NORM --> HOT
  HOT -- "1-tx flush" --> CAT
  HOT -- "Parquet" --> PARQ
  CAT -. "pinned snapshot" .-> Query
  PARQ --> Query
  HOT -- "unflushed gens" --> Query
  VALKEY -. "cache & invalidation" .-> Query
  PROM & LOG & JAE --> GRAF["Grafana"]
```

</details>

## Status

| | |
|---|---|
| Release | **0.1.0**, 2026-12-01 (tag `v0.1.0`; built locally from source, no prebuilt container image yet) |
| Maturity | **Experimental.** A young, 0.x project: expect changes; see below |
| PromQL conformance (official suite, 661 queries, against Prometheus 3.7) | 661 / 661, also with native histograms enabled |
| Upstream Prometheus, Loki, Jaeger and OTLP cases, including native histograms | 80 / 80 |
| Deployment | standalone and split, with runnable examples |

**obsd is experimental software.** The conformance and durability suites
pass and the numbers below are measured, but this is a 0.x project: the
documented contracts (the lake schema, the WAL format, the API surface)
can still change between minor versions (additively where possible, and
called out in the notes), and there is no support commitment. Take
backups, and validate on your own workload before relying on it.

- **Performance** against Prometheus, Loki and Jaeger, measured in the
  November 2026 development sessions as balanced A/Bs through this
  repository's own harness (methodology:
  [docs/benchmarks.md](docs/benchmarks.md)):
  - The native stack still ingests a large corpus faster; the November
    rounds cut obsd's gap by a third or more: spans **+39%**, logs
    **+20–38%** (150k lines/s at the large corpus), span ACK p95
    **−21%/−39%**, logs ACK p95 **−60%**.
  - obsd answers log counts and trace searches over the corpus
    2.0–9.6× faster than the native stack.
  - The detailed session reports are part of the development history,
    not this repository; the claims above summarize their outcome.
- **Details:**
  - [which setup to choose](docs/architecture.md#recommended-setups)

## Quick start

**A demo with generated traffic and a dashboard.** Install the pinned
toolchain once with `mise install`, then:

```bash
task dev:up                   # obsd + demo traffic (obsgen) + RustFS + Grafana
open http://localhost:3000    # dashboard "obsd demo"; Explore works for metrics, logs and traces
task dev:down                 # also removes the compare stack and its volumes
```

**A stack to send your own data to.** It needs only Docker:

```bash
cd examples/standalone
docker compose up -d --build --wait
../smoke.sh                             # writes a metric, a log and a span, and reads them back
```

| Port | What |
|---|---|
| `9090` | remote write `/api/v1/write`, Loki push `/loki/api/v1/push`, and every read API |
| `4317` / `4318` | OTLP gRPC / OTLP HTTP |
| `3000` | Grafana, with the three data sources provisioned |

- **Split setup:** separate ingester and querier over Postgres + S3 + Valkey (Redis-compatible),
  in [`examples/split`](examples/split/).
- **Scraping & client configs:** obsd does not scrape targets itself; Prometheus (agent mode), Grafana Alloy and OpenTelemetry Collector configs are in [`examples/clients/`](examples/clients/) (see [`examples/`](examples/README.md)).

**Querying with `curl`:**

```bash
curl -sG 'http://localhost:9090/api/v1/query' --data-urlencode 'query=up'
curl -sG 'http://localhost:9090/loki/api/v1/query_range' --data-urlencode 'query=sum(count_over_time({job=~".+"}[5m]))'
curl -s  'http://localhost:9090/jaeger/api/traces?service=my-service&limit=5'
```

**Local development & test pyramid:**

```bash
task dev:storage   # RustFS only
task dev:run       # obsd with deploy/config/local.yaml
task dev:gen       # demo traffic: OTLP traces/logs/metrics, remote write, Loki push
task test:l1       # pre-commit static checks (gofumpt, vet, lint + complexity, ruff/ty)
task test:l2       # pre-push gate (L1 + unit/integration/py + deadcode + security)
task test:l3       # CI gate (unit + py + standalone smoke, no Docker)
```

## Choosing a setup

| Setup | Use it when |
|---|---|
| **Standalone** (default) | One machine and one disk are enough. It has the smallest footprint (285 MiB peak for the whole stack) and the freshest data (about 20 ms). |
| **Split** | Reads and writes need separate scaling, or data must live in object storage. It needs Postgres, S3, Valkey (Redis-compatible) and a persistent WAL volume. |
| **Prometheus, Loki and Jaeger** | Sustained ingest throughput, sub-10 ms freshness or alerting rules matter most. |

The measurements behind this table, durability notes and sizing are in
[architecture and recommended setups](docs/architecture.md).

## Documentation

| Topic | Document |
|---|---|
| How it works, deployment shapes, which setup to pick | [docs/architecture.md](docs/architecture.md) |
| Running it, sending data, Grafana | [examples/](examples/README.md) |
| Config file, presets, roles, tenants, ops endpoints | [docs/configuration.md](docs/configuration.md), [environment variables](docs/environment.md) |
| PromQL, LogQL, Jaeger API, OTLP mapping | [docs/query-languages.md](docs/query-languages.md) |
| Tests, conformance, compare stack, benchmarks | [docs/testing.md](docs/testing.md) |
| Working on obsd: contracts, workflows, agent skills | [AGENTS.md](AGENTS.md), [.agents/skills/](.agents/skills/) |
| Contributing: setup, hooks, test layers, conventions | [CONTRIBUTING.md](CONTRIBUTING.md) |
| What comes next | [docs/roadmap.md](docs/roadmap.md) |
| Security policy & network exposure | [SECURITY.md](SECURITY.md) |
| Release notes | [CHANGELOG.md](CHANGELOG.md) |
| Everything else | [docs/README.md](docs/README.md) |

## Limitations

- **No built-in TLS or authentication.** Run behind a reverse proxy on a
  trusted network and restrict `/internal/*`, `/api/v1/admin/*`,
  `/api/v1/status/lake`, and `/metrics` (all share `:9090`; see
  [SECURITY.md](SECURITY.md)).
- **Native histograms come from remote write 1.0 and, as an option, OTLP.**
  - Integer, float and NHCB histograms are stored and served in `query`
    and `query_range`.
  - OTLP exponential histograms are converted to classic buckets by
    default. `OBSD_OTLP_EXP_HISTOGRAMS=native` stores them as native
    histograms, as Prometheus does.
  - Remote write 2.0 is rejected with a clear error.
- **No alerting or recording rules.** `/api/v1/rules` and `/api/v1/alerts`
  return empty lists. Keep a ruler or Prometheus for alerting.
- **The WAL is local.** Unflushed writes survive a restart only if the
  ingester's WAL directory survives too: mount it on a persistent volume.
- **Split hot reads need configuration.** A querier sees unflushed data only
  with `OBSD_INGESTER_URLS`. Without it, data appears after a flush.
- **Error edge cases differ from Prometheus.**
  - Duplicate-labelset errors are detected only in the final result.
  - With NaN ties, `topk`/`bottomk` can pick different series than
    Prometheus' heap.
- **Log label APIs and deep pagination are slow at scale.**
  - LogQL `labels`/`series` scan the label columns of the time range; there
    is no separate index.
  - Log pages use `LIMIT/OFFSET` on a pinned snapshot.
- **Known issues in 0.1.0.**
  - Split dashboards during ingest occasionally spiked in the release
    confirmation A/B (350–657 ms p95 in 3 of 6 passes against a stable
    246–309 base; unexplained, queued for a dedicated A/B).
  - The standalone peak grows with throughput (336 → 358 MiB in the same
    A/B, under the benchmark's `GOMEMLIMIT=96MiB`); the 285 MiB figure
    from the pre-release scoreboard is a benchmark-configuration
    question, not a code budget.

## Repository layout

```
cmd/obsd                 server binary            cmd/obsgen       demo/load generator
internal/config          config + presets         internal/store   DuckDB, DuckLake, WAL, hot buffer, maintenance
internal/ingest          remote write, OTLP, Loki push conversion, limits
internal/query/promql    PromQL→SQL compiler + engine      internal/query/sqlfn   SQL macros + Go UDFs
internal/query/logql     LogQL parser, pipeline, engine    internal/query/traces  span queries
internal/api/{prom,loki,jaeger}   HTTP APIs                internal/server        wiring, roles, loops
internal/model           label sets, series ids   internal/envvar  OBSD_* variable parsing
tools/                   L1 helpers: link check, docs-vs-code check
taskfiles/               modular Taskfile groups (test, dev, perf, vps, security)
examples/                runnable standalone/split stacks, client configs, smoke test
deploy/                  compose files for the demo, e2e, compare and bench stacks; Grafana + Perses provisioning
test/                    e2e, upstream fixtures, PromQL compliance (separate module), perf harness
docs/                    documentation, architecture diagrams and guides
.github/workflows/       GitHub Actions CI: one job each for L1, L2, L3
.agents/skills/          agent skills: workflows and subsystem rules (.claude/skills links here)
pyproject.toml           Ruff and ty configuration for Python tooling
SECURITY.md              vulnerability reporting and network exposure notes
CHANGELOG.md             release notes
```


## License

Apache License 2.0; see [LICENSE](LICENSE). The embedded Go modules and
the bundled DuckDB extensions are listed in
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).

## AI-assisted development

obsd was developed with AI coding agents doing the typing and a human
maintainer directing every decision; the benchmark numbers come from the
repository's own harnesses on real hardware, and the public history is a
filtered copy of the private one. The details, and what every change had
to survive, are in [docs/ai-assistance.md](docs/ai-assistance.md).
