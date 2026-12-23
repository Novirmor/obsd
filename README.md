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
  - Prometheus remote write 1.0 and 2.0 (`io.prometheus.write.v2.Request`)
  - Built-in Prometheus exporter scraping (`-roles scrape` or lightweight `-roles agent`)
  - Prometheus alerting & recording rules (`-roles rule`, integrated or standalone remote)
  - OTLP gRPC `:4317` and HTTP `:4318`, for metrics, logs and traces
  - Loki push
- **Out:**
  - the Prometheus HTTP API (PromQL)
  - the Loki HTTP API (a LogQL subset)
  - the Jaeger query API
- **Storage:** Parquet files tracked by a [DuckLake](https://ducklake.select)
  catalog — local DuckDB/SQLite catalog with local disk or S3 Parquet
  (standalone), or shared Postgres catalog with S3 Parquet (split).
- **Query engine:** DuckDB embedded in-process. PromQL and LogQL are
  compiled to SQL.

![obsd architecture](docs/assets/architecture.png)

<details>
<summary>Text / Mermaid diagram</summary>

```mermaid
flowchart LR
  subgraph Collectors["Write & scrape protocols"]
    RW["Prometheus remote_write 1.0 & 2.0"]
    SCRAPE["Built-in scraper & agent (-roles scrape/agent)"]
    OTLP["OTLP gRPC :4317 / HTTP :4318"]
    LOKI["Loki push"]
  end

  subgraph Ingest["Ingest path (1..K HA ingesters)"]
    NORM["Normalize & tenant limits"]
    WAL["WAL (local / shared Valkey S2)"]
    HOT["In-memory DuckDB hot buffer"]
  end

  subgraph Lake["DuckLake storage"]
    CAT["DuckLake catalog (DuckDB / SQLite / Postgres)"]
    PARQ["Parquet files (local disk or S3)"]
  end

  VALKEY["Valkey (split: cache, late marks, HA leases/WAL)"]

  subgraph Query["Query engine & ruler (DuckDB: lake ∪ hot)"]
    PROM["Prometheus HTTP API (PromQL → SQL)"]
    LOG["Loki HTTP API (LogQL → SQL)"]
    JAE["Jaeger HTTP API (Span SQL)"]
    RULE["Ruler (-roles rule → RW 2.0 / Alertmanager)"]
  end

  RW & SCRAPE & OTLP & LOKI --> NORM
  NORM --> WAL
  NORM --> HOT
  HOT -- "1-tx flush" --> CAT & PARQ
  HOT -. "late marks & HA WAL" .-> VALKEY
  CAT & PARQ -- "pinned snapshot + Parquet" --> Query
  HOT -- "unflushed gens (local / Arrow IPC)" --> Query
  VALKEY <-. "query cache" .-> Query
  PROM & LOG & JAE --> GRAF["Grafana"]
  PROM -.-> RULE
```

</details>

## Status

| | |
|---|---|
| Release | **0.2.1**, 2026-12-22 (tag `v0.2.1`; built from source; releases after it also publish [container images](examples/README.md#prebuilt-images); previous: `v0.2.0`) |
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

- **Performance** against Prometheus, Loki and Jaeger on a 4-vCPU `c-4` VPS
  (2 CPUs / 512 MiB per container, 3 rotated passes on `v0.1.0`; methodology:
  [docs/benchmarks.md](docs/benchmarks.md)):
  - **Lowest footprint:** standalone peaks at **335 MiB** (`1.80×` less than
    the native stack's 602 MiB).
  - **Fast large-corpus queries:** LogQL count in **40 ms** (`6.3×` faster
    than Loki's 255 ms), Jaeger trace search in **59 ms** (`8.7×` faster than
    Jaeger's 513 ms), PromQL grouped rate in **3.7 ms** standalone / **10.0 ms**
    split (with results cache on).
  - **Sustained ingest:** the native stack still ingests a large corpus
    faster (`490k / 191k / 147k` vs obsd standalone `301k / 130k / 56k`, split
    `320k / 136k / 58k`).
- **0.2.0 performance & follow-ups:** see [docs/perf-0.2.0.md](docs/perf-0.2.0.md) for workstation microbenchmarks, 6-pass A/B results (`2000` logs `+11.1%`, `2000` metrics `+4.2%`, `query-2000` working set `-18.0%`), isolated trace-ingest trials, and [CHANGELOG.md](CHANGELOG.md) for the Arrow dictionary batching follow-up.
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

**Split stack (separate `ingester` and `querier`):** runs over Postgres + S3 +
Valkey (Redis-compatible) in [`examples/split`](examples/split/). Both
stateless `querier` replicas (`-roles query`) and `ingester` replicas
(`-roles ingest,compact`, using Valkey cluster leases, shared S2 WAL with
exact-once orphan takeover, and consistent-hash peer forwarding) scale
horizontally (details in [split-ha-plan](docs/split-ha-plan.md)):

```bash
cd examples/split
docker compose up -d --build --wait
../smoke.sh http://localhost:14318 http://localhost:19091
```

- **Scraping, agent, ruler & external collectors:** obsd can scrape Prometheus targets directly (`-roles scrape`, or `-roles agent` with zero DuckDB/Parquet footprint shipping Remote Write 2.0) and evaluate alerting/recording rules (`-roles rule`). See all six runnable stacks (`standalone/`, `all-in-one/`, `split/`, `split-ha/`, `agent/`, `ruler/`) and external collector configs (`clients/`) in [`examples/`](examples/README.md).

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
| **Standalone** (default) | One machine and one disk are enough. Smallest footprint (**335 MiB** peak for the whole stack in `v0.1.0` VPS benchmark) and freshest data (**22 ms**). Add `-scrape-config` and `-rule-config` for integrated scraping and alerting/recording rules ([`examples/all-in-one/`](examples/all-in-one/)). |
| **Split / Split HA** | Read or write paths need horizontal scaling (`1..N` stateless `query` nodes and `1..K` `ingest,compact` nodes via Valkey leases + shared S2 WAL + peer forwarding), or data must live in S3 over Postgres + S3 + Valkey ([`examples/split/`](examples/split/), [`examples/split-ha/`](examples/split-ha/)). |
| **Prometheus, Loki and Jaeger** | Sustained large-corpus metrics/trace ingest throughput or sub-10 ms freshness matter most. |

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
- **Native histograms come from remote write 1.0, remote write 2.0, and, as an option, OTLP.**
  - Integer, float and NHCB histograms are stored and served in `query`
    and `query_range`.
  - OTLP exponential histograms are converted to classic buckets by
    default. `OBSD_OTLP_EXP_HISTOGRAMS=native` stores them as native
    histograms, as Prometheus does.
- **The WAL is local and node-scoped unless `OBSD_WAL_BACKEND=redis` is set.** In standalone or single-ingester split mode, mount the WAL on a persistent volume. In split HA mode the shared Valkey WAL enables exact-once orphan takeover, but it is only as durable as Valkey: enable AOF (`appendfsync always`) or replicas ([environment](docs/environment.md)).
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
- **Known performance notes (`v0.1.0` VPS & `v0.2.0` workstation):**
  - Mixed dashboards during max-rate ingest have higher p95 latency than the
    native stack (`244 ms` standalone and `367 ms` split vs `101 ms` native in
    the 3-pass `v0.1.0` VPS L5 run; `151 ms` / `210 ms` vs `34 ms` in the `v0.2.0` workstation run).
  - Under the benchmark `GOMEMLIMIT=96MiB` (`v0.1.0` VPS), standalone peaks at `335 MiB`
    and split at `692 MiB` (across ingester + querier). See [docs/perf-0.2.0.md](docs/perf-0.2.0.md) for `v0.2.0` details.

## Repository layout

```
cmd/obsd                 server binary            cmd/obsgen       demo/load generator
internal/config          config + presets         internal/store   DuckDB, DuckLake, WAL, hot buffer, maintenance
internal/ingest          remote write, OTLP, Loki push conversion, limits
internal/query/promql    PromQL→SQL compiler + engine      internal/query/sqlfn   SQL macros + Go UDFs
internal/query/logql     LogQL parser, pipeline, engine    internal/query/traces  span queries
internal/api/{prom,loki,jaeger}   HTTP APIs                internal/server        wiring, roles, loops
internal/scraper         Prometheus SD + scraping   internal/agent         lightweight RW 2.0 agent
internal/ruler           alerting & recording rules internal/envvar        OBSD_* variable parsing
internal/model           label sets, series ids
tools/                   L1 helpers: link check, docs-vs-code check
taskfiles/               modular Taskfile groups (test, dev, perf, vps, security)
examples/                runnable standalone, all-in-one, split, split-ha, agent & ruler stacks; smoke test
deploy/                  compose files for the demo, e2e, compare and bench stacks; Grafana + Perses provisioning
test/                    e2e (incl. HA & RW 2.0), upstream fixtures, PromQL compliance, perf & flamegraph harness (`flamegraph.py`, `analyze.py`)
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
