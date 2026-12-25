# Documentation

Start with the [project README](../README.md). It covers the quick start,
the status, how to choose a setup and the limitations.

## Using obsd

- [Architecture and recommended setups](architecture.md): data flow,
  storage, standalone vs split, durability, and which setup to pick based
  on measurements.
- [Examples](../examples/README.md): runnable standalone and split stacks,
  client configurations and a smoke test.
- [Configuration and operations](configuration.md): config file, presets,
  roles, tenants, limits, operations endpoints.
- [Helm chart](helm.md): standalone and split on Kubernetes, with TLS and
  tokens.
- [Backup and restore](backup.md): online backups of a standalone lake, and
  the procedure for Postgres and S3.
- [Environment variables](environment.md): runtime knobs, the secret and
  endpoint overrides, benchmark switches.
- [Query languages and protocols](query-languages.md): PromQL → SQL, the
  LogQL subset, the Jaeger API, OTLP and remote-write mapping.

## Developing obsd

- [Roadmap](roadmap.md): direction, priorities and the planned stages.
- [0.5.0 plan](v0.5.0-plan.md): code checks, reliable alerts, logs in Grafana.
- [0.4.0 plan](v0.4.0-plan.md): span metrics, access control and Helm.
- [Split multi-ingester and HA plan](split-ha-plan.md): Valkey shared WAL,
  exact-once orphan takeover, consistent-hash peer forwarding and querier
  wait-and-retry design.
- [Agent mode, scraper and Remote Write 2.0 plan](agent-scraper-rw2-plan.md):
  Prometheus Remote Write 2.0 receiver/sender, exporter scraping with full SD,
  and lightweight `-roles agent` mode.
- [Ruler plan](ruler-plan.md): Prometheus alerting and recording rule evaluation
  (`-roles rule`), Alertmanager dispatching, and Remote Write 2.0 output.
- [Architectural notes](architecture-notes.md): the load-bearing bets
  (DuckLake, the shared engine, the two query engines), the open
  questions to decide consciously, and what to protect as contracts.
- [AGENTS.md](../AGENTS.md): how coding agents (and people) work in this
  repository: building and testing, contracts, performance and
  documentation rules, and which agent skill to read when.
- [Agent skills](../.agents/skills/): step-by-step workflows (verify a
  change, run L4, A/B, sync docs, L5, merge a round) and the rules of the
  store, the query engines and the API contract. People can follow them as
  checklists.
- [Contributing](../CONTRIBUTING.md): setup, hooks, test layers,
  conventions.
- [AI assistance](ai-assistance.md): how AI agents took part in the
  development, what every change had to survive, and why the public git
  history looks the way it does.
- [Testing and benchmarks](testing.md): correctness suites, conformance,
  the compare stack, the performance tools and the test layers.
- [Project and interface map](project-map.md): binaries, flags,
  environment, task groups and data lifecycle.
- [Naming and compatibility](naming.md): conventions for new interfaces.
- [Split Redis test](split-redis-test.md): split-mode hot reads, Redis
  cache invalidation and the internal hot-read contract.
- [Go performance tooling](go-perf-tooling.md): profiling, benchstat, PGO.
- [Performance guidance](performance-guidance.md) and
  [lessons learned](lessons-learned.md).
- [VPS benchmark host](vps-benchmark-host.md): disposable DigitalOcean
  droplets; host lifecycle in [deploy/vps](../deploy/vps/README.md).
- [Benchmark methodology](benchmarks.md).
- [Performance round plan](perf-round-plan.md): CPU budget, steps, targets and
  stop rules.
- [0.4.0 performance measurements](perf-0.4.0.md): read transactions, hot
  buffer size and compression under a fixed ingest rate.
- [0.3.0 performance measurements](perf-0.3.0.md): log label queries, 0.2.1
  against 0.2.0, and where mixed-dashboard latency comes from.
- [0.2.0 performance measurements](perf-0.2.0.md): the numbers behind the
  0.2.0 release notes, regressions included.

The private development history, outside this repository, holds the
dated benchmark sessions and results, the research notes and the removed
Rust port.
