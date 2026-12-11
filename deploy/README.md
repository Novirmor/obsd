# Deployments and configurations

Configuration files in this repository are split by audience:

| Directory | Audience | What lives there |
|---|---|---|
| [`examples/`](../examples/README.md) | End users | Self-contained `standalone/`, `all-in-one/`, `split/`, `split-ha/`, `agent/`, and `ruler/` Docker Compose stacks, Grafana provisioning, `smoke.sh`, and collector configs (`prometheus.yml`, `alloy.alloy`, `otel-collector.yaml`). |
| [`deploy/`](.) | Developers & compare stack | Compose definitions (`compose/docker-compose*.yml`), dev/compare configs (`config/`), Grafana/Perses/Loki/Prometheus configs, and disposable VPS tooling (`vps/`). |
| `test/perf/` | Benchmark harness | Container limits and benchmark-only configs (`standalone-bench.yaml`, `split-bench.yaml`, `profiling*.yml`, `reference-limits.yml`). |

See [docs/configuration.md](../docs/configuration.md) for config keys and presets, and [docs/environment.md](../docs/environment.md) for `OBSD_*` runtime variables.
