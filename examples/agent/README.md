# Agent mode example

Runs a lightweight `obsd -roles agent` container alongside a standalone `obsd`
backend. The agent uses Prometheus `tsdb/agent` WAL + `remote.Storage` (no
DuckDB or Parquet) to scrape targets from [prometheus.yml](prometheus.yml) and
ship them via **Prometheus Remote Write 2.0**.

## Quickstart

```bash
docker compose up -d --build --wait
```

Inspect active scrape targets on the agent (`:9091`):

```bash
curl -s http://localhost:9091/api/v1/targets | jq .
```

Hot-reload [prometheus.yml](prometheus.yml) without restarting:

```bash
curl -X POST http://localhost:9091/-/reload
```

Query scraped metrics in `obsd` (`:9090`):

```bash
curl -s 'http://localhost:9090/api/v1/query?query=obsd_build_info' | jq .
```

Tear down:

```bash
docker compose down -v
```
