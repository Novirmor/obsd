# Ruler mode example

Runs a standalone `obsd -roles rule` container alongside a standalone `obsd`
backend and Alertmanager. The ruler queries `obsd:9090`, evaluates recording and
alerting rules from [rules.yml](rules.yml), [log-rules.yml](log-rules.yml)
([alerts on log lines](../../docs/configuration.md#alerts-on-logs)) and [span-rules.yml](span-rules.yml)
(error share and p95 per service, from [span metrics](../../docs/configuration.md#span-metrics)), ships recording rule series via
**Prometheus Remote Write 2.0**, and dispatches alerts to Alertmanager.

## Quickstart

```bash
docker compose up -d --build --wait
```

Inspect active rule groups and alerts on the ruler (`:9092`):

```bash
curl -s http://localhost:9092/api/v1/rules | jq .
curl -s http://localhost:9092/api/v1/alerts | jq .
curl -s http://localhost:9092/api/v1/alertmanagers | jq .
```

Hot-reload [ruler.yml](ruler.yml) and [rules.yml](rules.yml) without restarting:

```bash
curl -X POST http://localhost:9092/-/reload
```

Tear down:

```bash
docker compose down -v
```
