# All-in-one (`ingest,query,compact,scrape,rule`)

Runs a single `obsd` process with all roles enabled: ingest (Prometheus Remote Write 1.0/2.0, OTLP, Loki push), query (PromQL, LogQL, Jaeger), compaction, built-in Prometheus scraping (`scrape.yml`), and integrated alerting/recording rules (`ruler.yml` + `rules.yml`) alongside Alertmanager and Grafana.

```bash
cd examples/all-in-one
docker compose up -d --build --wait
../smoke.sh
curl -sf http://localhost:9090/api/v1/targets
curl -sf http://localhost:9090/api/v1/rules
open http://localhost:3000        # Grafana
open http://localhost:9093        # Alertmanager
docker compose down -v
```
