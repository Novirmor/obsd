# Split HA (2 ingesters + 2 queriers)

Multi-ingester HA deployment over Postgres, S3 (RustFS), and Valkey (`OBSD_WAL_BACKEND=redis`). Both ingesters run `ingest,compact` with Valkey cluster leases, shared S2-compressed WAL for orphan takeover, and consistent-hash peer forwarding.

The shared WAL is only as durable as Valkey, so this stack runs Valkey with
AOF (`appendfsync always`) on the `valkey-data` volume. In production, use the
same or a primary with replicas and `OBSD_WAL_REDIS_WAIT_REPLICAS`.
OTLP is published on `ingester-1` only, and Grafana reads from `querier-1`.

```bash
cd examples/split-ha
docker compose up -d --build --wait
../smoke.sh http://localhost:14318 http://localhost:19091
open http://localhost:3000        # Grafana (pointing at querier-1)
docker compose down -v
```
