# Split HA (2 ingesters + 2 queriers)

Multi-ingester HA deployment over Postgres, S3 (RustFS), and Valkey (`OBSD_WAL_BACKEND=redis`). Both ingesters run `ingest,compact` with Valkey cluster leases, shared S2-compressed WAL for orphan takeover, and consistent-hash peer forwarding.

```bash
cd examples/split-ha
docker compose up -d --build --wait
../smoke.sh http://localhost:14318 http://localhost:19091
open http://localhost:3000        # Grafana (pointing at querier-1)
docker compose down -v
```
