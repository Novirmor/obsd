# Prometheus Alerting & Recording Ruler Plan

**Status:** Implemented (2026-12-08), branch `feat/ruler`.

## 1. Goal

Add Prometheus-compatible alerting and recording rule evaluation (`rules.Manager`) and Alertmanager dispatching (`notifier.Manager`) in two shapes:

1. **Integrated role (`-roles rule,ingest,query,compact`):** evaluates rules against the local `promql.Engine`, writes recording rule outputs and `ALERTS`/`ALERTS_FOR_STATE` directly via `ingest.Service`, dispatches alerts to Alertmanagers via full Prometheus SD, and serves `/api/v1/rules`, `/api/v1/alerts`, `/api/v1/alertmanagers`.
2. **Standalone remote role (`-roles rule`):** runs without DuckDB, DuckLake, S3 or Postgres; queries a remote PromQL endpoint (`OBSD_RULE_QUERY_URL`), buffers recording rule outputs in WAL-only `tsdb/agent.DB` and ships them via `storage/remote.Storage` (Remote Write 2.0 or 1.0), dispatches alerts to Alertmanagers, and serves `/api/v1/rules`, `/api/v1/alerts`, `/api/v1/alertmanagers`, `/-/reload` (and `SIGHUP`), `/ready`, `/-/healthy`, `/metrics`.

## 2. Configuration

- `-rule-config` / `OBSD_RULE_CONFIG`: path to a separate Prometheus-compatible YAML file (`global`, `rule_files`, `alerting.alertmanagers`, `remote_write`) so `-print-config` remains unchanged.
- `OBSD_RULE_QUERY_URL`: remote Prometheus query base URL when running standalone `-roles rule` (or overriding local query).
- `OBSD_RULE_EXTERNAL_URL`: external URL included in alert notifications (default `http://localhost:9090`).
- `OBSD_RULE_TENANT`: tenant ID used by the ruler (defaults to `auth.default_tenant`).
