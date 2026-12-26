# Helm chart

The chart in [`deploy/helm/obsd`](../deploy/helm/obsd) installs obsd on
Kubernetes 1.27 or later, in one of two modes:

| `mode` | Runs | You supply |
|---|---|---|
| `standalone` (default) | a StatefulSet with one pod and one volume | nothing |
| `split` | a StatefulSet of ingesters and a Deployment of queriers | Postgres, an S3 bucket, and Valkey for more than one ingester |

Which one to choose:
[architecture and recommended setups](architecture.md#recommended-setups).
Every setting is described in
[`values.yaml`](../deploy/helm/obsd/values.yaml).

The chart needs obsd 0.4.0 or later, because it uses the
[admin listener](configuration.md#admin-listener).

## Standalone

```bash
helm install obsd ./deploy/helm/obsd --set standalone.persistence.size=100Gi
kubectl port-forward service/obsd 9090 4318 &
examples/smoke.sh
```

The catalog, the Parquet files and the write-ahead log are on the volume. Set
`s3.*` to keep the Parquet files in a bucket instead. Decide this before the
first start: changing it later does not move data.

For scraping and rules, add the roles and mount their files:

```yaml
standalone:
  roles: [ingest, query, compact, scrape, rule]
extraEnv:
  - {name: OBSD_SCRAPE_CONFIG, value: /etc/obsd/monitoring/scrape.yml}
  - {name: OBSD_RULE_CONFIG, value: /etc/obsd/monitoring/ruler.yml}
extraVolumes:
  - {name: monitoring, configMap: {name: obsd-monitoring}}
extraVolumeMounts:
  - {name: monitoring, mountPath: /etc/obsd/monitoring}
```

`kubernetes_sd` also needs a service account that may list its targets
(`serviceAccount.name`) and `serviceAccount.automountToken: true`. The chart
creates no RBAC objects.

## Split

Credentials come from Secrets that you create:

```bash
kubectl create secret generic obsd-postgres \
  --from-literal=dsn='host=postgres dbname=ducklake user=ducklake password=...'
kubectl create secret generic obsd-s3 \
  --from-literal=access-key=... --from-literal=secret-key=...
```

```yaml
mode: split
postgres: {existingSecret: obsd-postgres}
s3:
  bucket: obsd
  endpoint: s3.example.com
  existingSecret: obsd-s3
valkey: {address: "valkey:6379"}
ingester: {replicas: 2}
querier: {replicas: 2}
```

- **More than one ingester** keeps the write-ahead log in Valkey, so another
  ingester takes over the unflushed data of a lost one. The log is only as
  durable as Valkey: run it with `appendonly yes` and `appendfsync always`.
- **Before scaling down to one ingester**, set `ingester.walBackend: redis`,
  so that the log stays in Valkey.
- **Valkey with a password and TLS:** put the password in a Secret and name it.
  With `privateCA`, the Secret also holds the CA of the server as `ca.crt`.
  Valkey asks for a client certificate as well unless it runs with
  `tls-auth-clients no`; to present one, mount it with `extraVolumes` and set
  `OBSD_REDIS_TLS_CERT_FILE` and `OBSD_REDIS_TLS_KEY_FILE` in `extraEnv`.

  ```yaml
  valkey: {address: "valkey:6379", existingSecret: obsd-valkey, tls: true, privateCA: true}
  ```

  Without them, keep Valkey on a private network.

## TLS and tokens

```bash
for class in read write admin; do openssl rand -hex 32 > $class; done
kubectl create secret generic obsd-tokens --from-file=read --from-file=write --from-file=admin
```

```yaml
tokens: {existingSecret: obsd-tokens}
tls: {existingSecret: obsd-tls, privateCA: true}
```

- **Token files** may hold several tokens and tenants; see
  [tokens](configuration.md#tokens). All three keys are needed.
- **The TLS Secret** has `tls.crt` and `tls.key`, as cert-manager writes them,
  and `ca.crt` for a private CA (`privateCA: true`). The certificate must name
  the Services that clients use. In split mode it must also name
  `*.<name>-ingester-headless.<namespace>.svc`, where queriers and ingesters
  reach the ingesters. `<name>` is the release name, with `-obsd` added when
  the release name does not contain `obsd`.
- **Changed Secrets** reach obsd without a restart once the kubelet has updated
  the files, except `ca.crt`, which is read at start.
- **Turn tokens on before going live:** in a running split cluster, traffic
  between nodes fails until all of them have restarted.

## Operating it

- **Services:** `<name>` in standalone mode; `<name>-ingester` for writes and
  `<name>-querier` for reads in split mode. The chart creates no Ingress.
- **Port 9091** of each pod has `/metrics` and the admin routes. No client
  Service exposes it, but any pod can still reach it: without tokens, restrict it
  with a NetworkPolicy.
- **Metrics:** the pods carry `prometheus.io/scrape`, `port` and `scheme`
  annotations. With tokens on, the scraper needs a read token without a tenant.
- **Dashboards:** import the [Grafana dashboards](../examples/README.md#grafana-dashboards).
- **Shutdown** gets up to 120 seconds, for open requests and the last flush.
- **Uninstalling** keeps the volumes. Delete the PersistentVolumeClaims to
  delete the data.
- **Backups** in standalone mode: set `OBSD_BACKUP_DIR` and
  `OBSD_BACKUP_INTERVAL` in `extraEnv`, best with a second volume from
  `extraVolumes`. Split mode uses the tools of Postgres and S3. See
  [backup and restore](backup.md).

## Testing the chart

`tools/checkchart.py` (L1) lints and renders it. `task test:helm` (L4) installs
both modes on a throwaway [kind](https://kind.sigs.k8s.io) cluster, split with
two ingesters, TLS and tokens. It runs `examples/smoke.sh`, kills every obsd pod,
upgrades the release, and requires the same data after each step.
