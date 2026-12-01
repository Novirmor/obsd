# Split-mode Redis cache and hot-read test

`task test:e2e-redis` builds the image from the current tree and starts a
fresh, randomly named Compose project with:
- an ingester (`-roles ingest`)
- a querier (`-roles query`, `OBSD_INGESTER_URLS`)
- a real Valkey (Redis-compatible), a Postgres catalog and RustFS

Only the two HTTP ports are published, on loopback, on dynamically assigned
ports. The flush interval is one hour, so every query reads acknowledged but
unflushed data through the querier's hot reads.

## What it checks

| Test | What |
|---|---|
| `TestSplitRedisCache` | A range query runs until the querier's cache-hit counter rises. A late sample is then written into the cached range, and the next query must return it (`9`, not the cached `1`). |
| `TestSplitJaegerDefaultWindow` | The Jaeger search window defaults to 24 hours, not 1 hour and not unbounded. |
| `TestSplitQueryRangeMethods` | `query_range` as GET and as form POST; the form query takes precedence. |
| `TestSplitPromReadMethods` | The auxiliary Prometheus endpoints (exemplars, rules, alerts, targets, status) answer GET and POST alike. |
| `TestSplitLokiFormMethods`, `TestSplitLokiMetadataForm`, `TestSplitLokiDrilldownLimits` | Loki query, metadata and drilldown endpoints in GET and form-POST form, and their limits. |

The harness deletes its Compose project, volumes and uniquely tagged image
on exit. It needs Docker Compose, Go and enough disk for one image build. It
never uses VPS credentials or existing project volumes.

`task test:e2e-split` covers the three-role topology: ingest, query and compact
over Postgres and S3. It also checks hot reads (`OBS_E2E_HOT_READS`) and
the Valkey (Redis-compatible) late-write path (`OBS_E2E_REDIS_CACHE`).

## Internal hot-read contract

- **Request:** `POST /internal/v1/hot` is an internal endpoint of the
  ingest role. A querier sends:
  - `table` and its pinned lake `version` as query parameters;
  - optionally `from`, a nanosecond timestamp;
  - a structured JSON filter in the request body, so the ingester returns
    only the rows the query needs.
- **Response:** the hot generations not contained in that version, as
  `application/vnd.apache.arrow.stream`.
  - `X-Obsd-Rows: 0` means an empty response.
  - `409` means hot generations the querier needs were already dropped. The
    querier retries on a newer snapshot.

Deploy ingesters and queriers of the same version together. Mixed-version
rollouts are not tested.

## Scope and limitations

- **Real Redis:** the test uses a real Redis, not the unit-test fake. It
  checks the configured 5-minute lateness bound, not every possible bound
  or a mismatched configuration.
- **Not covered:**
  - Redis partitions or eviction under memory pressure
  - multiple ingesters or queriers
  - security, crash durability or performance
- **Failures:** a build or startup failure is not a pass. Inspect the task
  output and rerun.

This suite runs Go against itself in both role assignments (ingester
and querier swapped), which catches contract bugs that do not depend on
which side holds them.
