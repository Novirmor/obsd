# Roadmap

> **Status, 2026-11-30:** agreed with the maintainer. R1 (the local
> quality gate), R2 (the native-histograms round) and R3 (the
> performance track) are done; released as **0.1.0** (tag `v0.1.0`;
> built locally from source, no prebuilt container image yet). The
> project is experimental. The next stage is R4, when the team needs one
> of its features.

## R3 (done, November 2026)

Ten measured rounds closed much of the ingest gap to the native stack
while keeping the query advantage: spans +39% with the span ACK p95
−21%/−39%, logs at 150k lines/s with the logs ACK p95 −60%, metrics
+6–7%, dashboards during ingest −13% standalone, the rotation critical
section down 78% of its mutex delay, and a query gate with cancellation
for every read API. PGO was measured and does not pay. Every claim came
from a balanced A/B through the repository's harness; the
session-by-session reports are part of the development history, not this
repository.

Open flags carried into R4: occasional split-dashboard spikes (350–657 ms
p95 in 3 of 6 passes of the final confirmation, unexplained, needs a
dedicated A/B); the standalone peak under the benchmark stress knobs
(336→358 MiB at `GOMEMLIMIT=96MiB`); a 0.1.0-vs-natives scoreboard in
one session, deferred until the team asks for it.

## Direction

- **Users:** the repository is public as of 2026-11-30. The project is
  **experimental** (0.x): the documented contracts may change between
  minor versions, and there is no support commitment. No multi-tenant
  SaaS, no high availability for now.
- **Priority: performance.** Close the gap to native Prometheus, Loki and
  Jaeger on large-corpus ingest and on dashboards during ingest. obsd
  already beats them on large-corpus queries.
- **Lightweight GitHub CI.** `.github/workflows/ci.yml` runs L1, L2 and
  L3 as three parallel jobs via `mise` and `task`. Still no
  GHCR or prebuilt public images: the full Docker e2e and conformance
  suites run locally through `task ci`.

### R4. Features for the team (when needed)

- Remote write 2.0.
- Alerting and recording rules. Until then keep Prometheus or a ruler next
  to obsd.
- Authentication: a reverse proxy in front of obsd is enough for a small
  team.
- Future performance and operational candidates when their pain is felt:
  logs stream catalog, span metrics and trace alerting, backup on pinned
  snapshots. Query guardrails, `Retry-After` and WAL gauges already
  shipped with R3.

#### Not planned

High availability of the ingester, Kubernetes manifests or Helm, public
images and releases. Revisit if the team or the deployment grows.
