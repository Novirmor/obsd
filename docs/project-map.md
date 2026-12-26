# Project and interface map

An inventory of the public entry points and where their contracts live.

## Executables

| Name | Source | What |
|:---|:---|:---|
| `obsd` | `cmd/obsd` | The server. |
| `obsgen` | `cmd/obsgen` | Telemetry generator for the demo and compare stacks: OTLP, remote write, Loki push. |
| `obsbench` | `cmd/obsbench` | Head-to-head harness behind `task perf:stack`. |

`obsd` flags:
- **Flags:** `-config`, `-preset`, `-roles`, `-scrape-config`, `-rule-config`,
  `-print-config`, `-version`, `-install-extensions` and help.
- **Syntax:**
  - one or two leading dashes;
  - `-flag value` and `--flag=value` for value flags;
  - explicit booleans such as `-version=false`.

  As in Go's flag parser, parsing stops at the first positional argument or
  `--`.
- **`-print-config`** renders the merged YAML configuration. It does not
  include the runtime environment knobs listed below.

## Environment and configuration

- **Configuration overrides:** presets and six `OBS_*` overrides:
  `OBS_S3_ENDPOINT`, `OBS_S3_ACCESS_KEY`, `OBS_S3_SECRET_KEY`,
  `OBS_S3_BUCKET`, `OBS_CATALOG_TYPE` and `OBS_CATALOG_DSN`.
- **Server knobs:** `OBSD_*` environment variables for durability, ingest,
  caching, split mode, the HTTP server and profiling. The
  [environment reference](environment.md) lists every one.
- **Tooling variables:** test, deployment, Compose and benchmark scripts
  have their own variables, including `OBS_E2E_*`, `OBS_VPS_HOST`,
  `OBS_SSH_CONF`, `OBS_MODES_IMAGE` and `OBSD_CPUS`. They are not server
  aliases.

The [environment reference](environment.md) has defaults, validation and
durability details. The [configuration guide](configuration.md) covers
presets, roles and tenants.

## Tasks and data lifecycle

`task --list` is the authoritative list. Main groups:

| Purpose | Entry points |
|:---|:---|
| Build and checks | `build`, `check`, `ci`, `vet`, `lint`, `lint-py`, `complexity`, `fmt`, `deadcode` |
| Security (`taskfiles/security.yml`) | `security` (`security:all`), `security:secrets` (`gitleaks`), `security:vuln` (`govulncheck`), `security:semgrep` (Semgrep Community rules), `security:trivy`, `security:trivy-image` |
| 5-level test suite | `test:l1` (pre-commit), `test:l2` (pre-push), `test:l3` (CI), `test:l4` (dev/Docker + short report), `test:l5` (VPS + full report) |
| Local stacks (`taskfiles/dev.yml`) | `dev:up`/`dev:down`, `dev:standalone-up`/`dev:standalone-down`, `dev:split-up`/`dev:split-down`, `dev:compare-up`/`dev:compare-down`, `dev:demo-large` |
| Conformance and e2e (`taskfiles/test.yml`) | `test:e2e`, `test:e2e-split`, `test:e2e-redis`, `test:e2e-ha`, their `-secure` variants, `test:e2e-disk`, `test:helm`, `test:correctness`, `test:compliance-nh` |
| Performance (`taskfiles/perf.yml`) | `perf:micro`, `perf:micro-ab`, `perf:stack-up`/`perf:stack`/`perf:stack-down`, `perf:ab`, `perf:compare`, `perf:paired`, `perf:report`, `perf:profile*`, `perf:flame`, `perf:analyze`, `perf:diff-profile`, `perf:bench-flame`, `perf:pgo-*` |
| Remote host (`taskfiles/vps.yml`) | `vps:create`, `vps:sync`, `vps:run`, `vps:l5`, `vps:destroy` |

Which tasks delete data:
- **Keep their named volumes:** `dev:standalone-down` and `dev:split-down`.
- **Delete volumes:** `dev:compare-down` and `dev:down` delete the compare volumes;
  `perf:stack-down` and `test:e2e-down` also run `down -v`.
- **Deletes remote files:** `vps:sync` mirrors with `rsync --delete`
  outside its exclusions.
- **Deletes cloud resources:** `vps:destroy`.

Read each task before running it on data or hosts you want to keep.

## Contract checks and documentation

- **Parsing cases:** `test/fixtures/` holds `cache-options.txt` and
  `runtime-duration.txt` for runtime parsing, and `env-expansion.txt` for
  YAML environment expansion.
- **Taskfile checks:** `test/taskfile/` checks for duplicate task keys and
  benchmark task routing.
- **Conformance fixtures:** `test/upstream/testdata/` holds the Prometheus,
  Loki, Jaeger and OTLP fixtures; [SOURCES.md](../test/upstream/testdata/SOURCES.md)
  records their provenance.
- **Split mode:** the [split Redis test](split-redis-test.md) documents the
  internal hot-read contract and the split cache test.
- **Configs & deployments:** [deploy/README.md](../deploy/README.md)
  documents the split between `examples/`, `deploy/` and `test/perf/`.
- **Documentation:** the [documentation index](README.md) lists operational
  guides, design notes and dated benchmarks. The
  [naming policy](naming.md) covers compatibility and renames.
