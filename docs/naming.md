# Naming and compatibility

These conventions apply to new work; they do not silently rename existing
interfaces. The repository and server binary are **obsd**. The Go module is
`github.com/novirmor/obsd`. `obsgen` is the telemetry generator.

## Configuration and environment

- Use `OBSD_` for new server runtime variables.
- Existing configuration overrides use `OBS_S3_ENDPOINT`, `OBS_S3_ACCESS_KEY`,
  `OBS_S3_SECRET_KEY`, `OBS_S3_BUCKET`, `OBS_CATALOG_TYPE` and
  `OBS_CATALOG_DSN`. Keep accepting these names; there are currently no
  `OBSD_` aliases for them.
- Existing test, benchmark and deployment variables use both prefixes. Do
  not infer their names from the runtime convention. See
  [environment variables](environment.md), the relevant task and its script.
- A public rename needs a documented migration and compatibility period,
  explicit precedence when both names are set, and tests. Do not repurpose
  an existing name.

YAML configuration, presets, `-print-config` output, the lake schema and
label identity (the series id is the xxhash64 of the sorted labels) are a
contract with existing deployments and their data. Change them only with a
migration.

## Tasks, files and documentation

- Prefer descriptive task names grouped under `test:`, `dev:`, `perf:`, and `vps:`.
- `task perf:micro` runs Go microbenchmarks; `task perf:stack` runs the
  head-to-head stack benchmark after `task perf:stack-up`.
- Operational references describe current behavior; dated benchmark reports
  describe the builds and conditions recorded in the report, not necessarily
  the current tree. Keep raw results with their reports.
- Use the [documentation index](README.md) as the entry point. Keep research
  notes and historical results rather than removing them as part of a rename.

## Formatting

- Go uses `gofmt`; `task fmt` writes to all Go files, so use
  `gofmt -w path/to/file.go` for a scoped change.
- Format new files and edited code, but avoid reformatting unrelated files
  or overwriting other work.
