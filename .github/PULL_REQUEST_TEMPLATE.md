## Summary

<!-- What changed and why -->

## Verification

- [ ] `task test:l1` (gofumpt, vet, lint + complexity, ruff/ty, docs/links, 600-line guard)
- [ ] `task test:l2` (unit + integration + Python tests, deadcode, security scanners)
- [ ] `task test:l3` (build + standalone smoke test)
- [ ] `task test:l4` (Docker E2E, PromQL/upstream compliance, fuzzing — if touching store, ingest, query, or server)

## Contracts & Docs

- [ ] Lake schema (`internal/store/schema.go`), WAL layout (`walVersion`), and `-print-config` remain backwards-compatible
- [ ] New `OBSD_*` knobs are documented in `docs/environment.md`
