# syntax=docker/dockerfile:1
FROM golang:1.27-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
# VERSION empty: keep the release in internal/server.Version (examples and
# compose stacks build without it).
ARG VERSION=
# PGO: the default `auto` picks up cmd/obsd/default.pgo when it exists.
# `task pgo-ab` builds the A/B pair with --build-arg PGO=off / default.
ARG PGO=auto
# DEBUGINFO=1 keeps the symbol table and DWARF, so perf/Parca can resolve
# DuckDB's C++ frames and `pprof -list`/`-disasm` work (`task image-debug`).
ARG DEBUGINFO=0
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    LDFLAGS="-s -w"; \
    if [ "${DEBUGINFO}" = "1" ]; then LDFLAGS=""; fi; \
    if [ -n "${VERSION}" ]; then \
        LDFLAGS="${LDFLAGS} -X github.com/novirmor/obsd/internal/server.Version=${VERSION}"; \
    fi; \
    CGO_ENABLED=1 go build -tags duckdb_arrow -pgo=${PGO} -ldflags "${LDFLAGS}" -o /out/obsd ./cmd/obsd && \
    go build -ldflags "-s -w" -o /out/obsgen ./cmd/obsgen
# Bake DuckDB extensions into the image (no runtime downloads).
RUN /out/obsd -install-extensions /out/duckdb_extensions

FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
LABEL org.opencontainers.image.title="obsd" \
      org.opencontainers.image.description="Metrics, logs and traces in one store, with the Prometheus, Loki and Jaeger APIs" \
      org.opencontainers.image.source="https://github.com/Novirmor/obsd" \
      org.opencontainers.image.licenses="Apache-2.0"
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && apt-get clean && rm -rf /var/lib/apt/lists/* \
    && useradd -r -u 10001 -m obsd && mkdir -p /data && chown obsd /data
COPY --from=build /out/obsd /out/obsgen /usr/local/bin/
COPY --from=build --chown=obsd /out/duckdb_extensions /opt/duckdb_extensions
COPY deploy/config/ /etc/obsd/
COPY LICENSE THIRD_PARTY_NOTICES.md /usr/share/doc/obsd/
USER obsd
WORKDIR /data
EXPOSE 9090 4317 4318
# nosemgrep: prefer-json-notation -- the fallback needs a shell
HEALTHCHECK --interval=10s --timeout=3s CMD curl -sf http://localhost:9090/ready || curl -skf https://localhost:9090/ready || exit 1
ENTRYPOINT ["/usr/local/bin/obsd"]
CMD ["-config", "/etc/obsd/compose.yaml"]
