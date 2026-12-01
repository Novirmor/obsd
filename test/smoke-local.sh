#!/usr/bin/env bash
# Start ./bin/obsd on fixed local ports with a throwaway store, run
# examples/smoke.sh against it, and stop it again, also on failure.
# Run through bash (task test:smoke): Task's built-in shell has no real $!
# or kill, so a background obsd would outlive the task.
set -euo pipefail

tmp=$(mktemp -d)
pid=""
cleanup() {
  if [ -n "$pid" ]; then
    kill "$pid" 2>/dev/null || true
    for _ in $(seq 20); do
      kill -0 "$pid" 2>/dev/null || break
      sleep 0.25
    done
    kill -9 "$pid" 2>/dev/null || true
  fi
  rm -rf "$tmp"
}
trap cleanup EXIT

for port in 19090 14317 14318; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
    echo "port $port is in use; stop the process holding it first" >&2
    exit 1
  fi
done

cat >"$tmp/obsd.yaml" <<YAML
preset: small
server:
  http_listen: "127.0.0.1:19090"
  otlp_grpc_listen: "127.0.0.1:14317"
  otlp_http_listen: "127.0.0.1:14318"
storage:
  catalog: {type: duckdb, dsn: "$tmp/catalog.ducklake"}
  local_data_path: "$tmp/parquet"
query:
  duckdb: {threads: 2, memory_limit: 512MB, temp_directory: "$tmp/spill"}
YAML

./bin/obsd -config "$tmp/obsd.yaml" >"$tmp/obsd.log" 2>&1 &
pid=$!
for _ in $(seq 30); do
  if curl -sf http://127.0.0.1:19090/ready >/dev/null 2>&1; then
    ./examples/smoke.sh http://127.0.0.1:14318 http://127.0.0.1:19090
    exit 0
  fi
  kill -0 "$pid" 2>/dev/null || break
  sleep 1
done
echo "obsd failed to become ready:" >&2
cat "$tmp/obsd.log" >&2
exit 1
