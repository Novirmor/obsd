#!/usr/bin/env bash
# Check a built obsd image the way a user runs it: it reports the release in
# internal/server.Version, carries its license files, and a standalone
# container passes examples/smoke.sh.
#
#   test/image-smoke.sh obsd:dev [--release]
#
# --release also requires the reported version to match the source exactly
# (task dev:image stamps `git describe` instead).
set -euo pipefail
cd "$(dirname "$0")/.."
image=${1:?usage: image-smoke.sh IMAGE [--release]}

want=$(sed -n 's/^var Version = "\(.*\)"$/\1/p' internal/server/server.go)
got=$(docker run --rm "$image" -version)
echo "image reports: $got"
if [ "${2:-}" = "--release" ] && [ "$got" != "obsd $want" ]; then
  echo "FAIL: want 'obsd $want'" >&2
  exit 1
fi
docker run --rm --entrypoint ls "$image" \
  /usr/share/doc/obsd/LICENSE /usr/share/doc/obsd/THIRD_PARTY_NOTICES.md

# Random loopback ports and an anonymous volume: no clash with a running stack.
id=$(docker run -d -p 127.0.0.1::9090 -p 127.0.0.1::4318 \
  -v "$PWD/examples/standalone/obsd.yaml:/etc/obsd/example.yaml:ro" -v /data \
  "$image" -config /etc/obsd/example.yaml)
trap 'docker rm -fv "$id" >/dev/null' EXIT
read_url="http://$(docker port "$id" 9090/tcp | head -1)"
otlp_url="http://$(docker port "$id" 4318/tcp | head -1)"
for _ in $(seq 60); do
  if curl -sf "$read_url/ready" >/dev/null 2>&1; then
    ./examples/smoke.sh "$otlp_url" "$read_url"
    exit 0
  fi
  sleep 1
done
echo "FAIL: obsd did not become ready:" >&2
docker logs "$id" >&2
exit 1
