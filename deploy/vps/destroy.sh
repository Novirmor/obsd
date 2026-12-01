#!/usr/bin/env bash
# Delete the bench droplet(s) by tag and stop the meter. Paranoia teardown:
# the DO cloud firewall, the per-droplet key registration in DO and the local
# key material (shredded) all go with it. The session records under .vps/
# (check-host logs, hostprobe TSVs) are kept — they are not secrets.
# Idempotent. No snapshots or volumes are created by provision.sh, and none
# are touched here; volumes survive their droplet (doctl compute volume list).
set -euo pipefail
export LC_ALL=C

NAME=${NAME:-obsd-bench}
TAG=${TAG:-obsd-bench}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
STATE="$ROOT/.vps"

die() { echo "destroy: $*" >&2; exit 1; }
command -v doctl >/dev/null || die "missing doctl"

TOKEN=${DIGITALOCEAN_TOKEN:-${DIGITALOCEAN_ACCESS_TOKEN:-}}
[[ -n $TOKEN ]] || die "export DIGITALOCEAN_TOKEN before running task vps:destroy"
export DIGITALOCEAN_ACCESS_TOKEN=$TOKEN

LIST=$(doctl compute droplet list --tag-name "$TAG" --format Name,ID --no-header || true)
if [[ -z ${LIST//[[:space:]]/} ]]; then
  echo "destroy: nothing tagged $TAG"
else
  echo "$LIST" | while read -r name id; do
    doctl compute droplet delete "$id" --force
    echo "destroy: deleted $name (#$id)"
  done
fi

log() { printf '==> %s\n' "$*"; }
log "cloud firewall ${NAME}-fw"
FW_ID=$(doctl compute firewall list --format Name,ID --no-header \
  | awk -v n="$NAME-fw" '$1 == n {print $2}')
if [[ -n $FW_ID ]]; then
  doctl compute firewall delete "$FW_ID" --force
  echo "destroy: firewall $NAME-fw (#$FW_ID) deleted"
else
  echo "destroy: no firewall named $NAME-fw"
fi

log "the per-droplet key registration in DO"
KEY_ID=$(doctl compute ssh-key list --format Name,ID --no-header \
  | awk -v n="$NAME" '$1 == n {print $2}')
if [[ -n $KEY_ID ]]; then
  doctl compute ssh-key delete "$KEY_ID" --force
  echo "destroy: DO key registration $NAME (#$KEY_ID) deleted"
else
  echo "destroy: no DO key registration for $NAME"
fi

log "local key material (shred)"
if [[ -e $STATE/ssh_key ]]; then
  shred -u "$STATE/ssh_key" 2>/dev/null || rm -f "$STATE/ssh_key"
  echo "destroy: $STATE/ssh_key shredded"
fi
rm -f "$STATE/ssh_key.pub" "$STATE/ssh.conf" "$STATE/env.sh"
: > "$STATE/known_hosts" 2>/dev/null || true
echo "destroy: done. Kept: check-host logs and hostprobe TSVs under $STATE."
