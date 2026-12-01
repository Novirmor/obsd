#!/usr/bin/env bash
# Create the DigitalOcean bench droplet and drive it to first-session state,
# paranoia mode:
#
#   * a FRESH ed25519 key is generated per droplet (.vps/ssh_key,
#     gitignored). The personal key never leaves the laptop and is never
#     registered with DO; destroy.sh shreds the per-droplet key.
#   * a DO cloud firewall allows inbound SSH (tcp/22) only from this
#     machine's public IP; ufw (keys-only, default-deny) stays behind it.
#   * the host key is pinned once by ssh-keyscan and enforced with
#     StrictHostKeyChecking=yes; IdentitiesOnly everywhere, no agent.
#   * the API token comes from DIGITALOCEAN_TOKEN (never stored in the repo).
#
#   droplet (c-4, sgp1, debian-13-x64) -> wait for SSH -> bootstrap.sh (obs user,
#   tuning, docker, keys-only, ufw) -> check-host.sh --fio -> task vps:sync
#   (rsync, no .git) -> mise install -> hostprobe TSV pulled back.
#
# Environment overrides: SIZE, REGION, IMAGE, NAME, TAG.
# Billing is hourly; task vps:destroy stops the meter.
# The manual reference behind every step is docs/vps-benchmark-host.md.
set -euo pipefail
export LC_ALL=C

SIZE=${SIZE:-c-4}              # CPU-Optimized: dedicated vCPU, NVMe (sgp1/sfo2/blr1; or SIZE=s-4vcpu-8gb REGION=fra1)
REGION=${REGION:-sgp1}         # Singapore (c-4 available)
IMAGE=${IMAGE:-debian-13-x64}  # Debian 13 (trixie)
NAME=${NAME:-obsd-bench}
TAG=${TAG:-obsd-bench}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
STATE="$ROOT/.vps"             # gitignored; the session record lives here
KEY="$STATE/ssh_key"           # fresh per droplet; shredded by destroy.sh

log() { printf '\n==> %s\n' "$*"; }
die() { echo "provision: $*" >&2; exit 1; }
for c in doctl task ssh ssh-keygen ssh-keyscan rsync curl; do
  command -v "$c" >/dev/null || die "missing $c"
done

TOKEN=${DIGITALOCEAN_TOKEN:-${DIGITALOCEAN_ACCESS_TOKEN:-}}
[[ -n $TOKEN ]] || die "export DIGITALOCEAN_TOKEN before running task vps:create"
export DIGITALOCEAN_ACCESS_TOKEN=$TOKEN

[[ -e $KEY ]] && die "$KEY already exists — a session is live; task vps:destroy first"
mkdir -p "$STATE"

# After the droplet exists, any failure destroys it: no orphan billing.
DONE=
HAVE_DROPLET=
cleanup() {
  [[ -n $DONE ]] && return 0
  if [[ -n $HAVE_DROPLET ]]; then
    echo "provision: failed after the droplet was created — destroying it to stop the meter" >&2
    bash "$ROOT/deploy/vps/destroy.sh" >&2 || true
  fi
}
trap cleanup EXIT

log "pre-flight: token, name collision"
doctl account get >/dev/null || die "DO rejected the token"
if doctl compute droplet get "$NAME" >/dev/null 2>&1; then
  die "$NAME already exists — task vps:destroy first, or NAME=... for another name"
fi

log "fresh per-droplet SSH key (ed25519, 100 KDF rounds)"
ssh-keygen -q -t ed25519 -a 100 -N '' -C "$NAME $(date +%F)" -f "$KEY"
KEY_FP=$(ssh-keygen -E md5 -lf "$KEY.pub" | awk '{print $2}' | sed 's/^MD5://')

log "register the fresh key with DO (replaces a leftover registration of the same name)"
OLD_FP=$(doctl compute ssh-key list --format Name,ID --no-header \
  | awk -v n="$NAME" '$1 == n {print $2}')
[[ -z $OLD_FP ]] || doctl compute ssh-key delete "$OLD_FP" --force >/dev/null
doctl compute ssh-key import "$NAME" --public-key-file "$KEY.pub" >/dev/null

log "create droplet $NAME ($SIZE, $REGION, $IMAGE)"
doctl compute droplet create "$NAME" \
  --size "$SIZE" --image "$IMAGE" --region "$REGION" \
  --ssh-keys "$KEY_FP" --tag-names "$TAG" --wait >/dev/null
HAVE_DROPLET=1
ID=$(doctl compute droplet get "$NAME" --format ID --no-header)
IP=$(doctl compute droplet get "$NAME" --format PublicIPv4 --no-header)
[[ -n $IP ]] || die "no public IPv4; inspect: doctl compute droplet get $NAME"
mkdir -p "$STATE"

log "cloud firewall: SSH (tcp/22) only from this machine's public IP"
MYIP=$(curl -fsS4 --max-time 15 https://api.ipify.org 2>/dev/null || true)
if [[ -n $MYIP ]]; then
  OLD_FW=$(doctl compute firewall list --format Name,ID --no-header \
    | awk -v n="$NAME-fw" '$1 == n {print $2}')
  [[ -z $OLD_FW ]] || doctl compute firewall delete "$OLD_FW" --force >/dev/null
  doctl compute firewall create \
    --name "$NAME-fw" \
    --droplet-ids "$ID" \
    --inbound-rules "protocol:tcp,ports:22,address:$MYIP" \
    --outbound-rules "protocol:tcp,ports:1-65535,address:0.0.0.0/0" >/dev/null
  FW_ID=$(doctl compute firewall list --format Name,ID --no-header \
    | awk -v n="$NAME-fw" '$1 == n {print $2}')
  [[ -n $FW_ID ]] || die "created firewall $NAME-fw not found"
  doctl compute firewall add-rules "$FW_ID" \
    --outbound-rules "protocol:udp,ports:1-65535,address:0.0.0.0/0" >/dev/null
  echo "    tcp/22 restricted to $MYIP (dynamic IP? task vps:destroy && task vps:create)"
else
  echo "    cannot determine this machine's public IP; cloud firewall SKIPPED (ufw only)" >&2
fi

SOPTS=(-o IdentitiesOnly=yes -i "$KEY"
       -o "UserKnownHostsFile=$STATE/known_hosts" -o StrictHostKeyChecking=yes
       -o ConnectTimeout=10)

log "pin the host key once (ssh-keyscan), then wait for SSH (root, fresh key)"
ok=
for _ in $(seq 1 36); do
  if [[ ! -s $STATE/known_hosts ]]; then
    ssh-keyscan -T 10 -t ed25519 "$IP" > "$STATE/known_hosts" 2>/dev/null || true
  fi
  [[ -s $STATE/known_hosts ]] || { sleep 5; continue; }
  if ssh "${SOPTS[@]}" -o BatchMode=yes root@"$IP" true 2>/dev/null; then ok=1; break; fi
  sleep 5
done
[[ -n $ok ]] || die "SSH never answered on $IP"

log "upload and run the bootstrap (obs user, tuning, docker, keys-only, ufw)"
scp -q "${SOPTS[@]}" "$ROOT/deploy/vps/bootstrap.sh" "$ROOT/deploy/vps/check-host.sh" root@"$IP":/root/
# shellcheck disable=SC2029  # the $(cat) must expand on THIS side, into the remote env
ssh "${SOPTS[@]}" root@"$IP" "AUTHORIZED_KEY='$(cat "$KEY.pub")' \
  bash /root/bootstrap.sh --sudo-nopasswd --harden-ssh --firewall"

log "host fingerprint (check-host.sh --fio)"
ssh "${SOPTS[@]}" obs@"$IP" 'sudo bash /root/check-host.sh --fio' \
  | tee "$STATE/check-host-$(date +%Y%m%d).log"

log "write the ssh config include, then rsync the tree (task vps:sync: no .git, bench/, data/)"
cat > "$STATE/ssh.conf" <<EOF
# Generated by deploy/vps/provision.sh on $(date +%F). Per-droplet identity:
# IdentitiesOnly + a session known_hosts; -F replaces the user's ssh_config.
Host obsd-bench $IP
  HostName $IP
  User obs
  IdentityFile $KEY
  IdentitiesOnly yes
  UserKnownHostsFile $STATE/known_hosts
  StrictHostKeyChecking yes
  ConnectTimeout 10
EOF
cat > "$STATE/env.sh" <<EOF
# Source me; the bench host created $(date +%F).
export OBS_VPS_HOST=obs@$IP
export OBS_SSH_CONF=$STATE/ssh.conf
EOF
OBS_VPS_HOST=obs@"$IP" OBS_SSH_CONF="$STATE/ssh.conf" task vps:sync

log "mise on the host (Go 1.27.4, task, the perf tooling; a few minutes)"
ssh "${SOPTS[@]}" obs@"$IP" 'curl -sSfL https://mise.run | sh'
# shellcheck disable=SC2088  # the tilde expands on the remote side
ssh "${SOPTS[@]}" -o ServerAliveInterval=15 obs@"$IP" 'cd obsd && PATH="$HOME/.local/bin:$PATH" mise trust && PATH="$HOME/.local/bin:$PATH" mise install'

log "session fingerprint (hostprobe.py, 10 s)"
ssh "${SOPTS[@]}" obs@"$IP" 'cd obsd \
  && (command -v python3 >/dev/null \
      || (sudo apt-get update -qq && sudo apt-get install -y -qq python3)) \
  && python3 test/perf/hostprobe.py --seconds 10' \
  | tee "$STATE/hostprobe-$(date +%Y%m%d-%H%M).tsv"

log "done — checklist (docs/vps-benchmark-host.md §8) items 1-4 are covered"
echo "    droplet  : $NAME (#$ID, $SIZE, $REGION) at $IP"
echo "    ssh      : ssh -F .vps/ssh.conf obsd-bench   (fresh key $KEY)"
echo "    drive it : source .vps/env.sh && task vps:run -- test:l5"
echo "    profiling: tunnels per docs/vps-benchmark-host.md §4 (6060/2345 stay loopback)"
echo "    stop     : task vps:destroy   (billing is hourly; key + firewall go too)"
DONE=1
