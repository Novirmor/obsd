#!/usr/bin/env bash
# Bootstrap a dedicated Debian 12/13 host as the obsd Go benchmark box.
#
#   scp deploy/vps/bootstrap.sh deploy/vps/check-host.sh root@vps:/root/
#   ssh root@vps 'bash /root/bootstrap.sh --ssh-key "ssh-ed25519 AAAA..." --sudo-nopasswd'
#
# Then, as the new user:
#   git clone <repo> obsd && cd obsd && mise install
#
# Flags:
#   --user NAME        non-root user (default: obs)
#   --ssh-key KEY      public key appended to that user's authorized_keys
#                      (or set AUTHORIZED_KEY in the environment)
#   --ssh-port PORT    SSH port for the firewall and sshd (default: 22)
#   --no-docker        skip Docker Engine installation
#   --no-tuning        skip sysctl / CPU-frequency policy
#   --harden-ssh       keys-only SSH; refuses when no key is installed
#   --firewall         ufw default-deny input (SSH only). Docker-published ports
#                      bypass ufw by design: keep debug endpoints on 127.0.0.1
#   --sudo-nopasswd    passwordless sudo for the user (single-user bench host)
#   --dry-run          print what would run, change nothing
#
# Idempotent: re-running upgrades packages and rewrites the drop-ins.
set -euo pipefail
export LC_ALL=C

USER_NAME=obs
SSH_PORT=22
DO_DOCKER=1
DO_TUNING=1
HARDEN_SSH=0
FIREWALL=0
SUDO_NOPASSWD=0
DRY_RUN=0
SSH_KEY=${AUTHORIZED_KEY:-}

usage() {
    sed -n '2,30p' "$0" | sed 's/^# \{0,1\}//'
    exit "${1:-0}"
}

while (($#)); do
    case $1 in
    --user) USER_NAME=$2; shift 2 ;;
    --ssh-key) SSH_KEY=$2; shift 2 ;;
    --ssh-port) SSH_PORT=$2; shift 2 ;;
    --no-docker) DO_DOCKER=0; shift ;;
    --no-tuning) DO_TUNING=0; shift ;;
    --harden-ssh) HARDEN_SSH=1; shift ;;
    --firewall) FIREWALL=1; shift ;;
    --sudo-nopasswd) SUDO_NOPASSWD=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    -h | --help) usage 0 ;;
    *)
        echo "unknown flag: $1" >&2
        usage 1
        ;;
    esac
done

((EUID == 0)) || {
    echo "run as root on the VPS" >&2
    exit 1
}

run() {
    if ((DRY_RUN)); then
        printf '+'
        printf ' %q' "$@"
        printf '\n'
    else
        "$@"
    fi
}

warn() { printf 'warning: %s\n' "$*" >&2; }

# write_file PATH <<EOF ... EOF
write_file() {
    if ((DRY_RUN)); then
        cat >/dev/null
        echo "+ write $1"
    else
        install -d -m 0755 "$(dirname "$1")"
        cat >"$1"
    fi
}

# shellcheck disable=SC1091
. /etc/os-release
case "${ID:-}/${VERSION_ID:-}" in
debian/12 | debian/13 | ubuntu/24.04 | ubuntu/26.04) ;;
*) warn "tested on Debian 12/13 and Ubuntu 24.04/26.04; continuing on ${PRETTY_NAME:-unknown}" ;;
esac

echo "== packages"
run apt-get update
run apt-get install -y --no-install-recommends \
    ca-certificates curl gnupg git jq htop tmux rsync chrony sysstat python3 unzip \
    fonts-liberation fonts-dejavu-core
# Optional: perf/bpftrace need a matching kernel; fio/stress-ng vary by release.
if ! run apt-get install -y --no-install-recommends \
    fio stress-ng linux-perf bpftrace linux-cpupower ufw fail2ban unattended-upgrades; then
    warn "some benchmark packages are unavailable on this kernel/distro; install what exists manually"
fi

if ((DO_DOCKER)) && ! command -v docker >/dev/null; then
    echo "== docker"
    run install -m 0755 -d /etc/apt/keyrings
    if ((DRY_RUN)); then
        echo "+ curl https://download.docker.com/linux/debian/gpg"
    else
        curl -fsSL "https://download.docker.com/linux/${ID}/gpg" -o /etc/apt/keyrings/docker.asc
        chmod a+r /etc/apt/keyrings/docker.asc
    fi
    write_file /etc/apt/sources.list.d/docker.list <<EOF
deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/${ID} ${VERSION_CODENAME} stable
EOF
    run apt-get update
    run apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
fi
((DO_DOCKER)) && run systemctl enable --now docker

echo "== user ${USER_NAME}"
id -u "$USER_NAME" >/dev/null 2>&1 ||
    run useradd --create-home --shell /bin/bash --user-group "$USER_NAME"
for g in sudo docker; do
    if getent group "$g" >/dev/null; then
        run usermod -aG "$g" "$USER_NAME"
    fi
done
home=$(getent passwd "$USER_NAME" | cut -d: -f6) || home="" # absent in --dry-run
if [[ -n $SSH_KEY ]]; then
    run install -d -m 0700 -o "$USER_NAME" -g "$USER_NAME" "$home/.ssh"
    if ((DRY_RUN)); then
        echo "+ append the public key to $home/.ssh/authorized_keys"
    else
        printf '%s\n' "$SSH_KEY" >>"$home/.ssh/authorized_keys"
        chown "$USER_NAME:$USER_NAME" "$home/.ssh/authorized_keys"
        chmod 0600 "$home/.ssh/authorized_keys"
    fi
fi
if ((SUDO_NOPASSWD)); then
    write_file /etc/sudoers.d/90-obsd-bench <<EOF
${USER_NAME} ALL=(ALL) NOPASSWD:ALL
EOF
    run chmod 0440 /etc/sudoers.d/90-obsd-bench
fi

if ((DO_TUNING)); then
    echo "== tuning"
    write_file /etc/sysctl.d/90-obsd-bench.conf <<'EOF'
# Dedicated benchmark host: profiling needs kernel symbols and ptrace; the WAL
# group commit fsyncs every 10 ms, so keep dirty-page writeback predictable.
# Debian kernels carry CONFIG_SECURITY_PERF_EVENTS_RESTRICT, whose default 3
# means no unprivileged perf at all (mainline only defines -1..2). 1 lets the
# bench user profile its own processes including kernel frames; root ignores it.
kernel.perf_event_paranoid = 1
kernel.kptr_restrict = 0
kernel.yama.ptrace_scope = 0
vm.swappiness = 10
vm.dirty_background_ratio = 5
vm.dirty_ratio = 15
kernel.nmi_watchdog = 0
EOF
    if ((!DRY_RUN)); then
        while IFS='=' read -r k v; do
            [[ $k =~ ^kernel\.|^vm\. ]] || continue
            k=${k// /} v=${v// /}
            sysctl -w "$k=$v" >/dev/null 2>&1 ||
                warn "$k=$v is not writable on this kernel (common in VMs)"
        done </etc/sysctl.d/90-obsd-bench.conf
    fi
    write_file /usr/local/sbin/obsd-cpufreq <<'EOF'
#!/bin/sh
# Pin the CPU frequency policy for measurements. No-op where the provider does
# not expose cpufreq (most VPS kernels).
for f in /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor; do
    [ -w "$f" ] && echo performance >"$f"
done
for f in /sys/devices/system/cpu/cpu*/cpufreq/energy_performance_preference; do
    [ -w "$f" ] && echo performance >"$f"
done
exit 0
EOF
    run chmod 0755 /usr/local/sbin/obsd-cpufreq
    write_file /etc/systemd/system/obsd-cpufreq.service <<'EOF'
[Unit]
Description=obsd: pin CPU frequency policy for benchmarks
After=multi-user.target

[Service]
Type=oneshot
ExecStart=/usr/local/sbin/obsd-cpufreq

[Install]
WantedBy=multi-user.target
EOF
    run systemctl daemon-reload
    run systemctl enable --now obsd-cpufreq.service
fi

if ((HARDEN_SSH)); then
    echo "== ssh"
    keys=0
    for k in "$home/.ssh/authorized_keys" /root/.ssh/authorized_keys; do
        [[ -s $k ]] && keys=$((keys + 1))
    done
    if ((keys == 0)); then
        echo "refusing --harden-ssh: no authorized_keys for ${USER_NAME} or root (would lock you out)" >&2
        exit 1
    fi
    write_file /etc/ssh/sshd_config.d/90-obsd-bench.conf <<EOF
PasswordAuthentication no
KbdInteractiveAuthentication no
PermitRootLogin prohibit-password
EOF
    run sshd -t
    run systemctl reload ssh 2>/dev/null || run systemctl reload sshd
fi

if ((FIREWALL)); then
    echo "== firewall"
    # ufw, not hand-written nft: Docker's default backend does not support
    # users' nft rulesets (its nftables backend is experimental since 29.0).
    # Published container ports bypass ufw/INPUT by design; the protection here
    # is for host services. Debug endpoints stay on 127.0.0.1.
    if ((DRY_RUN)) || command -v ufw >/dev/null; then
        run ufw --force default deny incoming
        run ufw --force default allow outgoing
        run ufw allow "${SSH_PORT}/tcp"
        run ufw --force enable
        run ufw status verbose
    else
        warn "ufw is not installed; skipping --firewall"
    fi
fi

echo "== services"
run systemctl enable --now chrony
if [[ -f /etc/default/sysstat ]]; then
    run sed -i 's/^ENABLED=.*/ENABLED="true"/' /etc/default/sysstat
fi
run systemctl enable --now sysstat
run systemctl enable --now unattended-upgrades

# Ship the host probe next to the checkout-independent copy, so the first
# session can run it before the repo is cloned.
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
if [[ -f $script_dir/check-host.sh ]]; then
    run install -m 0755 "$script_dir/check-host.sh" /usr/local/sbin/obsd-check-host
    run /usr/local/sbin/obsd-check-host
else
    warn "check-host.sh not found next to bootstrap.sh; skipping the host fingerprint"
fi

cat <<EOF

Done. Next:
  1. ssh ${USER_NAME}@<vps>                    # log in as the bench user
  2. git clone <repo> obsd && cd obsd
  3. curl https://mise.run | sh                # mise is not in Debian
  4. mise install                              # go, task and the perf tooling
  5. bash deploy/vps/check-host.sh --fio       # characterize the machine
  6. task test:l5                              # per-run baseline, same session
EOF
