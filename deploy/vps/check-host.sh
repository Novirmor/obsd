#!/usr/bin/env bash
# Characterize a Linux host for benchmark work: virtualization, CPU, steal,
# frequency state, profiling permissions, memory, disk, and an optional 4 KiB
# fsync test (what the obsd WAL pays every 10 ms).
#
#   bash deploy/vps/check-host.sh            # ~10 s
#   bash deploy/vps/check-host.sh --fio      # plus a short fsync test (~20 s)
#   STEAL_SECONDS=30 bash deploy/vps/check-host.sh
#
# Run it on the first login and paste the output into the benchmark record.
set -euo pipefail
export LC_ALL=C # stable decimal separators in awk/sysctl output

fio_test=0
[[ ${1:-} == --fio ]] && fio_test=1
secs=${STEAL_SECONDS:-10}

hr() { printf '\n--- %s\n' "$*"; }

cpu_total() { awk '/^cpu /{s = 0; for (i = 2; i <= 9; i++) s += $i; print s}' /proc/stat; }
cpu_steal() { awk '/^cpu /{print $9}' /proc/stat; }

hr host
printf 'kernel   %s\n' "$(uname -r)"
printf 'distro   %s\n' "$(. /etc/os-release && echo "${PRETTY_NAME:-unknown}")"
printf 'virt     %s\n' "$(systemd-detect-virt 2>/dev/null || true)"
printf 'cpus     %s\n' "$(nproc)"
printf 'memory   %s\n' "$(awk '/MemTotal/{printf "%.1f GiB", $2/1048576}' /proc/meminfo)"

hr cpu
lscpu | grep -E 'Model name|Vendor ID|Hypervisor vendor|^CPU\(s\)|Thread\(s\) per core|Core\(s\) per socket|Socket\(s\)|NUMA node\(s\)|CPU max MHz|CPU min MHz' || true
for f in /sys/devices/system/cpu/cpu0/cpufreq/scaling_driver \
    /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor \
    /sys/devices/system/cpu/cpu0/cpufreq/energy_performance_preference; do
    [[ -r $f ]] && printf '%-34s %s\n' "$(basename "$f")" "$(cat "$f")"
done

hr steal
steal1=$(cpu_steal) total1=$(cpu_total)
sleep "$secs"
steal2=$(cpu_steal) total2=$(cpu_total)
awk -v s="$((steal2 - steal1))" -v t="$((total2 - total1))" -v n="$secs" 'BEGIN {
    if (t <= 0) { print "no CPU jiffies sampled"; exit }
    pct = 100 * s / t
    printf "steal    %.2f%% over %ss (%d jiffies)\n", pct, n, t
    if (pct > 1) print "WARNING  >1% steal: absolute numbers are noisy; prefer rotated A/Bs and cgroup CPU time"
}'

hr profiling
for k in kernel.perf_event_paranoid kernel.yama.ptrace_scope kernel.kptr_restrict \
    kernel.unprivileged_bpf_disabled; do
    printf '%-32s %s\n' "$k" "$(sysctl -n "$k" 2>/dev/null || echo n/a)"
done
printf '%-32s %s\n' "perf binary" "$(command -v perf || echo 'not installed (apt install linux-perf)')"

hr memory-disk
free -h
df -h / | tail -1

if ((fio_test)); then
    hr fsync
    if ! command -v fio >/dev/null; then
        echo "fio not installed (apt install fio)"
    else
        json=$(mktemp)
        if fio --name=obsd-fsync --filename="${TMPDIR:-/tmp}/.obsd-fio" \
            --size=128m --rw=write --bs=4k --ioengine=psync --fsync=1 \
            --unlink=1 --output-format=json >"$json" 2>/dev/null; then
            jq -r '"fsync 4k  \(.jobs[0].write.iops | floor) IOPS, mean \(1000 / .jobs[0].write.iops | . * 100 | round / 100) ms/fsync (what the WAL group commit pays)"' "$json" \
                || echo "could not parse fio output"
        else
            echo "fio failed"
        fi
        rm -f "$json"
    fi
fi

hr note
cat <<'EOF'
Compare only runs from the same host and session. Between hosts, calibrate
with a fixed microbenchmark (task perf:micro-ab BASE=HEAD) and report the ratio,
not the raw numbers. A VPS with >1% steal or shared vCPUs is fine for
regression A/Bs, not for publishing absolute throughput.
EOF
