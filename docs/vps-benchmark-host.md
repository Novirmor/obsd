# Dedicated VPS as the Go benchmark host

Status: automated, 2026-11-23. `task vps:create` brings a fresh DigitalOcean
droplet to the first-session state and `task vps:destroy` stops the hourly
meter (section 0). The sections below remain the reference behind it and the
debugging path when the automation stops being enough. Tooling details are
in [go-perf-tooling.md](go-perf-tooling.md).

The laptop is a shared host with ±30% run-to-run variance. A quiet VPS does not
remove that variance by itself (shared vCPUs, steal time, frequency scaling and
network storage introduce their own), but it makes sessions repeatable and lets
one run go on for hours without stealing the desktop. Rule of thumb: **laptop
for iteration, VPS for scoreboards and long profiles**, and never compare raw
numbers across the two.

## 0. Automated provisioning (DigitalOcean)

```bash
# once: the DO token (cloud.digitalocean.com -> API -> Generate New Token,
# read+write), exported in your environment:
export DIGITALOCEAN_TOKEN=...

task vps:create          # c-4, sgp1, debian-13-x64
source .vps/env.sh       # OBS_VPS_HOST=obs@<ip>; host records land in .vps/
task vps:destroy         # deletes by the obsd-bench tag; the meter stops
```

`deploy/vps/provision.sh` creates the droplet and drives the first day,
paranoia mode: a **fresh ed25519 key is generated per droplet**
(`.vps/ssh_key`, gitignored, shredded by `task vps:destroy`), and the
personal key never leaves the laptop; a DO **cloud firewall** allows
tcp/22 only from the creating machine's public IP (dynamic IP: recreate
the droplet); the host key is pinned once by ssh-keyscan and enforced with
`StrictHostKeyChecking=yes`, `IdentitiesOnly` everywhere. Then:
`bootstrap.sh` (`--sudo-nopasswd --harden-ssh --firewall`),
`check-host.sh --fio`, `task vps:sync` (no `.git`), mise with the pinned
toolchain and a hostprobe TSV. Defaults `SIZE=c-4 REGION=sgp1
IMAGE=debian-13-x64 NAME=TAG=obsd-bench`; each is an environment override.
The token is not stored in the repository: export `DIGITALOCEAN_TOKEN`.

Every later ssh/rsync goes through the generated config:
`source .vps/env.sh` sets `OBS_VPS_HOST` and `OBS_SSH_CONF`
(`ssh -F .vps/ssh.conf obsd-bench`), which `task vps:sync`/`vps:run`
pick up automatically.

## 1. Pick the machine

| Need | Why | Check |
|---|---|---|
| KVM (not LXC/OpenVZ/container) | full kernel, `perf`, eBPF, cgroup v2, custom sysctls | `systemd-detect-virt` → `kvm`/`none`; container VPS reports `lxc`/`openvz` and cannot profile the kernel |
| cgroup v2 | the harness reads `memory.current`/`cpu.stat` of containers | `stat -fc %T /sys/fs/cgroup` → `cgroup2fs` |
| Kernel 6.x/7.x | current `perf`/eBPF tooling and cgroup v2 | `uname -r` |
| 2–4 dedicated vCPU (or 4–8 shared) | the scoreboard profile is 2 CPU / 512 MiB; references run alongside | plan page; `lscpu`; steal test below |
| 8–16 GB RAM | standalone + references + page cache; split adds Postgres and RustFS | `free -h` |
| Local NVMe | WAL fsync cost (0.7–0.9 ms on the laptop's SSD); see [sync modes](environment.md#durability-and-ingest) | `check-host.sh --fio` |
| x86-64 or arm64 | DuckDB ships prebuilt `linux-amd64` and `linux-arm64` libs; cgo is glibc-based | `uname -m` |

Shared vs dedicated vCPU (Hetzner as the reference, November 2026): CX (shared,
Intel/AMD), CPX (shared AMD), CAX (shared Ampere ARM), CCX (dedicated AMD).
Hetzner's June 2026 price adjustment hit CCX/CPX hardest (reported 2.1–2.7× for
CCX, 2.4–2.75× for CPX; CX/CAX 1.3–1.4×); verify the current price list. The
CPU generation differs per plan (community reports put CPX on EPYC Genoa/Zen 4
and CCX on Milan/Zen 3), so per-core speed can favour the *shared* plan; that is
another reason not to compare raw ns/op across plans.

ARM is viable (the Go modules carry `linux-arm64` DuckDB libraries) but it is a
separate baseline: every number, every PGO profile and every image is
architecture-specific.

## 2. First hour

What `task vps:create` automates; kept as the manual reference:

```bash
scp deploy/vps/bootstrap.sh deploy/vps/check-host.sh root@<vps>:/root/
ssh root@<vps> 'bash /root/bootstrap.sh \
    --ssh-key "ssh-ed25519 AAAA... you@laptop" \
    --sudo-nopasswd --harden-ssh --firewall'
```

The script installs git/rsync/jq/tmux/chrony/sysstat, fio/stress-ng/perf/
bpftrace/cpupower, Docker Engine + compose, creates the `obs` user, sets a
benchmark-friendly sysctl drop-in, pins the CPU frequency policy at boot, and
(optionally) turns on keys-only SSH and a ufw default-deny input policy
(Docker-published ports bypass ufw by design, so debug endpoints stay on
127.0.0.1). It is idempotent; read it before running, it is ~200 lines.

Then, as `obs`:

```bash
git clone <repo> obsd && cd obsd
curl https://mise.run | sh   # mise is not in Debian
mise install                 # Go 1.27.4, task, gopls, dlv, benchstat, gops...
bash deploy/vps/check-host.sh --fio
python3 test/perf/hostprobe.py --seconds 10 > bench/hostprobe.tsv   # richer session fingerprint
# (or `task perf:hostprobe -- --seconds 10`; the script keeps stdout as clean TSV)
```

`check-host.sh` is the pre-clone / bootstrap probe; `hostprobe.py` is the
per-session record (frequency spread, PMU state, fsync/write latency, the
coefficient of variation of a fixed CPU loop). Keep both outputs next to the
run. What to look at:

- `steal` > 1% → absolute numbers are noisy; use rotated A/Bs and cgroup CPU
  time per item (`test/perf/paired.py`), or move.
- `scaling_governor`/`energy_performance_preference`: if the provider exposes
  cpufreq, the bootstrap pins both to `performance`; if it does not, record
  that fact. Community reports show VPS CPU frequency is often invisible from
  inside the guest.
- fio 4 KiB fsync: mean ms per fsync. The WAL pays this every group commit;
  network block storage at 5–10 ms will make ingest storage-bound and is not
  comparable to the laptop's 0.7–0.9 ms.
- `kernel.perf_event_paranoid`: mainline defines only −1…2; a `3` means the
  distro kernel carries the `CONFIG_SECURITY_PERF_EVENTS_RESTRICT` patch
  (Debian 13 does: no unprivileged `perf` at all). The bootstrap sets `1`, so
  the bench user can profile its own processes including kernel frames; use
  root/`CAP_PERFMON` for system-wide runs. Record
  `kernel.unprivileged_bpf_disabled` too; check
  `grep SECURITY_PERF_EVENTS_RESTRICT /boot/config-$(uname -r)` on the VPS.

## 3. Build and move the Go side

Build **images inside the builder container**, not with the VPS's host Go. A
binary linked on Debian 13 carries `GLIBC_2.38` and will not start in
`debian:bookworm-slim` (glibc 2.36); the Dockerfile's
`golang:1.27-bookworm` stage keeps the floor at 2.36. Check any host-built
binary before trusting it:

```bash
readelf -V bin/obsd | grep -o 'GLIBC_[0-9.]*' | sort -uV | tail -1   # must be 2.36 or lower for bookworm
```

Cross-compiling Go+cgo is fragile (xgo is archived; QEMU builds are slow), so
keep builder and runtime stages moving together.

Options, in order of simplicity:

```bash
# 1. Build the image in the builder stage (recommended)
task dev:image                   # obsd:dev, Dockerfile builder = bookworm
task dev:image-debug             # same, with symbols/DWARF for perf/Parca

# 2. Host build only for profiling the process on that host, not for the image
task build                       # bin/obsd links against the host glibc

# 3. Transfer an image without a registry
docker save obsd:dev | ssh obs@<vps> 'docker load'

# 4. Registry (a private GHCR package or `registry:3`), for several machines/CI
```

Source sync for uncommitted work:

```bash
export OBS_VPS_HOST=obs@<vps>          # or: source .vps/env.sh
task vps:sync                    # rsync: no .git, bench/, bin/, data/
task vps:run -- test:l5          # ssh + mise exec -- task ...
```

For a private repository, `mise ssh --github-relay-read-only` can lend the
laptop's GitHub credentials to the clone/`mise` on the host for the session
(the token never leaves the laptop).

The bench harness (`test/perf/modes.py`, `paired.py`) reads `/sys/fs/cgroup`
and `/proc/<pid>/cgroup` of the containers, so it must run **on the Docker
host**, not through a remote Docker context. Zed remote development works too
(its server, tasks and debugger run on the VPS; project settings apply), but
users report SSH disconnects, so keep tmux/zellij as the reliable path.

## 4. Profiling over SSH

Keep every debug endpoint on loopback:

```bash
# on the host: standalone stack with pprof published on 127.0.0.1:6060
task perf:profile-up

# on the laptop
ssh -N -L 6060:127.0.0.1:6060 obs@<vps> &
python3 test/perf/profile.py --name vps-mixed --seconds 60
go tool pprof -http=:0 bench/profiles/vps-mixed/cpu.pprof
```

The profile carries Go symbols; for `-list`/`-disasm` and for C++ (DuckDB)
frames use the matching binary: `task dev:image-debug` on the host, or `task build`
and point pprof at `./bin/obsd`. `-source_path`/`-trim_path` fix paths recorded
from the container's `/src` tree.

`gops` is installed but obsd does not embed the agent; pprof (and the new
`/debug/pprof/goroutineleak` endpoint on Go 1.27) is the supported path.

Delve attach:

```bash
sudo sysctl -w kernel.yama.ptrace_scope=0         # or run dlv as root
sudo dlv attach <pid> --headless --listen=127.0.0.1:2345 --api-version=2
ssh -N -L 2345:127.0.0.1:2345 obs@<vps> &          # then Zed: tcp_connection
```

Needs an unstripped binary, and only debugs Go code: Delve does not step into
the C frames (use the debug image and `perf`/Parca for DuckDB).

`perf`/eBPF:

```bash
sudo perf record -g -p <pid> -- sleep 30
sudo perf report --stdio | head
# or continuous mixed Go+C: Parca Agent (eBPF, 19 samples/s per CPU)
```

On a KVM VPS this works with the tuning from the bootstrap script; on a
container-based VPS it does not. Never expose 6060/2345 beyond loopback.

## 5. Sessions that produce numbers you can defend

1. **Characterize** (`check-host.sh --fio`) at the start and end of the
   session, and **sample steal for the whole run**: it is charged to no process
   and no cgroup (`cpu.stat` has no steal field), so `vmstat 1` / `mpstat -P
   ALL 1` must run in parallel. Flag a run when mean steal exceeds 1% or any
   1-second sample exceeds 5%.
2. **Calibrate against the laptop** once per host: `task perf:micro-ab BASE=HEAD`
   with the fixed benchmark corpus on both machines and record the ratio. That
   ratio is how older laptop scoreboard entries are translated, approximately;
   cross-host comparisons of raw ns/op are still not results.
3. **Rotate** every A/B (`task perf:ab`, `task perf:paired`, `task perf:micro-ab`);
   never run 10×A then 10×B. `paired.py` reports cgroup CPU microseconds per
   item, which is the honest cross-run metric.
4. **Keep the host quiet during a run:** no builds, no `obs-compare` stack, no
   `docker pull`, no reference stack outside the measured compose profile.
5. **Record** the revision, image digest, Go version, governor/EPP, steal and
   fio numbers next to the result (benchstat `meta.json`, the perf summary TSV).
6. **One session per scoreboard.** The plan's warning stands: cross-session
   deltas on the laptop moved ±30% with unchanged binaries.

Container CPU limits are part of the configuration: `OBSD_CPUS=2` mirrors the
scoreboard; a 4-vCPU host running the 2-CPU limit has headroom for the
references and the kernel, and `taskset` can pin a 2-CPU window for non-Docker
runs (`taskset -c 0-1 <bench>`).

## 6. Optional: CI on the bench host

A self-hosted GitHub Actions runner on the VPS can run a nightly regression
gate:

- Private repository only, `--ephemeral` runners, dedicated labels
  (`self-hosted, linux, x64, bench`); never let untrusted PRs reach it.
- Nightly job: `task perf:micro-ab BASE=origin/main -- --count 10 --bench .`, store
  `benchstat.txt` as an artifact, fail only on a large (>5%) regression in a
  key benchmark after the baseline is burned down.
- Keep the runner's work directory on the local SSD and stop other services
  for the duration. Or skip CI and run the same command from cron.

## 7. Hardening checklist

- [ ] keys-only SSH (bootstrap `--harden-ssh` refuses to lock you out)
- [ ] ufw default-deny input (bootstrap `--firewall`); Docker-published ports
      bypass ufw by design, so keep debug ports on 127.0.0.1 and container
      rules in `DOCKER-USER`
- [ ] `unattended-upgrades` on; reboot window known
- [ ] Docker socket is root-equivalent: do not add untrusted users to `docker`;
      start rootful on a single-user bench host (rootless needs cgroup
      delegation for `cpus`/`memory` and was not tested with the harness)
- [ ] pprof/Delve only over SSH tunnels
- [ ] `chrony` running (timestamps in traces and Parquet)
- [ ] disk space for `bench/`, images and DuckDB temp files

## 8. First-session checklist

- [ ] `systemd-detect-virt` = kvm/none, cgroup v2, current kernel
- [ ] steal < 1%, governor/EPP recorded
- [ ] fio fsync mean recorded; > 2 ms changes the WAL story
- [ ] `mise install`, `task test:all`, `task perf:micro-ab BASE=HEAD` plumbing green
- [ ] `task test:l5` session recorded and the summary TSV/report generated
- [ ] pprof tunnel + `task perf:profile` + local `go tool pprof` works
- [ ] laptop↔VPS calibration ratio written down
- [ ] `task dev:image-debug` built and C++ frames resolve in `perf`/Parca
