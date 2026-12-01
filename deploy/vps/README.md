# VPS bench host scripts

- `provision.sh` (`task vps:create`): the whole first day as one command,
  paranoia mode: **a fresh ed25519 key per droplet** (the personal key never
  leaves the laptop; shredded on destroy), a DO **cloud firewall** with
  tcp/22 restricted to the creating machine's public IP, host-key pinning
  via ssh-keyscan + `StrictHostKeyChecking=yes`. Creates the droplet
  (`c-4`/`sgp1`/`debian-13-x64`, env-overridable), runs `bootstrap.sh`,
  `check-host.sh --fio`, `task vps:sync`, `mise install` and the hostprobe.
- `destroy.sh` (`task vps:destroy`): deletes by tag plus the firewall, the
  DO key registration and the local key material.
- `bootstrap.sh`: one-shot setup for a fresh dedicated Debian 12/13 box
  (packages, Docker, user, sysctl/CPU-frequency tuning, optional SSH hardening
  and nftables). Run as root; idempotent. `--help` lists the flags.
- `check-host.sh`: characterizes the machine: virtualization, CPU, steal,
  frequency state, profiling permissions, memory/disk, optional 4 KiB fsync
  test (`--fio`).

The full runbook (choosing the machine, first hour, remote profiling, session
protocol and checklists) is [docs/vps-benchmark-host.md](../../docs/vps-benchmark-host.md).
Tooling: [docs/go-perf-tooling.md](../../docs/go-perf-tooling.md).

`task vps:sync` uses `rsync --delete`: files under remote `~/obsd` that are
not present locally are removed, except excluded paths (see `taskfiles/vps.yml`).
Keep host-only files outside that tree or in an excluded path.

Typical first run (automated; the manual path is documented in the runbook):

```bash
export DIGITALOCEAN_TOKEN=...       # once: DO API token (never stored in repo)
task vps:l5                         # one-shot: create -> test:l5 -> rsync -> destroy
```

Or step by step:

```bash
export DIGITALOCEAN_TOKEN=...
task vps:create                     # droplet -> bootstrap -> sync -> mise -> probe
source .vps/env.sh                  # OBS_VPS_HOST + OBS_SSH_CONF (fresh per-droplet key)
task vps:run -- test:l5
task vps:destroy                    # when done; billing, key and firewall go too
```
