---
name: l5
description: Run L5 on a disposable DigitalOcean droplet, as the obsd-vs-native scoreboard or a VPS A/B, and always destroy it.
disable-model-invocation: true
---

L5 costs money while the droplet exists. A person starts it, once per
session, by invoking this skill. Read
[docs/vps-benchmark-host.md](../../../docs/vps-benchmark-host.md) before
the first run of a session.

## Steps

1. **Preflight.** `DIGITALOCEAN_TOKEN` is set (check with `test -n`, never
   echo it), `doctl` answers, and `doctl compute droplet list --tag-name
   obsd-bench` is empty. Done when all three hold.
2. **Run** the branch the person asked for:
   - **Scoreboard** (obsd standalone and split against Prometheus, Loki
     and Jaeger on one build): `task vps:l5 NAME=<session>`. It creates the
     droplet, runs `test:l5` (3 passes, obsd results cache on), copies
     `bench/l5/<session>/` back, and destroys the droplet on exit.
   - **A/B on the VPS** (two commits, as in [`perf-ab`](../perf-ab/SKILL.md)):
     1. `task vps:create` in the main checkout; every later shell sources
        its `.vps/env.sh`.
     2. For each label (`base`, `new`): in a worktree of that commit,
        `task vps:sync` (it mirrors the current directory), then
        `task vps:run -- dev:image`, then
        `ssh -F "$OBS_SSH_CONF" "$OBS_VPS_HOST" docker tag obsd:dev obsd:ab-<label>`.
     3. From the `new` worktree:
        `task vps:run -- perf:ab BASE=obsd:ab-base NEW=obsd:ab-new NAME=<session>`.
     4. Copy `obsd/bench/ab/<session>/` back with rsync, then
        `task vps:destroy`.

   Done when the results directory is on this machine.
3. **Teardown check**, also after a failure or an interrupted run:
   `doctl compute droplet list --tag-name obsd-bench` and
   `doctl compute firewall list` show nothing from this session. Run
   `task vps:destroy` until they do. Volumes outlive droplets: check
   `doctl compute volume list` too.
4. **Read the host first.** In `hostprobe.tsv`, CPU steal above 1% or an
   unpinned CPU governor makes absolute numbers noisy: say so with the
   results.
5. **Report** the report path (`report.md`, `report.pdf`), the pass count,
   that the obsd results cache was on (the native stack has none), and the
   host caveats. Dated reports keep their numbers; corrections go in a
   status note.
