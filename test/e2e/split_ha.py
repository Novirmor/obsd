#!/usr/bin/env python3
"""Build the current image and run the 3-ingester + 2-querier HA chaos test."""

import os
import pathlib
import subprocess
import uuid

ROOT = pathlib.Path(__file__).resolve().parents[2]
COMPOSE = ROOT / "test/e2e/docker-compose.ha.yml"


def run(args, **kwargs):
    print("+", " ".join(map(str, args)), flush=True)
    return subprocess.run(args, cwd=ROOT, check=True, **kwargs)


def main():
    image = f"obsd-ha-test:{uuid.uuid4().hex[:16]}"
    project = f"obsd-ha-{uuid.uuid4().hex}"
    env = dict(os.environ, OBSD_HA_IMAGE=image)
    compose = ["docker", "compose", "-f", str(COMPOSE), "-p", project]
    built = False
    try:
        run(["docker", "build", "-t", image, "."])
        built = True
        run([*compose, "up", "-d", "--wait", "--no-build"], env=env)
        ingesters = []
        for svc in ("ingester-1", "ingester-2", "ingester-3"):
            res = run([*compose, "port", svc, "9090"], env=env, capture_output=True, text=True)
            ingesters.append(f"http://{res.stdout.strip()}")
        queriers = []
        for svc in ("querier-1", "querier-2"):
            res = run([*compose, "port", svc, "9090"], env=env, capture_output=True, text=True)
            queriers.append(f"http://{res.stdout.strip()}")
        test_env = dict(
            env,
            OBS_E2E_HA_INGESTERS=",".join(ingesters),
            OBS_E2E_HA_QUERIERS=",".join(queriers),
            OBS_E2E_HA_PROJECT=project,
            OBS_E2E_HA_COMPOSE=str(COMPOSE),
        )
        run(
            ["go", "test", "-count=1", "-v", "-timeout", "10m", "-run", "^TestMultiIngesterHA$", "./test/e2e"],
            env=test_env,
        )
    except Exception:
        subprocess.run([*compose, "logs", "--tail=40"], cwd=ROOT, env=env, check=False)
        raise
    finally:
        subprocess.run([*compose, "down", "-v"], cwd=ROOT, env=env, check=False)
        if built:
            subprocess.run(["docker", "image", "rm", image], cwd=ROOT, check=False)


if __name__ == "__main__":
    main()
