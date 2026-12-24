#!/usr/bin/env python3
"""Build the current image and run the split Redis suite against it.

The stack is an ingester and a querier sharing Redis, a Postgres catalog and
RustFS. It gets a random Compose project, loopback-only dynamic ports and
fresh volumes; only resources created by this invocation are cleaned up.
Requires Docker Compose, Go, network access for image builds, and free disk.
"""

import argparse
import os
import pathlib
import subprocess
import tempfile
import uuid

from secured import write_files

ROOT = pathlib.Path(__file__).resolve().parents[2]
COMPOSE = ROOT / "test/e2e/docker-compose.split-redis.yml"
SECURE = ROOT / "test/e2e/docker-compose.split-redis.secure.yml"
TESTS = (
    "^TestSplit(RedisCache|JaegerDefaultWindow|QueryRangeMethods|LokiDrilldownLimits|"
    "PromReadMethods|LokiFormMethods|LokiMetadataForm)$"
)


def run(args, **kwargs):
    print("+", " ".join(map(str, args)), flush=True)
    return subprocess.run(args, cwd=ROOT, check=True, **kwargs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--secure", action="store_true", help="run the stack with TLS and tokens")
    if not parser.parse_args().secure:
        run_suite(None)
        return
    with tempfile.TemporaryDirectory(prefix="obsd-e2e-") as directory:
        write_files(pathlib.Path(directory))
        run_suite(directory)


def run_suite(secure):
    image = f"obsd-split-test:{uuid.uuid4().hex[:16]}"
    project = f"obsd-split-{uuid.uuid4().hex}"
    env = dict(os.environ, OBSD_SPLIT_IMAGE=image)
    files = ["-f", str(COMPOSE)]
    scheme = "http"
    if secure:
        env["OBS_E2E_SECURE_DIR"] = secure
        files += ["-f", str(SECURE)]
        scheme = "https"
    compose = ["docker", "compose", *files, "-p", project]
    built = False
    try:
        run(["docker", "build", "-t", image, "."])
        built = True
        run([*compose, "up", "-d", "--wait", "--no-build"], env=env)
        ports = {}
        for service in ["ingester", "querier"]:
            result = run([*compose, "port", service, "9090"], env=env, capture_output=True, text=True)
            ports[service] = result.stdout.strip()
        test_env = dict(
            env,
            OBS_E2E_ADDR=f"{scheme}://{ports['ingester']}",
            OBS_E2E_QUERY_ADDR=f"{scheme}://{ports['querier']}",
            OBS_E2E_SPLIT_REDIS="1",
        )
        run(["go", "test", "-count=1", "-v", "-timeout", "5m", "-run", TESTS, "./test/e2e"], env=test_env)
    finally:
        # The project name is generated above and never reused.
        subprocess.run([*compose, "down", "-v"], cwd=ROOT, env=env, check=False)
        if built:
            subprocess.run(["docker", "image", "rm", image], cwd=ROOT, check=False)


if __name__ == "__main__":
    main()
