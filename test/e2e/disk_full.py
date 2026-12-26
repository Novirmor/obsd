#!/usr/bin/env python3
"""Fill a small volume until obsd refuses writes; no acknowledged line may be lost.

obsd is killed while the volume is full, started again, and must accept writes
by itself once space is free.
"""

import argparse
import base64
import json
import os
import pathlib
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

ROOT = pathlib.Path(__file__).resolve().parents[2]
SIZE_MB, BALLAST_MB, MIN_FREE_MB = 220, 70, 48
LINES = 1000


def docker(*args: str) -> str:
    result = subprocess.run(["docker", *args], cwd=ROOT, text=True, capture_output=True, check=False)
    if result.returncode:
        raise RuntimeError(f"docker {args[0]}: {result.stderr.strip()}")
    return result.stdout.strip()


class Obsd:
    def __init__(self, image: str, volume: str) -> None:
        self.name = f"obsd-disk-{uuid.uuid4().hex[:12]}"
        self.args = ["-v", f"{volume}:/data", "-v", f"{ROOT}/examples/standalone/obsd.yaml:/etc/obsd/example.yaml:ro"]
        self.args += ["-e", f"OBSD_DISK_MIN_FREE_BYTES={MIN_FREE_MB}MB", "-p", "127.0.0.1::9090", image]
        self.acked = 0

    def start(self) -> None:
        docker("run", "-d", "--name", self.name, *self.args, "-config", "/etc/obsd/example.yaml")
        self.base = "http://" + docker("port", self.name, "9090/tcp").splitlines()[0]
        self.wait("ready", lambda: self.get("/ready")[0] == 200, 60)

    def kill(self) -> None:
        docker("kill", "-s", "KILL", self.name)
        docker("rm", "-f", self.name)

    def get(self, path: str, **params: str) -> tuple[int, str]:
        try:
            with urllib.request.urlopen(f"{self.base}{path}?{urllib.parse.urlencode(params)}", timeout=20) as r:
                return r.status, r.read().decode()
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode()
        except OSError as e:
            return 0, str(e)

    def push(self) -> tuple[int, str | None]:
        """Send random lines, which do not compress away. Return the status and Retry-After."""
        now = time.time_ns()
        values = [[str(now + i), base64.b64encode(os.urandom(700)).decode()] for i in range(LINES)]
        body = json.dumps({"streams": [{"stream": {"service_name": "fill"}, "values": values}]}).encode()
        headers = {"Content-Type": "application/json"}
        try:
            with urllib.request.urlopen(
                urllib.request.Request(f"{self.base}/loki/api/v1/push", body, headers), timeout=30
            ):
                self.acked += LINES
                return 204, None
        except urllib.error.HTTPError as e:
            e.read()
            return e.code, e.headers.get("Retry-After")

    def check(self, when: str) -> None:
        code, body = self.get("/loki/api/v1/query", query='sum(count_over_time({service_name="fill"}[1h]))')
        result = json.loads(body)["data"]["result"] if code == 200 else []
        found = int(float(result[0]["value"][1])) if result else -1
        print(f"{when}: {found} of {self.acked} acknowledged lines, disk {self.disk()}", flush=True)
        if found != self.acked:
            raise RuntimeError(f"{when}: {found} lines, want {self.acked} (HTTP {code} {body[:200]})")
        code, body = self.get("/-/healthy")
        if code != 200:
            raise RuntimeError(f"{when}: unhealthy: {body}")

    def disk(self) -> str:
        lines = self.get("/metrics")[1].splitlines()
        return ", ".join(x for x in lines if x.startswith(("obsd_disk_free_bytes", "obsd_disk_low")))

    @staticmethod
    def wait(what: str, ok, seconds: float) -> None:
        end = time.monotonic() + seconds
        while not ok():
            if time.monotonic() > end:
                raise RuntimeError(f"timed out: {what}")
            time.sleep(0.5)


def fill(obsd: Obsd) -> None:
    """Push until every write is refused for longer than a flush interval."""
    end = time.monotonic() + 180
    refused_since = None
    while refused_since is None or time.monotonic() - refused_since < 20:
        if time.monotonic() > end:
            raise RuntimeError("the volume never filled up")
        code, retry = obsd.push()
        if code == 204:
            refused_since = None
            continue
        if code == 429:  # the ingest rate limit
            time.sleep(1)
            continue
        if code != 503 or not retry:
            raise RuntimeError(f"a refused write got HTTP {code}, Retry-After {retry}")
        refused_since = refused_since or time.monotonic()
        time.sleep(0.5)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", help="test this image instead of building one")
    args = parser.parse_args()
    suffix = uuid.uuid4().hex[:12]
    image = args.image or f"obsd-disk-test:{suffix}"
    volume, holder = f"obsd-disk-{suffix}", f"obsd-disk-holder-{suffix}"
    if not args.image:
        docker("build", "-q", "-t", image, ".")
    obsd = Obsd(image, volume)
    try:
        options = ("--opt", "type=tmpfs", "--opt", "device=tmpfs", "--opt", f"o=size={SIZE_MB}m,uid=10001,gid=10001")
        docker("volume", "create", *options, volume)
        # A tmpfs lives as long as a container has it mounted.
        docker("run", "-d", "--name", holder, "-v", f"{volume}:/data", "--entrypoint", "sleep", image, "900")
        docker("exec", holder, "dd", "if=/dev/zero", "of=/data/ballast", "bs=1M", f"count={BALLAST_MB}")
        obsd.start()
        fill(obsd)
        obsd.check("full")
        obsd.kill()
        obsd.start()
        obsd.check("after a kill")
        if obsd.push()[0] != 503:
            raise RuntimeError("a full volume accepts writes after a restart")
        docker("exec", holder, "rm", "/data/ballast")
        obsd.wait("writes come back", lambda: obsd.push()[0] == 204, 20)
        obsd.check("space is back")
        print("PASS")
    except Exception:
        print(
            subprocess.run(["docker", "logs", "--tail", "30", obsd.name], text=True, capture_output=True, check=False)
        )
        raise
    finally:
        # All names are generated above.
        subprocess.run(["docker", "rm", "-f", obsd.name, holder], capture_output=True, check=False)
        subprocess.run(["docker", "volume", "rm", volume], capture_output=True, check=False)
        if not args.image:
            subprocess.run(["docker", "image", "rm", image], capture_output=True, check=False)


if __name__ == "__main__":
    main()
