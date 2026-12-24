#!/usr/bin/env python3
"""Install the Helm chart on a throwaway kind cluster, in both modes at once.

Each mode gets a namespace and deploy/helm/obsd/ci/<mode>.yaml. It must pass
examples/smoke.sh, and the same data must be there after every obsd pod was
killed without a grace period, and again after a helm upgrade that restarts the
pods. The split mode runs with TLS and tokens.

The cluster has a random name and its own kubeconfig, so neither other clusters
nor ~/.kube/config are touched. Needs Docker, kind, kubectl and helm.
"""

import argparse
import contextlib
import json
import os
import pathlib
import re
import secrets
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[2]
CHART = ROOT / "deploy/helm/obsd"
BACKENDS = ROOT / "test/helm/backends.yaml"
BACKEND_IMAGES = ("postgres:17-alpine", "rustfs/rustfs:1.0.6", "valkey/valkey:8.1.12-alpine")


class Mode:
    """One installed release: its namespace, its environment and its clients' credentials."""

    def __init__(self, name: str, image: str, env: dict[str, str], directory: pathlib.Path):
        self.name = name
        self.image = image
        self.env = env
        self.directory = directory
        self.secure = name == "split"
        self.tokens = {c: secrets.token_hex(24) for c in ("read", "write", "admin")}
        self.scheme = "https" if self.secure else "http"
        self.write = "obsd-ingester" if self.secure else "obsd"
        self.read = "obsd-querier" if self.secure else "obsd"

    def run(self, *args: str, **kwargs) -> subprocess.CompletedProcess[str]:
        print(f"[{self.name}] +", " ".join(args), flush=True)
        result = subprocess.run(args, cwd=ROOT, env=self.env, text=True, capture_output=True, check=False, **kwargs)
        for line in (result.stdout + result.stderr).splitlines():
            print(f"[{self.name}] {line}", flush=True)
        if result.returncode:
            raise RuntimeError(f"{self.name}: {args[0]} {args[1]} failed")
        return result

    def kubectl(self, *args: str) -> str:
        return self.run("kubectl", "-n", self.name, *args).stdout

    def prepare(self) -> None:
        self.run("kubectl", "create", "namespace", self.name)
        if not self.secure:
            return
        self.kubectl("apply", "-f", str(BACKENDS))
        names = ("localhost", f"*.obsd-ingester-headless.{self.name}.svc")
        subprocess.run(
            ["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"]
            + ["-days", "2", "-subj", "/CN=obsd-helm", "-addext"]
            + ["subjectAltName=" + ",".join(f"DNS:{n}" for n in names)]
            + ["-keyout", str(self.directory / "tls.key"), "-out", str(self.directory / "tls.crt")],
            check=True,
            capture_output=True,
        )
        # Self-signed, so the certificate is also its own CA.
        cert = self.directory / "tls.crt"
        files = [f"--from-file={cert}", f"--from-file={self.directory / 'tls.key'}", f"--from-file=ca.crt={cert}"]
        self.kubectl("create", "secret", "generic", "obsd-tls", *files)
        for name, token in self.tokens.items():
            (self.directory / name).write_text(token + "\n")
        self.kubectl(
            "create", "secret", "generic", "obsd-tokens", *(f"--from-file={self.directory / n}" for n in self.tokens)
        )
        self.kubectl("wait", "deployment", "--all", "--for=condition=Available", "--timeout=180s")

    def helm(self, command: str, *args: str) -> None:
        repository, tag = self.image.rsplit(":", 1)
        self.run(
            *("helm", command, "obsd", str(CHART), "-n", self.name, "-f", str(CHART / f"ci/{self.name}.yaml")),
            *("--set", f"image.repository={repository},image.tag={tag}", "--wait", "--timeout", "4m", *args),
        )

    @contextlib.contextmanager
    def forward(self, service: str, port: int):
        """Forward a local port that kubectl picks to the service."""
        args = ["kubectl", "-n", self.name, "port-forward", f"service/{service}", f":{port}"]
        with subprocess.Popen(args, env=self.env, stdout=subprocess.PIPE, text=True) as process:
            try:
                assert process.stdout
                found = re.search(r"127\.0\.0\.1:(\d+)", process.stdout.readline())
                if not found:
                    raise RuntimeError(f"{self.name}: no port-forward to {service}")
                yield f"{self.scheme}://localhost:{found[1]}"
            finally:
                process.terminate()

    def smoke(self) -> str:
        """Run examples/smoke.sh and return the trace id it wrote."""
        env = {**self.env}
        if self.secure:
            env |= {"CURL_CA_BUNDLE": str(self.directory / "tls.crt")}
            env |= {"READ_TOKEN": self.tokens["read"], "WRITE_TOKEN": self.tokens["write"]}
        with self.forward(self.write, 4318) as otlp, self.forward(self.read, 9090) as read:
            result = subprocess.run(
                ["examples/smoke.sh", otlp, read], cwd=ROOT, env=env, text=True, capture_output=True, check=False
            )
        print(f"[{self.name}] {result.stdout}{result.stderr}", flush=True)
        found = re.search(r"trace ([0-9a-f]{32})", result.stdout)
        if result.returncode or not found:
            raise RuntimeError(f"{self.name}: examples/smoke.sh failed")
        return found[1]

    def get(self, base: str, path: str, token: str = "", **params: str) -> str:
        request = urllib.request.Request(f"{base}{path}?{urllib.parse.urlencode(params)}")
        if token:
            request.add_header("Authorization", f"Bearer {token}")
        context = ssl.create_default_context(cafile=self.directory / "tls.crt") if self.secure else None
        with urllib.request.urlopen(request, timeout=20, context=context) as response:
            return response.read().decode()

    def read_back(self, trace: str) -> None:
        """The metric, the log line and the span of the smoke run are all there, each exactly once."""
        token = self.tokens["read"] if self.secure else ""
        start = str((int(time.time()) - 1800) * 10**9)
        with self.forward(self.read, 9090) as base:
            metric = json.loads(self.get(base, "/api/v1/query", token, query="count_over_time(smoke_value[30m])"))
            values = [r["value"][1] for r in metric["data"]["result"]]
            query = '{service_name="smoke"} |= "hello from smoke"'
            logs = json.loads(self.get(base, "/loki/api/v1/query_range", token, query=query, start=start))
            lines = [v for stream in logs["data"]["result"] for v in stream["values"]]
            spans = json.loads(self.get(base, f"/jaeger/api/traces/{trace}", token))["data"][0]["spans"]
        found = (values, len(lines), len(spans))
        print(f"[{self.name}] after a restart: samples {values}, {len(lines)} log line(s), {len(spans)} span(s)")
        if found != (["1"], 1, 1):
            raise RuntimeError(f"{self.name}: want one sample, log line and span after the restart, got {found}")

    def check_access(self) -> None:
        """The client port has no admin routes, and refuses reads without a token."""
        with self.forward(self.read, 9090) as base:
            for path, token, want in (
                ("/metrics", self.tokens["read"], 404),
                ("/api/v1/labels", "", 401 if self.secure else 200),
            ):
                try:
                    self.get(base, path, token if self.secure else "")
                    status = 200
                except urllib.error.HTTPError as e:
                    status = e.code
                if status != want:
                    raise RuntimeError(f"{self.name}: GET {path} answered {status}, want {want}")

    def kill_pods(self) -> None:
        selector = "app.kubernetes.io/name=obsd"
        old = set(self.kubectl("get", "pods", "-l", selector, "-o", "name").split())
        self.kubectl("delete", "pods", "-l", selector, "--grace-period=0", "--force")
        kinds = ["statefulset/" + self.write] + (["deployment/" + self.read] if self.secure else [])
        for kind in kinds:
            self.kubectl("rollout", "status", kind, "--timeout=180s")
        print(f"[{self.name}] killed {len(old)} pod(s)", flush=True)

    def test(self) -> None:
        self.prepare()
        self.helm("install")
        trace = self.smoke()
        self.check_access()
        self.kill_pods()
        self.read_back(trace)
        # A changed config file restarts every pod, one ingester at a time.
        self.helm("upgrade", "--set", "config.log.level=debug")
        self.read_back(trace)

    def diagnose(self) -> None:
        for args in (
            ["get", "pods,pvc,svc", "-o", "wide"],
            ["get", "events", "--sort-by=.lastTimestamp"],
            ["logs", "-l", "app.kubernetes.io/name=obsd", "--tail=40", "--prefix"],
        ):
            with contextlib.suppress(RuntimeError):
                self.kubectl(*args)


def try_mode(mode: Mode) -> bool:
    start = time.monotonic()
    try:
        mode.test()
    except Exception as e:  # noqa: BLE001 the other mode must still finish and report
        mode.diagnose()
        print(f"FAIL {mode.name}: {e}", flush=True)
        return False
    print(f"PASS {mode.name} in {time.monotonic() - start:.0f} s", flush=True)
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--image", help="test this local image instead of building one")
    parser.add_argument("--mode", choices=["standalone", "split"], help="only this mode")
    args = parser.parse_args()
    suffix = secrets.token_hex(4)
    cluster = f"obsd-helm-{suffix}"
    image = args.image or f"obsd-helm-test:{suffix}"
    names = [args.mode] if args.mode else ["standalone", "split"]
    with tempfile.TemporaryDirectory(prefix="obsd-helm-") as directory:
        env = dict(os.environ, KUBECONFIG=str(pathlib.Path(directory) / "kubeconfig"))

        def run(*command: str) -> None:
            print("+", " ".join(command), flush=True)
            subprocess.run(command, cwd=ROOT, env=env, check=True)

        images = [image]
        if "split" in names:
            images += BACKEND_IMAGES
        try:
            # The image build and the cluster start do not depend on each other.
            with ThreadPoolExecutor() as pool:
                jobs = [pool.submit(run, "kind", "create", "cluster", "--name", cluster, "--wait", "120s")]
                if not args.image:
                    jobs.append(pool.submit(run, "docker", "build", "-q", "-t", image, "."))
                jobs += [pool.submit(run, "docker", "pull", "-q", i) for i in images[1:]]
                for job in jobs:
                    job.result()
            # Not `kind load docker-image`: it fails on a multi-platform image of
            # which Docker's containerd store holds one platform.
            archive = str(pathlib.Path(directory) / "images.tar")
            platform = subprocess.check_output(
                ["docker", "version", "-f", "{{.Server.Os}}/{{.Server.Arch}}"], text=True
            )
            run("docker", "save", "--platform", platform.strip(), "-o", archive, *images)
            run("kind", "load", "image-archive", "--name", cluster, archive)
            os.remove(archive)
            with ThreadPoolExecutor() as pool:
                modes = []
                for name in names:
                    (pathlib.Path(directory) / name).mkdir()
                    modes.append(Mode(name, image, env, pathlib.Path(directory) / name))
                results = list(pool.map(try_mode, modes))
        finally:
            # Both names are generated above and never reused.
            subprocess.run(["kind", "delete", "cluster", "--name", cluster], env=env, check=False)
            if not args.image:
                subprocess.run(["docker", "image", "rm", image], check=False)
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
