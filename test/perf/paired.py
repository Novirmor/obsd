"""Linux cgroup v2: python3 test/perf/paired.py OUT baseline=IMAGE rate=IMAGE batch=IMAGE"""

import json
import os
import subprocess as sp
import sys
from contextlib import ExitStack
from pathlib import Path
from uuid import uuid4


def main(out, stages):
    out.mkdir(parents=True, exist_ok=False)
    sp.run(["go", "build", "-o", str(out / "replay"), "./test/perf"], check=True)
    nodes = []
    with ExitStack() as cleanup, (out / "compose.log").open("w") as log:
        for name, image in stages.items():
            c = [
                "docker",
                "compose",
                "-f",
                "deploy/compose/docker-compose.modes.yml",
                "-p",
                "obs-paired-" + uuid4().hex[:12],
                "--profile",
                "standalone",
            ]
            env = dict(
                os.environ,
                OBS_MODES_IMAGE=image,
                OBSD_HTTP_PORT="127.0.0.1:0",
                OBSD_GRPC_PORT="127.0.0.1:0",
                OBSD_OTLP_HTTP_PORT="127.0.0.1:0",
            )
            cleanup.callback(sp.run, c + ["down", "-v"], env=env, check=True)
            sp.run(c + ["up", "-d", "--no-build", "--wait"], env=env, stdout=log, stderr=log, check=True)
            cid = sp.check_output(c + ["ps", "-q", "standalone"], env=env, text=True).strip()
            pid = sp.check_output(["docker", "inspect", "-f", "{{.State.Pid}}", cid], text=True).strip()
            cg = next(
                line[3:] for line in Path(f"/proc/{pid}/cgroup").read_text().splitlines() if line.startswith("0::")
            )
            http, grpc = [
                sp.check_output(c + ["port", "standalone", port], env=env, text=True).strip()
                for port in ["9090", "4317"]
            ]
            nodes.append(dict(name=name, http="http://" + http, grpc=grpc, cgroup="/sys/fs/cgroup" + cg))
        endpoints = out / "endpoints.json"
        endpoints.write_text(json.dumps(nodes))
        with (out / "paired.tsv").open("w") as f:
            sp.run([str(out / "replay"), "-paired", str(endpoints)], stdout=f, check=True)


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve(), dict(stage.split("=", 1) for stage in sys.argv[2:]))
