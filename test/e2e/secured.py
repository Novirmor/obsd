"""Certificates, tokens and the Valkey password for the --secure variants of the e2e suites."""

import pathlib
import secrets
import subprocess

HOSTS = ("localhost", "redis", "valkey", "ingester", "ingester-1", "ingester-2", "ingester-3")


def write_files(directory: pathlib.Path) -> None:
    """Write a self-signed certificate, which is also its own CA, and one token file per class.

    The files are readable by everyone: the container runs as another user, and
    they are worthless once the suite ends.
    """
    names = ",".join(["IP:127.0.0.1", *(f"DNS:{h}" for h in HOSTS)])
    cert = ["-keyout", str(directory / "tls.key"), "-out", str(directory / "tls.crt")]
    key = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-days", "2"]
    subprocess.run(
        ["openssl", "req", "-x509", *key, *cert, "-subj", "/CN=obsd-e2e", "-addext", f"subjectAltName={names}"],
        check=True,
        capture_output=True,
    )
    for name in ("read", "write", "admin", "valkey"):
        (directory / name).write_text(secrets.token_hex(24) + "\n")
    directory.chmod(0o755)
    for f in directory.iterdir():
        f.chmod(0o644)
