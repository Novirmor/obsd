# Security Policy

## Reporting a Vulnerability

Please report security vulnerabilities privately through GitHub Security Advisories at <https://github.com/novirmor/obsd/security/advisories/new>.

Do not open a public issue for unpatched security vulnerabilities. Include a description of the issue, reproduction steps, and the affected version (`obsd_build_info` on `/metrics` or `git rev-parse HEAD`).

## Network Exposure and Deployment Model (0.x)

`obsd` is currently **experimental (0.x)** and does **not** implement built-in TLS or authentication. Run it only on a trusted private network or behind an authenticating TLS-terminating reverse proxy.

In particular, the main HTTP listener (`:9090` by default) serves both client read/write APIs and operational/internal endpoints on the same port:

- `POST /internal/v1/hot`: split-mode internal hot-read endpoint (Arrow IPC)
- `POST /api/v1/admin/flush`: triggers a hot-buffer flush
- `POST /api/v1/admin/compact`: triggers lake retention and compaction
- `POST /api/v1/admin/backup`: writes a backup to `OBSD_BACKUP_DIR` (off by default); each call uses disk space
- `GET /api/v1/status/lake`: returns lake table and buffer statistics
- `GET /metrics`: exposes internal process and DuckDB metrics

If you expose `obsd` behind a reverse proxy, block or restrict `/internal/*`, `/api/v1/admin/*`, `/api/v1/status/lake`, and `/metrics` so untrusted clients cannot reach them.
