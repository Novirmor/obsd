# Backup and restore

A backup has two parts that belong together: the DuckLake **catalog**, which
says which files make up the lake, and the **Parquet files** it names. How to
copy them depends on the setup.

A backup holds everything acknowledged before it started. It does not replace
the [WAL](architecture.md): writes after the last backup are lost with the
disk.

## Standalone: DuckDB or SQLite catalog, local files

Set `OBSD_BACKUP_DIR` ([environment](environment.md)) and ask for a backup;
ingest and queries go on meanwhile:

```sh
curl -X POST http://localhost:9090/api/v1/admin/backup
# {"path":"/data/backups/obsd-20261223T090520.444Z","files":5,"bytes":8577}
```

obsd flushes its hot buffers, copies the catalog in one transaction and adds
the files that copy names, while compaction and retention wait. An unfinished
backup is named `*.partial` and is not usable; one left by a crash can be
deleted.

- **Copy the backup to another machine.** On the same filesystem as the lake,
  the Parquet files are hard links: a backup is quick and takes almost no
  space at first, but it does not survive the loss of that disk. On another
  filesystem obsd copies the files.
- **Do not change files inside a backup,** because of those links. Deleting a
  whole backup is safe.
- **Old backups take space:** they keep the files of data that compaction and
  retention have removed from the lake. obsd deletes only
  [scheduled ones](#automatic-backups).

### Automatic backups

```sh
OBSD_BACKUP_DIR=/data/backups
OBSD_BACKUP_INTERVAL=24h
OBSD_BACKUP_KEEP=7
```

obsd writes a backup whenever the newest one in the directory is older than the
interval, also right after a start. When it is complete, obsd deletes all but
the newest `OBSD_BACKUP_KEEP` and what crashed backups left. A backup made on
request counts as one of them; other files in the directory are left alone. A
failed backup is tried again after 5 minutes and deletes nothing.

**Raise an alert when a backup is missing.** The time comes from the directory,
so it survives restarts. For a 24-hour interval:

```yaml
- alert: ObsdBackupMissing
  expr: time() - obsd_backup_last_success_timestamp_seconds > 26 * 3600
  for: 15m
```

A backup on the same disk does not survive the loss of that disk: mount another
one at `OBSD_BACKUP_DIR`, or copy the backups away.

### Restore

`-restore` writes a backup to the catalog and data path of the configuration,
then exits. Neither may exist yet, so stop obsd and move a damaged lake away
first. The paths may differ from the original ones; the catalog type may not.

```sh
obsd -config obsd.yaml -restore /data/backups/obsd-20261223T090520.444Z
obsd -config obsd.yaml
```

With Docker Compose, in `examples/standalone`:

```sh
docker compose stop obsd
docker compose run --rm obsd -config /etc/obsd/example.yaml -restore /data/backups/obsd-…
docker compose up -d obsd
```

The restore checks that every file is there with the size the catalog
records. If the old WAL directory survived, leave it in place: obsd replays
the writes in it that the restored lake does not have.

## Split: Postgres catalog, S3 files

Use the tools of Postgres and of the object store. The order matters:

1. Flush every ingester: `POST /api/v1/admin/flush`.
2. Dump the catalog: `pg_dump -Fc`.
3. Copy the bucket, for example with `rclone copy`.

Files are only ever added or removed, never changed, and obsd removes a file
no earlier than `compact.cleanup_min_age` (1 to 2 hours in the presets) after
the lake stopped using it. The bucket copy must therefore finish within that
time after the dump; raise the setting if it takes longer. Copying the bucket
first is wrong: the dump could then name files the copy does not have.

To restore, stop obsd, load the dump into an empty database with
`pg_restore`, copy the files back to the same bucket and prefix, and start
obsd. Extra files in the copy do no harm.

## Test the restore

Restore a backup to another place from time to time and compare
`GET /api/v1/status/lake` and a few queries with the original.
