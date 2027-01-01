# Operations

Everything here is optional. Existing config files keep working without changes.

## Settings

```toml
[backup]
max_upload_kb = 0        # cap backup uploads in kB/s (0 = no limit; WAL is never capped)

[alerts]
webhook_url = "${SLACK_WEBHOOK_URL}"   # a Slack incoming webhook, or any URL taking JSON
wal_warn_mb = 1024       # warn when the slot holds more WAL than this (-1 = off)

[test_restore]
every = "168h"           # restore and start the newest backup this often (0 = off)
dir = "/var/lib/pgbackupgo/test-restore"   # needs room for a whole copy
timeout = "6h"

[postgres]
bin_dir = "/usr/lib/postgresql/17/bin"     # if pg_ctl is not on PATH

[[database]]
keep_full = 2
keep_days = 30           # also keep whatever is needed to restore into the last 30 days
```

## Alerts

`pgbackupgo run` posts JSON with `text`, `event`, `database` and `time` for:

| Event | Meaning |
| --- | --- |
| `backup_failed`, `retention_failed` | see the log for details |
| `wal_lag` | the slot holds more than `wal_warn_mb` on the database server (repeated hourly) |
| `wal_lost` | the server gave the slot up; take a new full backup |
| `wal_ok` | WAL is back to normal |
| `test_restore_ok`, `test_restore_failed` | result of a scheduled test restore |

Only the first line of an error is sent, with known secrets removed.

## Metrics

`GET /metrics` on the API address, in Prometheus text format. When `api.token` is set it
needs the same bearer token. The main series are `pgbackupgo_last_backup_timestamp_seconds`,
`pgbackupgo_backup_failures_total`, `pgbackupgo_slot_held_bytes`,
`pgbackupgo_wal_flushed_timestamp_seconds` and `pgbackupgo_test_restore_success`.

## Retention

- `keep_full = N` keeps the newest N full backups and everything built on them.
- `keep_days = D` keeps what a restore to any moment of the last D days needs. That
  includes the full backup taken before the window starts, so expect to hold a bit more
  than D days.
- With both, a backup is kept if either rule wants it. With neither, everything is kept.
- The newest full backup is never deleted.

## One writer per database

Backups and retention take a lock in the repository (`<db>/lock/`), so a second
`pgbackupgo run`, or a manual `backup` or `retention`, is refused while one is working.
The lock is released when the work ends or the service stops. After a crash or `kill -9`
it expires within 3 minutes. Restore, verify and list never need it. Keep the clocks of
machines that share a repository in sync (NTP).

The lock relies on conditional writes (AWS S3, Cloudflare R2, MinIO and local disk have
them). `doctor` says so if your store does not; run only one `pgbackupgo` per database then.

## Test restores

Each run restores the newest backup into a temporary directory, starts Postgres on a
free local port with every login refused, waits until WAL replay ends, then stops it and
deletes the directory. It needs:

- `pg_ctl` and `pg_controldata` of the same major version as the server (and
  `pg_combinebackup` for incremental chains);
- disk space for a full copy, and memory for a second, small Postgres (raise `MemoryMax`
  in the systemd unit);
- the program to run as a normal user, not root.

It shows that the files restore and Postgres opens them. It does not check your data.

## Backing up from a standby

Point `url` at a hot standby. Full backups and WAL streaming work; differential and
incremental backups need Postgres 17+ with `summarize_wal = on` on the standby. The
standby needs the same role, `pg_hba.conf` rule and slot settings as a primary.

- `mark` (named restore points) only works against the primary.
- A backup fails if the standby is promoted while it runs.
- `full_page_writes` must be on, on the primary.
- WAL in the repository is only as fresh as the standby's replay.

`doctor` detects a standby and repeats these. Try a
restore on your own setup before relying on it.
