# pgbackupgo

**Back up your existing Postgres by adding its URL. Get it back, to any second, with one command.**

> Status: design stage. Nothing is implemented yet.

## What it is

A single Go binary that backs up Postgres databases you already run, from gigabytes to many
terabytes, and makes recovery simple when something goes wrong.

**Backup**
- **Full, differential and incremental backups**, plus **continuous WAL** (the transaction log),
  so you can restore to any second in your retention window.
- Works from just a **connection URL** (streaming replication), or with an **agent** on the
  database server for the fastest multi-terabyte backups.
- Parallel, compressed, encrypted, resumable. Throttled so production isn't slowed down.
- Stores to S3, Cloudflare R2, Google Cloud Storage, Azure Blob or local disk.

**Recovery**
- `pgbackupgo restore-points shop` lists every moment you can go back to.
- `pgbackupgo restore shop --time "…" --to docker` gives a running copy at that second.
- `pgbackupgo recover-table shop orders --time "…"` brings back **one table** without
  replacing the whole database.
- Every restore shows a **plan first**: which backups, how much data, how long it will take.
- **Scheduled test restores** prove your backups actually work before you need them.

**Setup**
- `pgbackupgo setup` prints the exact SQL and config lines to paste. `pgbackupgo doctor` checks
  everything and tells you what to fix.

## How it works

```
 your Postgres ──replication URL or agent──▶ pgbackupgo ──▶ S3 / R2 / GCS / Azure / disk
                                                │
             full + differential + incremental + continuous WAL
                                                │
  restore ◀── pick a time ── plan ── parallel download ── replay WAL ── running Postgres
```

## Docs

- [Architecture](docs/ARCHITECTURE.md): backup types, terabyte-scale design,
  storage format, recovery flows, code size.

## License

To be decided before the first release.
