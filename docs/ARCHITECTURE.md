# pgbackupgo architecture

Design for backing up existing Postgres databases up to many terabytes, and for making recovery
easy. Nothing here is implemented yet.

## 1. Goals

1. **Recovery is the product.** Backups exist to be restored. Every design choice is judged by how
   fast and how safely a user gets data back.
2. **Terabyte scale.** A 5 TB database must back up within a night and restore within hours, not
   days.
3. **Never lose acknowledged WAL.** Postgres is told data is safe only after storage confirms it.
4. **The repository is the source of truth.** With only the bucket and the encryption key, a fresh
   machine can restore everything. Local state is a cache.
5. **One binary.** No agents, daemons or runtimes beyond it.

## 2. Two ways to connect

| | **Remote mode** (URL only) | **Agent mode** (binary on the DB host or a standby) |
|---|---|---|
| Setup | Role with `REPLICATION` + `pg_hba.conf` line | Install binary, set `archive_command` (one restart) |
| Full backup | `BASE_BACKUP` over the replication protocol, one stream, server-side zstd (PG 15+) | Reads `PGDATA` files directly, many parallel readers |
| Differential / incremental | PG 17+: `BASE_BACKUP INCREMENTAL` using WAL summaries. PG < 17: not available, full + WAL only | Any version: page-level delta by page LSN |
| WAL | Streamed through a replication slot | `archive_command` push, asynchronous and parallel |
| Best for | Up to a few hundred GB, or when installing nothing on the server matters | Terabytes |

Agent mode can run on a **standby**, so the primary does no backup I/O at all.

## 3. Backup types

```
Sun        Mon   Tue   Wed   Thu   Fri   Sat   Sun
FULL ───── DIFF  DIFF  DIFF  DIFF  DIFF  DIFF  FULL ─── ...
  └── optional INCR every 6h between them ──┘
WAL ════════════════════════════════════════════════  (continuous)
```

| Type | Contains | Size | Restore needs |
|---|---|---|---|
| **Full** | Every data page | Whole DB (compressed) | Itself |
| **Differential** | Pages changed since the last **full** | Grows through the week | Full + this differential |
| **Incremental** | Pages changed since the last backup of **any** type | Small | Full + latest differential + every incremental after it |
| **WAL** | Every change, in order | All writes | Applied on top of any of the above, up to the chosen second |

**Default schedule for a TB-scale database:** weekly full, daily differential, incremental every 6
hours, continuous WAL. This keeps restore chains short: at most one full, one differential and
three incrementals, then WAL replay of under 6 hours.

**Why differentials and incrementals matter at this size:** replaying a week of WAL on a busy 5 TB
database can take longer than the restore itself. Block-level backups cut replay to hours or
minutes.

### How changed pages are found

- **Agent mode:** every 8 KB Postgres page header holds the LSN of its last change (`pd_lsn`). A page
  with `pd_lsn` newer than the reference backup's start LSN has changed. Files whose size and
  modification time are unchanged are skipped without reading.
- **Remote mode, PG 17+:** Postgres tracks changed blocks itself (`summarize_wal = on`).
  pgbackupgo sends the previous backup's manifest, and Postgres streams only changed blocks.

### Consistency

A backup runs between `pg_backup_start()` and `pg_backup_stop()` (agent) or inside `BASE_BACKUP`
(remote). Copied pages may be mid-write ("torn"). That's expected: WAL from the backup's start LSN to
its stop LSN repairs them on restore. That's why **WAL streaming always starts before the first
backup**, and a backup is marked usable only once its WAL range is stored.

## 4. Data pipeline

```
 reader(s) ─▶ chunker ─▶ hash ─▶ compress ─▶ encrypt ─▶ uploader(s) ─▶ storage
  files or     8-64 MB    SHA-256  zstd       AES-256-GCM  multipart,
  tar stream   chunks                          per chunk   parallel, retried
                                  │
                          manifest entry per chunk
```

- **Parallel everywhere.** N readers, M compressors, K uploaders, with bounded queues so memory stays
  flat (about 1-2 GB regardless of database size).
- **Resumable.** Progress is checkpointed per chunk. A 6-hour backup that fails at hour 5 resumes at
  hour 5.
- **Throttled.** Read rate and upload bandwidth limits, with optional time windows, so production
  I/O isn't starved.
- **Verified in flight.** Each chunk's hash is checked after upload. If the database has
  `data_checksums` on, page checksums are checked while reading.

### Rough throughput (estimates, to be measured)

| 1 TB database | Bottleneck | Time |
|---|---|---|
| Agent full, local NVMe, 10 Gbps, 3:1 compression | Disk read ~1 GB/s | ~20-30 min |
| Agent full, 1 Gbps link | Network, ~330 GB compressed | ~45-60 min |
| Remote full (single stream, server zstd) | One connection | ~1-3 h |
| Daily differential (~5% changed) | Reading, or skipped files | minutes |

## 5. Repository layout

```
s3://bucket/pgbackupgo/
  repo.json                          format version, encryption key id
  locks/                             one writer per database at a time
  shop/
    backups/
      20270103T020000F/              F = full
        manifest.json.enc
      20270104T020000D/              D = differential (parent: 20270103T020000F)
      20270104T080000I/              I = incremental  (parent: 20270104T020000D)
    chunks/ab/cd/abcd…               content-addressed, shared between backups
    wal/00000001/000000010000000A000000F3.zst.enc
    wal/00000002.history             timeline history after a failover or restore
    restore-points.json              named points ("before-migration-42")
```

**Manifest** (per backup): type, parent backup, start and stop LSN, timeline, start and end time,
Postgres version and system identifier, then every file with its chunks, page ranges, sizes and
hashes.

**Content-addressed chunks** mean an unchanged chunk is stored once, no matter how many backups
reference it.

## 6. WAL

- **Remote mode:** a replication slot (`pgbackupgo_<name>`) keeps WAL on the server until
  pgbackupgo confirms it is stored. Partial segments are flushed every 60 s, so typical data loss on
  a total server loss is under a minute.
- **Agent mode:** `archive_command = 'pgbackupgo wal-push %p'` hands off to a local spool. A
  background process uploads in parallel and returns to Postgres quickly, so archiving never blocks
  commits on a busy server.
- **Disk safety:** `doctor` requires `max_slot_wal_keep_size` to be set, and lag alerts fire long
  before the server's disk fills.
- **Timelines:** after a failover or a restore, Postgres starts a new timeline. History files are
  stored so restores follow the correct branch of history.

## 7. Recovery: designed to be easy

Recovery is where people are under pressure. Every recovery command explains what it will do before
doing it.

### 7.1 Find the moment

```bash
pgbackupgo restore-points shop
```
```
recovery window: 2026-12-27 02:00:00 → 2027-01-04 14:31:58 (WAL lag 2s)
named points:
  2027-01-04 11:00:02  before-migration-42
backups:
  2027-01-04 08:00  INCR   12 GB
  2027-01-04 02:00  DIFF   61 GB
  2027-01-03 02:00  FULL  1.4 TB
```

- **Named restore points:** `pgbackupgo mark shop before-migration-42` calls
  `pg_create_restore_point`. Run it before deploys and migrations.
- *Later:* find the time of a `DROP TABLE` or a mass `DELETE` by decoding WAL, so the user doesn't
  have to guess.

### 7.2 See the plan

```bash
pgbackupgo restore shop --time "2027-01-04 14:32:00" --to docker --dry-run
```
```
plan:
  1. FULL 2027-01-03 02:00   1.4 TB  (download 470 GB compressed)
  2. DIFF 2027-01-04 02:00    61 GB
  3. INCR 2027-01-04 08:00    12 GB
  4. WAL  08:00 → 14:32:00   ~38 GB
target: new Docker container, Postgres 17, port 5440
needs 1.5 TB free disk (available: 2.1 TB)
estimated time: ~1h40m at 1 Gbps
```

### 7.3 Restore

```
plan ─▶ parallel download ─▶ assemble pages ─▶ recovery settings ─▶ start Postgres ─▶ verify
         (K workers)         full, then diff,   restore_command =     replays WAL to
                             then incrs on top   pgbackupgo wal-fetch  target, promotes
```

- **Targets:** a new Docker container (easiest), an empty data directory (bare metal), or
  `--delta` into an existing data directory, fetching only files that differ. Delta restore turns a
  multi-hour TB restore into minutes when most data is unchanged.
- **Always into a new place by default.** The broken database is left as it is, for comparison and
  for safety.
- **Prefetching WAL:** WAL segments are downloaded ahead of replay in parallel, so replay is
  limited by Postgres, not the network.
- **After restore:** the database is started, checked (connects, catalog readable, row counts on
  chosen tables), and the connection string is printed.

### 7.4 Recover one table

```bash
pgbackupgo recover-table shop public.orders --time "2027-01-04 14:32:00" --into-live --as orders_restored
```

1. Restore into a temporary container at that time. For TB databases, only the files belonging to
   that table and the system catalogs are fetched. Every other file is created as an empty sparse
   file so Postgres can start and replay WAL (the technique pgBackRest uses for restoring selected
   databases). Doing this per table, not just per database, needs a prototype to prove it before
   we promise it.
2. Copy the table out, and load it into the live database under a new name.
3. Remove the temporary container.

The user compares `orders_restored` with `orders` and fixes the data. Nothing live is overwritten.

### 7.5 Clone

```bash
pgbackupgo clone shop --time "2027-01-04 09:00" --to docker --name shop-staging
```

A point-in-time copy for staging, debugging or reports, from backups, with no load on production.

### 7.6 Runbooks

`docs/runbooks/` has step-by-step guides for the emergencies people actually have: dropped table,
bad migration, deleted rows, server lost, disk full, ransomware, and moving to a new server.

## 8. Retention and garbage collection

- Policy per database, e.g. keep 2 fulls, 7 days of differentials and incrementals, and all WAL
  needed to restore to any point in that window.
- A backup is deleted only when nothing depends on it: no differential or incremental has it as a
  parent, and it's outside the window.
- Chunks and WAL no longer referenced by any kept backup are deleted afterwards, under the repo lock.
- Optional **object lock** (S3 / R2 immutability) so backups can't be deleted by a compromised
  server. This is the ransomware defence.

## 9. Verification

Restoring a multi-terabyte database every day is too expensive, so verification is tiered:

| How often | Check |
|---|---|
| Every backup | Chunk hashes after upload, manifest complete, WAL range present |
| Daily | Re-read a random sample of chunks from storage and verify hashes |
| Daily | WAL continuity: no missing segment across the whole window |
| Weekly (configurable) | **Full test restore** of the latest chain into a temporary container, WAL replay, sanity queries |

Every result is recorded and alerted on, and shown in `pgbackupgo status`.

## 10. Operations

- `pgbackupgo run` starts everything for all configured databases: WAL streaming, the scheduler,
  retention and verification.
- Prometheus metrics: backup age, duration, size, WAL lag, slot retained bytes, last test restore.
- Alerts to webhook, Slack or email.
- Runs as a systemd service or a container.

## 11. How much code

Estimates in lines of Go:

| Area | Lines |
|---|---|
| CLI, config, local catalog, logging, metrics | ~2,000 |
| Storage backends (S3, GCS, Azure, local; multipart, retries) | ~2,500 |
| Pipeline: chunking, hashing, zstd, AES-GCM, throttling | ~1,500 |
| Replication protocol: slots, `BASE_BACKUP`, tar parsing, WAL stream | ~2,500 |
| Agent mode: backup start/stop, parallel file walk, page-LSN delta | ~2,500 |
| Repository: manifests, layout, locks, content-addressed chunks | ~2,000 |
| Backup orchestration: full, differential, incremental, resume | ~2,500 |
| WAL push/fetch, async spool, timelines | ~1,500 |
| Restore: plan, parallel fetch, assembly, recovery config, targets, delta | ~3,500 |
| Table recovery, clone, restore points | ~1,500 |
| Retention, garbage collection, object lock | ~1,500 |
| Verification and test restores | ~1,500 |
| Scheduler, status, doctor, setup, notifications | ~2,000 |
| **Product code** | **~27,000** |
| Tests (unit + integration against real Postgres 14-18 and S3) | ~12,000 |
| **Total** | **~39,000** |

The hard part isn't the line count. It's correctness under failure: crashes mid-backup, network
drops, failovers and timelines, and restores that must work the first time. Tests take roughly as
long to write as the code.

## 12. Build order

| Milestone | Scope | Done when |
|---|---|---|
| **M1** | Remote mode: WAL streaming + full backup to S3/local; restore into Docker to a given time | Drop a table, restore to one second before, data is back |
| **M2** | `setup`, `doctor`, `status`, restore plan, restore points, scheduler, retention | A new user goes from install to first verified backup in 10 minutes |
| **M3** | Agent mode: parallel full backup, page-level differential and incremental, resume | A 1 TB test database backs up fully and daily within targets |
| **M4** | PG 17 incremental over the replication protocol | Remote differentials on PG 17+ |
| **M5** | Table recovery, clone, delta restore | One table recovered from a 1 TB backup without a full restore |
| **M6** | Verification tiers, test restores, object lock, alerts, runbooks | 1.0 |

## 13. Folder map

Few packages to start with. Steps like full vs. delta, or S3 vs. GCS, are files inside one package,
and a package is split only when it grows too big.

```
cmd/pgbackupgo/        main and subcommands
internal/
  config/              config file, env, flags
  pg/                  connections, replication protocol, agent mode (pg_backup_start/stop)
  backup/              full, differential, incremental, orchestration, resume
  wal/                 WAL streaming, archive push, fetch for restore
  pipeline/            chunking, hashing, compression, encryption, throttling
  storage/             one interface; s3.go, local.go first, then gcs.go, azure.go
  repo/                manifests, bucket layout, locks, retention and garbage collection
  restore/             restore points, plan, fetch, assemble, recovery, Docker target, table, clone
  verify/              checksum checks, WAL continuity, test restores
  doctor/              setup instructions and checks
  daemon/              `run`: scheduler, status, metrics, alerts
docs/
  ARCHITECTURE.md
  runbooks/            emergency guides
test/integration/      tests against real Postgres and S3
.github/workflows/     CI
```
