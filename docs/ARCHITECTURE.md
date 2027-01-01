# pgbackupgo architecture

How pgbackupgo works, for people who want to read or change the code. For using it, see
[SETUP.md](SETUP.md).

## 1. Goals

1. **Recovery is the product.** Backups exist to be restored. Every restore shows a plan
   first, never touches the original database, and ends with one `pg_ctl start`.
2. **Never lose acknowledged WAL.** Postgres is told WAL is safe only after the repository
   has stored it. Until then, the replication slot keeps it on the server.
3. **The repository is the source of truth.** With only the bucket and the encryption key, a
   fresh machine can list and restore everything. pgbackupgo keeps no local database.
4. **Terabyte scale with flat memory.** Data streams through fixed-size chunks with bounded
   parallelism. Memory use does not grow with database size.
5. **One binary, a URL, nothing installed on the database server.**
6. **Code a newcomer can read.** It uses the standard library plus four dependencies: pgx,
   minio-go, zstd and toml. There are no frameworks and no code generation.

## 2. Big picture

```
           ┌──────────────────────── pgbackupgo run ────────────────────────┐
 Postgres  │  wal.Streamer ──────┐                                          │
 (replica- │  (one per database) │                                          │
  tion     │                     ├──▶ pipeline ──▶ storage ──▶ S3 / R2 / disk
  protocol)│  scheduler ─▶ backup┘   zstd + AES      (local, s3)            │
           │                                                                │
           │  HTTP API ─▶ jobs ─▶ backup / restore / verify                 │
           └────────────────────────────────────────────────────────────────┘

 restore: repo ─▶ plan ─▶ download chain ─▶ (pg_combinebackup) ─▶ data dir
          ─▶ pg_ctl start ─▶ Postgres calls `pgbackupgo wal-fetch` per segment ─▶ promote
```

Everything talks to Postgres over the **replication protocol**, the same one standbys use.
That is why a URL for a role with `REPLICATION` is all pgbackupgo needs.

## 3. Code map (read in this order)

| Package | What it does |
| --- | --- |
| `internal/storage` | `Store` interface (Put/Get/Exists/List/Delete). Local disk (atomic temp file and rename) and S3. |
| `internal/pipeline` | `Codec`: zstd, then optional AES-256-GCM, behind a 5-byte header. `ChunkWriter` splits a stream into chunks and uploads them in parallel. `Download` puts them back in order and checks SHA-256. |
| `internal/config` | Loads `pgbackupgo.toml`, applies defaults, validates. |
| `internal/repo` | Repository layout: backup manifests, WAL objects, status, restore points. WAL file names and LSNs. Retention. |
| `internal/pg` | Replication connections, `IDENTIFY_SYSTEM`, slots, and the `BASE_BACKUP` stream parser. |
| `internal/backup` | One backup: pick the parent, run `BASE_BACKUP`, stream each tar into chunks, write `backup.json` last. |
| `internal/wal` | `Streamer`: continuous WAL via a slot, cut into 16 MB segments. `Fetch`: what `restore_command` calls. |
| `internal/restore` | `MakePlan`: choose the backup chain for a target. `Execute`: download, combine, write the recovery config. `Points`, `Mark`. |
| `internal/verify` | Check chunks (presence, or full hash) and WAL continuity. |
| `internal/doctor` | Readiness checks with fixes, and the one-time setup text. |
| `internal/daemon` | `pgbackupgo run`: streamers, scheduler, background jobs, HTTP API, WAL watch, metrics. |
| `internal/lock` | The repository lock: numbered objects created with a conditional write, renewed, expiring. |
| `internal/notify` | Webhook alerts, with secrets removed. |
| `internal/pgserver` | Starts and stops a restored copy with the local Postgres programs. |
| `internal/testrestore` | Restore the newest backup, start it, clean up. |
| `cmd/pgbackupgo` | The CLI: flag parsing and output formatting only. |

## 4. Backups

| Type | Contains | Parent | Postgres |
| --- | --- | --- | --- |
| **Full** | every data file | none | 15+ |
| **Differential** | blocks changed since the last **full** | last full | 17+, `summarize_wal = on` |
| **Incremental** | blocks changed since the last backup of **any** type | last backup | 17+, `summarize_wal = on` |

**How a backup runs** (`backup.Run`):

1. Open a replication connection and read the system id, timeline and version.
2. For diff/incr, find the parent and send its `backup_manifest` with `UPLOAD_MANIFEST`.
   Postgres uses its WAL summaries to send only changed blocks.
   - **No parent yet** (for example, the first run): take a full backup and log why.
   - **Postgres 15/16, or `summarize_wal` off:** fail with the fix. Taking a silent full
     backup every few hours instead would be an expensive surprise. `doctor` warns about
     this too.
3. `BASE_BACKUP (WAL true, MANIFEST yes, CHECKPOINT fast|spread, INCREMENTAL?)`. Postgres 15+
   sends one CopyOut stream. Messages typed `n` start a new archive, `d` carry data, `m`
   start the manifest and `p` report progress (`pg/basebackup.go`).
4. Each archive streams straight into a `ChunkWriter`. Nothing is buffered beyond
   `workers × chunk_size`.
5. **`backup.json` is written last.** A backup folder without it is incomplete, is ignored
   everywhere, and is deleted by retention after 24 hours.

`WAL true` makes every backup **self-contained**: the WAL needed to make it consistent is
inside `base.tar`. So a backup restores even if WAL streaming was never running. Streaming
adds the ability to go to any later second.

**Restore chains.** A diff/incr cannot be restored alone. `repo.Chain` walks parents back to
a full. Restore downloads each backup of the chain and merges them with `pg_combinebackup`
(it ships with Postgres 17).

## 5. WAL streaming (`wal/streamer.go`)

```
START_REPLICATION SLOT pgbackupgo_<db> PHYSICAL <segment start>
   XLogData ──▶ segmentBuffer ──(segment full)──▶ PutWAL ──▶ SaveStatus ──▶ ack flush LSN
   every partial_flush: upload unfinished segment as <name>.partial
```

- **The slot is the safety net.** It is created with `RESERVE_WAL`. Postgres keeps every
  segment until pgbackupgo acknowledges it. The flush LSN sent back is only ever the end of
  what the repository has **stored**. Crash at any point and streaming restarts from the
  slot's `restart_lsn`, at the start of that segment. Re-uploading a segment is harmless.
- **Partial segments.** A quiet server may take hours to fill 16 MB. Every `partial_flush`
  (default 10 s), the unfinished segment is uploaded zero-padded as `<name>.partial`. That
  bounds data loss on total server loss. `wal-fetch` falls back to `.partial` when the full
  segment isn't there. Retention deletes a partial once its full segment exists.
- **Timelines.** After a failover or a restore, the server moves to a new timeline. The
  streamer stores `<tli>.history` files. When the server ends a timeline (CopyDone), it
  reconnects and continues on the new one.
- **Reconnects** back off from 1 s to 30 s. `Status()` exposes the state, the LSNs and the
  last error to the API.

## 6. Storage format

Every object goes through `pipeline.Codec`:

```
"PGB1" | flags (bit 0 = encrypted) | zstd data                  (unencrypted)
"PGB1" | flags | 12-byte nonce | AES-256-GCM(zstd data)         (encrypted)
```

GCM authenticates every object, so a wrong key or tampered data fails loudly
(`ErrWrongKey`) instead of restoring garbage. The manifest records each chunk's SHA-256 of
the *plain* data. `Download` and `verify --deep` check it.

## 7. Repository layout

```
<db>/backups/<id>/backup.json          manifest (written last = backup complete)
<db>/backups/<id>/base.tar/000000      chunks of the data directory tar
<db>/backups/<id>/backup_manifest/000000  Postgres' own manifest (parent of the next incr)
<db>/wal/000000010000000A000000F3      WAL segment
<db>/wal/000000010000000A000000F4.partial
<db>/wal/00000002.history              timeline history
<db>/status.json                       streaming progress (flushed LSN and time)
<db>/restore-points.json               named points from `mark`
<db>/lock/000000000007.json            who may back up or delete right now
<db>/test-restore-lock/…               same, for scheduled test restores
<db>/test-restore.json                 outcome of the last test restore
```

Backup IDs sort by time, and the last letter is the type: `20270104T020000F`, `…D`, `…I`.
`backup.json` holds:

- type and parent
- start/stop LSN and timeline
- start/stop time
- Postgres version, system id, segment size
- tablespaces (object id and location on the server)
- every archive with its chunks (key, size, stored size, SHA-256)

## 8. Restore (`restore/`)

1. **Plan** (`MakePlan`, also `--dry-run` and `POST /restore-plan`).
   - Choose the newest backup that finished **before** the target. A named target is
     resolved through `restore-points.json`.
   - Refuse targets before the first backup, or after the stored WAL.
   - List the chain, download size and disk needed.
2. **Execute.** Requires an empty or new directory.
   - A single full backup is extracted straight from the chunk stream into the directory.
   - A chain is extracted into `<dir>.parts/NN-<id>`, merged with `pg_combinebackup`, and the
     parts are removed.
3. **Recovery config.** Append to `postgresql.auto.conf`:
   - `restore_command = 'pgbackupgo --config … wal-fetch <db> %f %p'`
   - `recovery_target_time` or `recovery_target_name`
   - `recovery_target_action = 'promote'`
   - `recovery_end_command = 'pgbackupgo recovery-done .'`, which removes these lines
     once recovery is over

   Then create `recovery.signal` (and remove `standby.signal`, if the backup came from a
   standby).

   Tablespaces are unpacked outside the data directory, linked from `pg_tblspc`, and
   `tablespace_map` is rewritten to the new places.

   `wal-fetch` exits 1 only when a file is not stored. Any other failure exits 126, so
   Postgres stops with an error instead of taking it for the end of WAL.
4. **The user starts Postgres.** It fetches WAL segment by segment through pgbackupgo,
   replays up to the target, and promotes itself to a normal writable database on a new
   timeline.

Restoring to a new directory and port is deliberate. The damaged original stays available
until the user decides.

## 9. Scheduling, retention, verification

- **Scheduler** (`daemon/scheduler.go`). Once a minute, `nextBackup` decides which backup is
  due, from the backups in the repository alone. That makes it restart-safe: a backup missed
  while the daemon was down runs when it comes back.
  - no full yet → full
  - `full_every` passed → full
  - `diff_every` since the last full or diff → diff
  - `incr_every` since the last backup → incr

  A failing database is retried after 10 minutes, not every tick.
- **Jobs** (`daemon/jobs.go`). Backups and restores for one database are exclusive
  (`409 Conflict` over the API). Jobs are in memory only. The repository is the record.
- **Retention** (`repo/retention.go`), after every backup when `keep_full` or `keep_days` is
  set. It keeps what either rule wants (always the newest full), then deletes:
  - older backups, newest first, so a crash never leaves an orphaned child
  - WAL older than the oldest kept backup's start
  - partials whose full segment exists
  - incomplete backups older than a day
- **Verify.** The quick check confirms every chunk exists. The deep check downloads and
  hashes every chunk. Both report gaps in WAL between the oldest backup and the newest
  segment.

## 10. HTTP API

See [API.md](API.md). It is built on Go's `net/http` `ServeMux` patterns, with an optional
bearer token compared in constant time. Long operations return `202` and a job to poll.

## 11. Tests

- **Unit tests** (`go test -race ./...`) cover:
  - codec round trips and wrong keys
  - chunking edge cases (empty stream, exact multiples)
  - WAL naming and segment buffering
  - retention plans and restore planning
  - the scheduler decision table
  - the API (via `httptest`)
  - verify detecting missing and corrupt chunks
- **End-to-end tests** (`go test -tags integration ./test/integration`) start real Postgres
  clusters with `initdb`/`pg_ctl`:
  - stream WAL, back up, write more, record a time, `DROP TABLE`, deep-verify, restore to the
    time, start the copy, and check every row is back (including rows only in WAL)
  - full → incr → incr and full → diff restores merged with `pg_combinebackup`

  CI runs them against Postgres 15, 17 and 18.

## 12. Limits and roadmap

Not supported yet, in rough priority order:

- **Resumable backups.** A backup that fails restarts from the beginning.
- **Agent mode.** Would run on the database host, or a standby, and read `PGDATA` with many
  parallel readers. That means faster multi-TB fulls and incrementals on any version.
- **recover-table.** Would restore into a temporary instance and copy one table back.
- **Content-addressed chunks.** Would deduplicate data across full backups.
- **Postgres 14 and older.** Their `BASE_BACKUP` protocol is different.
