# pgbackupgo

**Back up your existing Postgres by adding its URL. Get it back, to any second, with one command.**

A single Go binary for Postgres 15+. It uses the replication protocol, so nothing is
installed on the database server.

- **Full, differential and incremental backups** (diff/incr on Postgres 17+), plus
  **continuous WAL streaming**, so you can restore to any second.
- **Storage:** chunked, parallel, zstd-compressed, AES-256-GCM encrypted. Stored on S3,
  Cloudflare R2, MinIO or local disk.
- **Recovery that shows its plan first,** then leaves you one `pg_ctl start` from a running
  copy. Your original database is never touched.
- **Setup help:** `setup` prints the exact SQL to paste, and `doctor` tells you what to fix.
- **An HTTP API** to watch, trigger backups and run restores.

## Quick start

```sh
go install github.com/himanshusodha/pgbackupgo/cmd/pgbackupgo@latest
cp pgbackupgo.example.toml pgbackupgo.toml   # set your database URL and storage
pgbackupgo setup shop                        # SQL to run once on the database server
pgbackupgo doctor                            # check everything
pgbackupgo run                               # stream WAL + scheduled backups + API
```

## Getting data back

```sh
pgbackupgo restore-points shop                                        # what can I go back to?
pgbackupgo restore shop --time "2027-01-04 14:31:50" --dry-run        # what will it do?
pgbackupgo restore shop --time "2027-01-04 14:31:50" --to /restore/shop
pg_ctl -D /restore/shop -o "-p 5440" start                            # replays WAL, opens
```

Before a risky change, run `pgbackupgo mark shop before-migration`. Later you can use
`--name before-migration` instead of a time.

## How it works

```
 your Postgres ──replication──▶ pgbackupgo ──chunks (zstd + AES)──▶ S3 / R2 / disk
                                  │
          full + differential + incremental + continuous WAL
                                  │
 restore ◀── plan ── parallel download ── pg_combinebackup ── Postgres replays WAL
```

## Docs

- [Setup manual](docs/SETUP.md): install, prepare the server, run under systemd
- [HTTP API](docs/API.md)
- [Runbook: undo a mistake](docs/runbooks/undo-a-mistake.md)
- [Runbook: the server is gone](docs/runbooks/server-lost.md)
- [Architecture](docs/ARCHITECTURE.md): how the code works, in reading order

## Try it

```sh
./demo.sh    # menu: throwaway Postgres → back up → DROP TABLE → restore → compare
```

## Development

```sh
go test -race ./...                                   # unit tests
go test -tags integration ./test/integration -v       # end-to-end, needs Postgres binaries on PATH
```

## License

To be decided before the first release.
