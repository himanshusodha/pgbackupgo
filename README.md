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

## Install

Download a binary from the releases page, build the image with the
[Dockerfile](Dockerfile), or use Go as below. `pgbackupgo version` says what you run.

## Quick start

```sh
go install github.com/himanshusodha/pgbackupgo/cmd/pgbackupgo@latest
cp pgbackupgo.example.toml pgbackupgo.toml   # set your database URL and storage
pgbackupgo setup shop                        # SQL to run once on the database server
pgbackupgo doctor                            # check everything
pgbackupgo run                               # stream WAL + scheduled backups + API
```

## Setup: Postgres in Docker, backups in S3

A worked setup: Postgres 17 in a container, `pgbackupgo` on the same host under
systemd, backups in a private S3 bucket. [docs/SETUP.md](docs/SETUP.md) explains each
option; this page is the exact order of steps.

Replace everything in `<angle brackets>`. Never commit real keys or passwords.

### 1. Bucket and a key that can only use it

Run these with an admin AWS login on your own machine. The admin login never goes
to the server. Do not put a root or admin key in the backup config.

```sh
B=<bucket-name>; R=<region>

aws s3api create-bucket --bucket $B --region $R \
  --create-bucket-configuration LocationConstraint=$R      # omit this line for us-east-1
aws s3api put-public-access-block --bucket $B --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws s3api put-bucket-versioning --bucket $B --versioning-configuration Status=Enabled
aws s3api put-bucket-lifecycle-configuration --bucket $B --lifecycle-configuration '{"Rules":[
  {"ID":"expire-old-versions","Status":"Enabled","Filter":{},
   "NoncurrentVersionExpiration":{"NoncurrentDays":14},
   "Expiration":{"ExpiredObjectDeleteMarker":true},
   "AbortIncompleteMultipartUpload":{"DaysAfterInitiation":7}}]}'

aws iam create-user --user-name <backup-user>
aws iam put-user-policy --user-name <backup-user> --policy-name backup-bucket-only \
  --policy-document '{"Version":"2012-10-17","Statement":[
    {"Effect":"Allow","Action":["s3:ListBucket","s3:GetBucketLocation","s3:ListBucketMultipartUploads"],
     "Resource":"arn:aws:s3:::<bucket-name>"},
    {"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject",
     "s3:AbortMultipartUpload","s3:ListMultipartUploadParts"],
     "Resource":"arn:aws:s3:::<bucket-name>/*"}]}'
aws iam create-access-key --user-name <backup-user>
```

Versioning means a deleted backup can be recovered for 14 days: this key cannot
delete old versions.

### 2. Install on the server

```sh
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -o pgbackupgo ./cmd/pgbackupgo
scp pgbackupgo <server>:/usr/local/bin/pgbackupgo
```

On the server:

```sh
useradd --system --home-dir /var/lib/pgbackupgo --shell /usr/sbin/nologin pgbackupgo
install -d -m 700 -o pgbackupgo -g pgbackupgo /var/lib/pgbackupgo
```

`/etc/pgbackupgo.env` (owner root, mode 600):

```sh
PMS_BACKUP_PASSWORD=<long random password>
PGBACKUPGO_ENCRYPTION_KEY=<output of: pgbackupgo keygen>
PGBACKUPGO_API_TOKEN=<long random token>
AWS_ACCESS_KEY_ID=<from step 1>
AWS_SECRET_ACCESS_KEY=<from step 1>
```

**Copy the encryption key into a password manager now.** Without it the backups
cannot be opened.

`/etc/pgbackupgo.toml`:

```toml
[repo]
type = "s3"
encryption_key = "${PGBACKUPGO_ENCRYPTION_KEY}"

[repo.s3]
endpoint   = "s3.<region>.amazonaws.com"
bucket     = "<bucket-name>"
prefix     = "<app>"
region     = "<region>"
access_key = "${AWS_ACCESS_KEY_ID}"
secret_key = "${AWS_SECRET_ACCESS_KEY}"

[backup]
chunk_size_mb = 32
workers = 2
fast_checkpoint = true

[api]
listen = "127.0.0.1:7480"
token = "${PGBACKUPGO_API_TOKEN}"

[[database]]
name = "<app>"
url  = "postgres://pgbackup:${PMS_BACKUP_PASSWORD}@127.0.0.1:<published-port>/postgres?sslmode=disable"
full_every = "168h"
diff_every = "24h"
incr_every = "6h"
keep_full = 2
partial_flush = "10s"
```

`sslmode=disable` is only for a connection that never leaves the host. Use
`require` or stronger otherwise.

### 3. Prepare Postgres (reload only, no restart)

In `psql` as a superuser:

```sql
CREATE ROLE pgbackup WITH LOGIN REPLICATION PASSWORD '<same as PMS_BACKUP_PASSWORD>';
GRANT EXECUTE ON FUNCTION pg_create_restore_point(text) TO pgbackup;
ALTER SYSTEM SET max_slot_wal_keep_size = '5GB';  -- caps disk use if the tool stops
ALTER SYSTEM SET summarize_wal = on;              -- incremental backups, Postgres 17+
```

A host connecting to a published Docker port appears to Postgres as the **Docker
network gateway**, not `127.0.0.1`. Find it and allow only that address:

```sh
docker inspect <container> --format '{{range .NetworkSettings.Networks}}{{.Gateway}}{{end}}'
```

Add to `pg_hba.conf` (keep a copy of the file first), then
`SELECT pg_reload_conf();`:

```
host replication pgbackup <gateway>/32 scram-sha-256
```

### 4. Check, then run as a service

```sh
set -a; . /etc/pgbackupgo.env; set +a
pgbackupgo --config /etc/pgbackupgo.toml doctor <app>
```

`/etc/systemd/system/pgbackupgo.service`:

```ini
[Unit]
Description=pgbackupgo
After=network-online.target docker.service
Wants=network-online.target

[Service]
User=pgbackupgo
Group=pgbackupgo
Environment=HOME=/var/lib/pgbackupgo
EnvironmentFile=/etc/pgbackupgo.env
ExecStart=/usr/local/bin/pgbackupgo --config /etc/pgbackupgo.toml run
Restart=always
RestartSec=10
Nice=10
MemoryMax=1G
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true
ReadWritePaths=/var/lib/pgbackupgo

[Install]
WantedBy=multi-user.target
```

```sh
systemctl daemon-reload && systemctl enable --now pgbackupgo
```

### 5. Is it working?

```sh
set -a; . /etc/pgbackupgo.env; set +a
pgbackupgo --config /etc/pgbackupgo.toml restore-points <app>
pgbackupgo --config /etc/pgbackupgo.toml verify <app> --deep
```

Healthy: `WAL stored up to ... updated` shows seconds ago, and the newest backup
is from today or yesterday. Times are UTC. Set up [alerts](docs/OPERATIONS.md) to be
told about failures. A tool that is not running cannot alert, so also monitor that
it is up (for example by scraping `/metrics`).

### 6. Practice restore (do this before you rely on it)

The restored files go to a new folder; the live database is not touched.

```sh
set -a; . /etc/pgbackupgo.env; set +a
T=/var/lib/pgbackupgo-restore-test
install -d -m 700 -o pgbackupgo -g pgbackupgo $T
runuser -u pgbackupgo --preserve-environment -- \
  pgbackupgo --config /etc/pgbackupgo.toml restore <app> --to $T/data

docker run -d --name restore-test --shm-size 256m \
  --user $(id -u pgbackupgo):$(id -g pgbackupgo) --env-file /etc/pgbackupgo.env -e HOME=/tmp \
  -v $T:$T \
  -v /usr/local/bin/pgbackupgo:/usr/local/bin/pgbackupgo:ro \
  -v /etc/pgbackupgo.toml:/etc/pgbackupgo.toml:ro \
  -v /etc/ssl/certs:/etc/ssl/certs:ro \
  --entrypoint postgres postgres:17 -D $T/data

docker logs restore-test        # wait for "ready to accept connections"
```

Compare a few row counts with the live database, then remove the copy (it holds
real data): stop and remove the `restore-test` container, and delete the
`pgbackupgo-restore-test` folder.

#### "recovery aborted because of insufficient parameter settings"

The copy's `max_connections` (or `max_worker_processes`, `max_wal_senders`,
`max_prepared_transactions`, `max_locks_per_transaction`) is lower than the
source's. This happens when the live server gets the setting from its **command
line** (a compose file), which is not in the data directory. Pass the same value
to the copy, for example add `-c max_connections=330` after `-D $T/data`.

Check the source with:

```sql
SELECT name, setting, source FROM pg_settings
WHERE name IN ('max_connections','max_worker_processes','max_wal_senders',
               'max_prepared_transactions','max_locks_per_transaction');
```

### Stopping or removing

```sh
systemctl disable --now pgbackupgo
```

A stopped tool leaves its replication slot, so Postgres keeps WAL for it (up to
`max_slot_wal_keep_size`). If it will not run again, drop the slot (after stopping
the service; it asks you to confirm, or pass `--yes`):

```sh
pgbackupgo --config /etc/pgbackupgo.toml slot drop <app>
```

## Getting data back

```sh
pgbackupgo restore-points shop                                        # what can I go back to?
pgbackupgo restore shop --time "2027-01-04 14:31:50" --dry-run        # what will it do?
pgbackupgo restore shop --time "2027-01-04 14:31:50" --to /restore/shop
pg_ctl -D /restore/shop -o "-p 5440" start                            # replays WAL, opens
```

Or let `restore` start it and wait until it is open (needs the Postgres programs of the
same major version):

```sh
pgbackupgo restore shop --to /restore/shop --start --port 5440
```

Once the restored copy is open, the restore settings are removed from its
`postgresql.auto.conf`.

**Secrets.** Postgres fetches WAL by running `pgbackupgo wal-fetch`, so it must be able
to reach the repository too. If the encryption key or S3 keys are only in environment
variables, start Postgres with those variables (`--start` does this for you), or keep
them in files that the Postgres user can read:

```toml
[repo]
encryption_key_file = "/etc/pgbackupgo.key"
[repo.s3]
access_key_file = "/etc/pgbackupgo.s3-access"
secret_key_file = "/etc/pgbackupgo.s3-secret"
```

When the repository cannot be read, recovery now stops with an error. Fix the cause and
start Postgres again.

**Tablespaces** are restored to `<dir>-tablespaces/<oid>` unless you say otherwise with
`--tablespace-mapping /old/path=/new/path` (repeatable). A restore never writes to the
old location unless you map it there.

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
- [Operations: alerts, metrics, retention, test restores](docs/OPERATIONS.md)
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

[Apache-2.0](LICENSE). See [CONTRIBUTING.md](CONTRIBUTING.md).
