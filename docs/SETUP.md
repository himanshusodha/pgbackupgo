# Setting up pgbackupgo

This takes about 15 minutes. You need:

- **Postgres 15 or newer.** Use 17+ for differential and incremental backups.
- **A machine to run pgbackupgo** that can reach the database on its port (usually 5432).
  This can be a small VM next to the database, or the database server itself.
- **Somewhere to store backups:** an S3-compatible bucket, or a local or mounted directory.
  Sending backups to a different machine or cloud from the database is strongly recommended.
- **The Postgres server binaries (same major version) on the machine that restores.**
  pgbackupgo uses `pg_combinebackup` to merge incremental backups, and you start the
  restored database with `pg_ctl`.

## 1. Install

```sh
go install github.com/himanshusodha/pgbackupgo/cmd/pgbackupgo@latest
# or build from source:
git clone https://github.com/himanshusodha/pgbackupgo && cd pgbackupgo
go build -o /usr/local/bin/pgbackupgo ./cmd/pgbackupgo
```

## 2. Write the config

```sh
cp pgbackupgo.example.toml pgbackupgo.toml
pgbackupgo keygen           # prints an encryption key
```

Edit `pgbackupgo.toml`: set the repository, paste the key (or export it as
`PGBACKUPGO_ENCRYPTION_KEY`), and add one `[[database]]` block per server. Every option is
explained in the example file.

> **Store a copy of the encryption key away from the backups** (a password manager, for
> example). If the key is lost, the backups cannot be restored by anyone.

## 3. Prepare the database server (once)

```sh
pgbackupgo setup shop --backup-host 203.0.113.10
```

This prints the exact steps for your server, filled in with your user name and IP:

1. **Create a role with `REPLICATION`.** It does not need to be a superuser.
2. **Add a `pg_hba.conf` line** so the role can connect for replication from the backup
   machine, then reload Postgres.
3. **Set `max_slot_wal_keep_size`.** pgbackupgo uses a replication slot, so the server keeps
   any WAL pgbackupgo has not stored yet. If pgbackupgo stops for days, that WAL piles up on
   the server's disk. This setting caps how much it keeps.
4. **Set `summarize_wal = on`** (Postgres 17+) to allow differential and incremental backups.

`wal_level = replica` and `max_wal_senders > 0` are already the defaults. A restart is only
needed if someone changed them.

## 4. Check

```sh
pgbackupgo doctor
```

Every check prints ✓, ! (works, but should be improved) or ✗ (must be fixed), and a fix for
each problem.

## 5. Run

```sh
pgbackupgo run
```

This does three things:

- streams WAL continuously
- takes the first full backup right away, then follows your schedule
- serves the [HTTP API](API.md) on `127.0.0.1:7480`

Run it under systemd so it restarts on failure and on reboot:

```ini
# /etc/systemd/system/pgbackupgo.service
[Unit]
Description=pgbackupgo
After=network-online.target

[Service]
ExecStart=/usr/local/bin/pgbackupgo --config /etc/pgbackupgo.toml run
EnvironmentFile=/etc/pgbackupgo.env      # PGBACKUPGO_ENCRYPTION_KEY=..., passwords
Restart=always
User=pgbackupgo

[Install]
WantedBy=multi-user.target
```

## 6. Confirm it works

```sh
pgbackupgo restore-points shop   # recovery window; "WAL stored up to" should be seconds ago
pgbackupgo verify shop --deep    # reads back every chunk and checks its hash
```

Then **do a practice restore** (see [undo a mistake](runbooks/undo-a-mistake.md)). A backup
you have never restored is a guess.

## Upgrading Postgres to a new major version

A backup can only be restored with the Postgres version that made it. After a major upgrade:

1. Take a new full backup: `pgbackupgo backup shop --type full`.
2. Keep the old Postgres binaries around until the old backups expire.

## Removing pgbackupgo

Stop it, then drop the slot on the database so the server stops keeping WAL for it:

```sql
SELECT pg_drop_replication_slot('pgbackupgo_shop');
```
