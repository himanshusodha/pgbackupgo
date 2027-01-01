# Runbook: the database server is gone

Disk failure, deleted VM, corrupted data directory. You build a new server from the backups.

**You need:**

- the config file, or at least the repository settings
- the encryption key
- a machine with the same Postgres major version

**1. Install Postgres and pgbackupgo** on the new server. Don't run `initdb`: the restore
provides the data directory. Copy `pgbackupgo.toml` over, with the same repository and key.

**2. Restore the newest state:**

```sh
pgbackupgo restore-points shop          # check "WAL stored up to"
pgbackupgo restore shop --to /var/lib/postgresql/17/main
chown -R postgres:postgres /var/lib/postgresql/17/main
```

Leave out `--time` to restore as far as the WAL goes. That is usually within seconds of the
failure (`partial_flush`).

**3. Start Postgres** as usual, for example `systemctl start postgresql`. It replays the
WAL, then opens for connections. Point the application at the new server.

**4. Resume backups.** After recovery, Postgres starts a new **timeline**. pgbackupgo
stores the timeline's history file and follows it. Take a fresh full backup to start a
clean chain:

```sh
pgbackupgo doctor shop                  # the old slot is gone; it will be created again
pgbackupgo backup shop --type full
```

Then start `pgbackupgo run` again.

## Notes

- **Restore is only as fast as the download.** For a 1 TB database, test how long it takes
  *before* you need it. Raise `workers` for more parallel downloads.
- **Finish, then tidy.** `restore_command` and `recovery_target_*` stay in
  `postgresql.auto.conf`. Once the server is healthy, remove those lines so a future crash
  recovery doesn't go back to the backup repository.
