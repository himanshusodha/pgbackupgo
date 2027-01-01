# Runbook: undo a mistake (dropped table, bad UPDATE, broken migration)

The live database keeps running. You restore a **copy** at the moment before the mistake,
then copy the lost data back.

**1. Find the moment.** Check the application logs or `pg_stat_activity` history for when
the mistake happened. Pick a time a few seconds before it. If someone ran
`pgbackupgo mark shop before-x` first, you can use that name instead.

```sh
pgbackupgo restore-points shop
```

**2. Check the plan** (this changes nothing):

```sh
pgbackupgo restore shop --time "2027-01-04 14:31:50" --dry-run
```

This shows which backups are used, how much is downloaded and how much disk is needed.

**3. Restore into a new, empty directory:**

```sh
pgbackupgo restore shop --time "2027-01-04 14:31:50" --to /restore/shop-1431
```

**4. Start it on a spare port:**

```sh
pg_ctl -D /restore/shop-1431 -o "-p 5440" -l /restore/shop-1431/restore.log start
tail -f /restore/shop-1431/restore.log
```

Postgres fetches WAL through pgbackupgo and replays it up to your time. When the log says
`database system is ready to accept connections`, the copy is open for reads and writes.

**5. Copy the data back.** For example, one table:

```sh
pg_dump -p 5440 -t orders shop | psql -h db.example.com shop
```

Or copy just the rows you need with `psql` and `\copy`.

**6. Clean up:**

```sh
pg_ctl -D /restore/shop-1431 stop
rm -rf /restore/shop-1431
```

## Wrong time?

If you restored too late (the mistake is already in the copy) or too early, stop it, delete
the directory and repeat from step 3 with a different time. The backups are never modified
by a restore.
