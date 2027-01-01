# HTTP API

`pgbackupgo run` serves a JSON API, by default on `127.0.0.1:7480`.

- **Authentication.** If `api.token` is set, send `Authorization: Bearer <token>`.
  `/healthz` never needs it.
- **Keep it private.** The API is plain HTTP and can start restores. Bind it to localhost or a
  private network, or put a TLS proxy in front of it.

Backups, restores and verification take time. Each one starts a **job**:

- The answer is `202 Accepted` with the job, plus a `Location` header.
- Poll `GET /api/v1/jobs/{id}` until `state` is `succeeded` or `failed`.
- Only one backup or restore runs per database at a time. A second request gets `409 Conflict`.

| Method | Path | Body | Answer |
| --- | --- | --- | --- |
| GET | `/healthz` | | `{"status":"ok"}` |
| GET | `/metrics` | | Prometheus text format (needs the token when one is set) |
| GET | `/api/v1/databases` | | every database: streaming status, last backup, schedule |
| GET | `/api/v1/databases/{db}/backups` | | list of backups |
| POST | `/api/v1/databases/{db}/backups` | `{"type":"full\|diff\|incr"}` | 202 + job |
| GET | `/api/v1/databases/{db}/restore-points` | | recovery window, backups, named points |
| POST | `/api/v1/databases/{db}/restore-points` | `{"name":"before-migration"}` | 201 + the point |
| POST | `/api/v1/databases/{db}/restore-plan` | `{"time":"RFC3339"}` or `{"name":"..."}` | the plan (nothing is changed) |
| POST | `/api/v1/databases/{db}/restore` | `{"target_dir":"/path", "time" or "name", "tablespace_mapping":{"/old":"/new"}}` | 202 + job |
| POST | `/api/v1/databases/{db}/verify` | `{"deep":false}` | 202 + job |
| GET | `/api/v1/jobs` | | recent jobs, newest first |
| GET | `/api/v1/jobs/{id}` | | one job |

Errors come back as `{"error": "message"}` with one of these statuses:

- **400:** bad request
- **404:** unknown database or job
- **409:** busy (also when another process holds the repository lock)
- **422:** the target is outside the recovery window
- **502:** the database could not be reached

## Examples

```sh
# What can I restore to?
curl -s localhost:7480/api/v1/databases/shop/restore-points

# Mark the moment before a risky migration
curl -s -X POST localhost:7480/api/v1/databases/shop/restore-points -d '{"name":"before-v42"}'

# Take a backup now and wait for it
job=$(curl -s -X POST localhost:7480/api/v1/databases/shop/backups -d '{"type":"full"}' | jq -r .id)
curl -s localhost:7480/api/v1/jobs/$job

# What would restoring to 14:32 involve?
curl -s -X POST localhost:7480/api/v1/databases/shop/restore-plan -d '{"time":"2027-01-04T14:32:00Z"}'

# Do it (into a new directory on the pgbackupgo machine)
curl -s -X POST localhost:7480/api/v1/databases/shop/restore \
  -d '{"time":"2027-01-04T14:32:00Z","target_dir":"/restore/shop-1432"}'
```

A restore job writes the files. Its result holds the `pg_ctl` command that starts Postgres
on them.
