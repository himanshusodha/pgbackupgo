#!/usr/bin/env bash
# Interactive demo and test menu for pgbackupgo.
#
# Everything happens in a throwaway Postgres under /tmp/pgbackupgo-demo,
# so your own databases are never touched. Needs Go and the Postgres
# server binaries (initdb, pg_ctl, psql; 17+ for incremental backups).
#
#   ./demo.sh
#
# Typical walk-through: 3 → 5 → 6 → 7 → 8 → 11 (restore) → 14 (clean up).

set -u
cd "$(dirname "$0")"

DEMO=/tmp/pgbackupgo-demo
PORT=5499          # the "production" test database
RESTORE_PORT=5500  # where the restored copy runs
BIN=$PWD/bin/pgbackupgo
CONF=$DEMO/pgbackupgo.toml
DB=test

# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

bold()  { printf '\n\033[1m%s\033[0m\n' "$*"; }
ok()    { printf '\033[32m✓ %s\033[0m\n' "$*"; }
fail()  { printf '\033[31m✗ %s\033[0m\n' "$*"; }
pause() { printf '\nPress Enter to continue...'; read -r _; }

# pgb runs the pgbackupgo binary with the demo config.
pgb() { "$BIN" --config "$CONF" "$@"; }

# sql runs a query on the test database (port as first argument).
sql() { psql -h 127.0.0.1 -p "$1" -U postgres -d postgres -Atq -c "$2"; }

# count_orders prints the row count of orders, or "table missing".
count_orders() {
  if [ "$(sql "$1" "SELECT to_regclass('orders') IS NOT NULL")" = "t" ]; then
    echo "$(sql "$1" 'SELECT count(*) FROM orders') rows"
  else
    echo "table missing"
  fi
}

build() {
  go build -o "$BIN" ./cmd/pgbackupgo || { fail "build failed"; return 1; }
}

need_setup() {
  if [ ! -f "$CONF" ]; then
    fail "demo database not set up yet: choose option 3 first"
    return 1
  fi
}

db_running() { pg_ctl -D "$DEMO/db" status >/dev/null 2>&1; }

daemon_running() {
  [ -f "$DEMO/run.pid" ] && kill -0 "$(cat "$DEMO/run.pid")" 2>/dev/null
}

# ---------------------------------------------------------------------------
# actions
# ---------------------------------------------------------------------------

unit_tests() {
  bold "Unit tests (no Postgres needed)"
  go test -race ./... && ok "all unit tests passed"
}

integration_tests() {
  bold "End-to-end tests (start their own Postgres clusters)"
  go test -tags integration -count=1 -v ./test/integration && ok "end-to-end tests passed"
}

setup_demo() {
  bold "Setting up a throwaway Postgres on port $PORT"
  for tool in initdb pg_ctl psql; do
    command -v $tool >/dev/null || { fail "$tool not found on PATH"; return 1; }
  done
  if [ -d "$DEMO" ]; then
    fail "$DEMO already exists: choose 14 (clean up) first to start over"
    return 1
  fi
  build || return 1
  mkdir -p "$DEMO"

  initdb -D "$DEMO/db" -U postgres --auth=trust >/dev/null || return 1
  cat >> "$DEMO/db/postgresql.conf" <<EOF
port = $PORT
listen_addresses = '127.0.0.1'
summarize_wal = on
EOF
  echo "host replication all 127.0.0.1/32 trust" >> "$DEMO/db/pg_hba.conf"
  pg_ctl -D "$DEMO/db" -l "$DEMO/db.log" -w start >/dev/null || return 1
  ok "Postgres $(sql $PORT 'SHOW server_version') running on port $PORT"

  cat > "$CONF" <<EOF
[repo]
path = "$DEMO/repo"
encryption_key = "$("$BIN" keygen 2>/dev/null)"

[api]
listen = "127.0.0.1:7480"

[[database]]
name = "$DB"
url  = "postgres://postgres@127.0.0.1:$PORT/postgres"
full_every = "24h"
incr_every = "1h"
keep_full = 3
partial_flush = "2s"
EOF
  ok "config written to $CONF"
}

doctor() {
  need_setup || return
  bold "Doctor"
  pgb doctor
}

start_daemon() {
  need_setup || return
  if daemon_running; then ok "pgbackupgo run is already running (pid $(cat "$DEMO/run.pid"))"; return; fi
  bold "Starting 'pgbackupgo run' in the background"
  nohup "$BIN" --config "$CONF" run > "$DEMO/run.log" 2>&1 &
  echo $! > "$DEMO/run.pid"
  sleep 3
  if daemon_running; then
    ok "running (pid $(cat "$DEMO/run.pid")): streaming WAL, first full backup, API on :7480"
    echo "  log: $DEMO/run.log"
    tail -5 "$DEMO/run.log"
  else
    fail "it stopped; log:"; cat "$DEMO/run.log"
  fi
}

add_data() {
  need_setup || return
  bold "Writing data to the test database"
  sql $PORT "CREATE TABLE IF NOT EXISTS orders (id serial PRIMARY KEY, item text, at timestamptz DEFAULT now())"
  sql $PORT "INSERT INTO orders (item) SELECT 'item ' || g FROM generate_series(1, 1000) g"
  ok "orders now has $(sql $PORT 'SELECT count(*) FROM orders') rows"
  sleep 2
  # Use the database server's clock, in the local time zone pgbackupgo reads.
  sql $PORT "SELECT to_char(clock_timestamp(), 'YYYY-MM-DD HH24:MI:SS')" > "$DEMO/target_time"
  ok "saved restore target time: $(cat "$DEMO/target_time")  (everything up to here is safe)"
  sleep 2
}

make_mistake() {
  need_setup || return
  bold "Oops: DROP TABLE orders"
  sql $PORT "DROP TABLE IF EXISTS orders"
  ok "table dropped on the live database"
  echo "  waiting a few seconds for the WAL to reach the repository..."
  sleep 4
}

show_points() {
  need_setup || return
  bold "What can I restore to?"
  pgb restore-points $DB
  bold "Backups"
  pgb list $DB
}

take_backup() {
  need_setup || return
  bold "Take a backup now"
  echo "  1) full   2) diff   3) incr"
  printf "Type [1]: "; read -r t
  case "$t" in 2) t=diff ;; 3) t=incr ;; *) t=full ;; esac
  pgb backup $DB --type $t
}

verify() {
  need_setup || return
  bold "Verify (deep: download and check every chunk)"
  pgb verify $DB --deep
}

api() {
  need_setup || return
  daemon_running || { fail "start pgbackupgo run first (option 5)"; return; }
  bold "GET /api/v1/databases"
  curl -s localhost:7480/api/v1/databases
  bold "GET /api/v1/jobs"
  curl -s localhost:7480/api/v1/jobs | head -40
}

restore() {
  need_setup || return
  bold "Restore"
  local saved="" target=""
  [ -f "$DEMO/target_time" ] && saved=$(cat "$DEMO/target_time")
  echo "  1) the saved target time ${saved:-(none saved yet: use option 6)}"
  echo "  2) latest (as far as the WAL goes)"
  echo "  3) type a time"
  printf "Choose [1]: "; read -r c
  case "$c" in
    2) target="" ;;
    3) printf "Time (YYYY-MM-DD HH:MM:SS): "; read -r target ;;
    *) target=$saved ;;
  esac
  local args=""
  [ -n "$target" ] && args="--time"

  # Stop and remove a previous restored copy.
  pg_ctl -D "$DEMO/restored" -m fast stop >/dev/null 2>&1
  rm -rf "$DEMO/restored"

  bold "Plan"
  pgb restore $DB $args ${target:+"$target"} --dry-run || return
  printf "\nRestore into %s and start it on port %s? [Y/n] " "$DEMO/restored" "$RESTORE_PORT"
  read -r yn
  case "$yn" in n|N) return ;; esac

  pgb restore $DB $args ${target:+"$target"} --to "$DEMO/restored" >/dev/null || return
  pg_ctl -D "$DEMO/restored" -o "-p $RESTORE_PORT" -l "$DEMO/restored.log" -w start >/dev/null || {
    fail "restored Postgres did not start; log:"; tail -20 "$DEMO/restored.log"; return; }

  echo "  replaying WAL..."
  for _ in $(seq 60); do
    [ "$(sql $RESTORE_PORT 'SELECT pg_is_in_recovery()' 2>/dev/null)" = "f" ] && break
    sleep 1
  done
  ok "restored copy is open on port $RESTORE_PORT"

  bold "Compare"
  printf "  live database  (port %s): orders → %s\n" $PORT "$(count_orders $PORT)"
  printf "  restored copy  (port %s): orders → %s\n" $RESTORE_PORT "$(count_orders $RESTORE_PORT)"
  echo
  echo "  Explore it:  psql -h 127.0.0.1 -p $RESTORE_PORT -U postgres"
}

retention() {
  need_setup || return
  bold "Retention (dry run, keep 1 full)"
  pgb retention $DB --keep-full 1 --dry-run
}

logs() {
  need_setup || return
  bold "Last lines of pgbackupgo run"
  tail -25 "$DEMO/run.log" 2>/dev/null || echo "(not started)"
}

cleanup() {
  bold "Cleaning up"
  if daemon_running; then kill "$(cat "$DEMO/run.pid")"; sleep 2; ok "stopped pgbackupgo run"; fi
  pg_ctl -D "$DEMO/restored" -m fast stop >/dev/null 2>&1 && ok "stopped restored copy"
  pg_ctl -D "$DEMO/db" -m fast stop >/dev/null 2>&1 && ok "stopped demo database"
  rm -rf "$DEMO" && ok "removed $DEMO"
}

status_line() {
  local db="stopped" d="stopped"
  [ -d "$DEMO/db" ] && db_running && db="running :$PORT"
  daemon_running && d="running"
  [ -f "$CONF" ] || db="not set up"
  printf 'demo db: %s   pgbackupgo run: %s\n' "$db" "$d"
}

# ---------------------------------------------------------------------------
# menu
# ---------------------------------------------------------------------------

while true; do
  clear 2>/dev/null
  cat <<EOF
pgbackupgo demo            $(status_line)
───────────────────────────────────────────────────────────
 Tests
   1) Run unit tests
   2) Run end-to-end tests (real Postgres)

 Try it                     (suggested order: 3 5 6 7 8 11)
   3) Set up a throwaway Postgres + config
   4) Doctor: check everything
   5) Start 'pgbackupgo run' (WAL streaming + schedule + API)
   6) Add data and save a restore time
   7) Make a mistake: DROP TABLE orders
   8) Show restore points and backups
   9) Take a backup now (full / diff / incr)
  10) Verify backups (deep)
  11) Restore to a time and start the copy
  12) Call the HTTP API
  13) Retention dry run / show daemon log

  14) Stop everything and clean up
   0) Quit
EOF
  printf '\nChoose: '
  read -r choice || exit 0
  case "$choice" in
    1) unit_tests ;;
    2) integration_tests ;;
    3) setup_demo ;;
    4) doctor ;;
    5) start_daemon ;;
    6) add_data ;;
    7) make_mistake ;;
    8) show_points ;;
    9) take_backup ;;
    10) verify ;;
    11) restore ;;
    12) api ;;
    13) retention; logs ;;
    14) cleanup ;;
    0|q|Q) exit 0 ;;
    *) fail "unknown choice: $choice" ;;
  esac
  pause
done
