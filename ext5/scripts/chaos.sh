#!/usr/bin/env bash
# scripts/chaos.sh: run the load test while killing a random worker every 3s.
#
# Usage (stack already running with `docker compose up -d --build`):
#   KEY=dk_... ./scripts/chaos.sh            # 10,000 jobs
#   KEY=dk_... N=2000 ./scripts/chaos.sh     # smaller run
#
# `docker kill` sends SIGKILL: the worker gets NO chance to clean up. Its jobs
# must be rescued by the lease + reaper on the surviving workers. Afterwards
# the script checks with SQL that every job of the run succeeded, and counts
# jobs that needed more than one attempt (expected: a few, one per job that
# was in flight on a killed worker. That's at-least-once delivery).
set -euo pipefail

# Git Bash on Windows rewrites arguments like /app/loadtest into Windows paths
# (C:/Program Files/Git/app/...). This turns that off; no effect elsewhere.
export MSYS_NO_PATHCONV=1

: "${KEY:?set KEY to an API key (docker compose run --rm --entrypoint /app/keygen api -name chaos)}"
N="${N:-10000}"
C="${C:-50}"
INTERVAL="${INTERVAL:-3}"
DB_URL="postgres://dispatch:dispatch@postgres:5432/dispatch?sslmode=disable"

psql() { docker compose exec -T postgres psql -U dispatch -At -c "$1"; }

START=$(psql "SELECT now()")
echo "chaos run starting at $START: $N jobs, killing a worker every ${INTERVAL}s"

docker compose run --rm --entrypoint /app/loadtest api \
  -api http://api:8080 -key "$KEY" -n "$N" -c "$C" -db "$DB_URL" &
LOAD_PID=$!

kills=0
while kill -0 "$LOAD_PID" 2>/dev/null; do
  sleep "$INTERVAL"
  kill -0 "$LOAD_PID" 2>/dev/null || break
  victim=$(docker compose ps -q worker | shuf -n 1)
  if [ -n "$victim" ]; then
    docker kill "$victim" >/dev/null && kills=$((kills + 1))
    echo "kill #$kills: $(docker inspect --format '{{.Name}}' "$victim")"
    # Bring the worker count back to 3 (replaces the killed container).
    docker compose up -d --scale worker=3 --no-recreate worker >/dev/null 2>&1
  fi
done
wait "$LOAD_PID"

echo "------------------------------------------------------------"
echo "workers killed:              $kills"
WHERE="type = 'echo' AND created_at >= '$START'"
echo "jobs in this run:            $(psql "SELECT count(*) FROM jobs WHERE $WHERE")"
echo "jobs succeeded:              $(psql "SELECT count(*) FROM jobs WHERE $WHERE AND status = 'succeeded'")"
echo "jobs NOT succeeded (lost?):  $(psql "SELECT count(*) FROM jobs WHERE $WHERE AND status <> 'succeeded'")"
echo "jobs with >1 attempt:        $(psql "SELECT count(*) FROM jobs WHERE $WHERE AND attempts > 1")"
echo "attempts marked lost:        $(psql "SELECT count(*) FROM job_attempts a JOIN jobs j ON j.id = a.job_id WHERE j.type = 'echo' AND j.created_at >= '$START' AND a.outcome = 'lost'")"
