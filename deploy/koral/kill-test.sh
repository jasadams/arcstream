#!/usr/bin/env bash
# Kill and restart test for the Kascada + Koral stack (KOR-45: "a broker or job kill and
# restart loses no data"). Run from deploy/ against a running stack:
#
#   docker compose -p arcstream-koral -f docker-compose.yml -f docker-compose.koral.yml up -d
#   koral/kill-test.sh arcstream-koral
#
# While the event producer writes, it SIGKILLs the profile job, then the identity and
# unified jobs, then the broker, restarting each; then it stops the producer and waits for
# the jobs to drain. koral/verify.py then checks the outputs.
set -euo pipefail
project=${1:-arcstream-koral}
compose=(docker compose -p "$project" -f docker-compose.yml -f docker-compose.koral.yml)
step() { echo "[$(date +%H:%M:%S)] $*"; }

kill_and_start() {
  for service in "$@"; do
    step "SIGKILL $service"
    docker kill --signal KILL "$("${compose[@]}" ps -q "$service")" >/dev/null
  done
  sleep "${PAUSE:-20}"
  for service in "$@"; do
    step "start $service"
    "${compose[@]}" start "$service" >/dev/null
  done
}

sleep "${WARMUP:-120}"
kill_and_start koral-profiles
sleep 60
kill_and_start koral-identity koral-unified
sleep 60
kill_and_start kascada
sleep 90
step "stop event-producer"
"${compose[@]}" stop event-producer >/dev/null
# Session windows close 30 minutes of event time after their last event, which the
# stopped producer no longer advances; the checks compare what does not wait for that.
step "drain"
sleep "${DRAIN:-120}"
step "done"
