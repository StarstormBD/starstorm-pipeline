#!/usr/bin/env bash
# Live mode (STA-12, R13): baselines from the 2 previous days, now and then every night at 00:30 UTC.
#
#   scripts/live-baselines.sh            run now, then every night; leave it running in its own terminal
#   scripts/live-baselines.sh --once     run now only
#
# Each run:
#   1. downloads any missing GH Archive file of the 2 previous days (UTC) into data/; the live producer
#      has normally fetched them already, so this only fills gaps
#   2. runs the baselines batch in live mode (processed day = today in UTC)
#   3. restarts q2-alerts if it is running, because Q2 loads the baselines only when it starts; it goes on
#      from its checkpoint
# 00:30 UTC is 25 minutes after GH Archive publishes the last hour of the day (hour 23 at 00:05).
#
# Start it after `docker compose up -d` and before the pipeline: Q2 needs baselines to start. The first
# run fails if no file of the 2 days can be had; later runs only warn and try again the next night.
# Works in Git Bash on Windows (GNU date).

set -uo pipefail

cd "$(dirname "$0")/.."

ONCE=false
[ "${1:-}" = "--once" ] && ONCE=true

log() { echo "[$(date -u '+%Y-%m-%d %H:%M:%S') UTC] $*"; }

run_baselines() {
  local d1 d2
  d1=$(date -u -d "yesterday" +%F)
  d2=$(date -u -d "2 days ago" +%F)
  log "Baselines for today ($(date -u +%F)) from $d2 and $d1"

  if ! scripts/download-data.sh "$d2" "$d1"; then
    log "Some files of $d2 and $d1 are missing; the baselines leave those hours out"
  fi

  if ! docker compose --profile batch run --rm -e STARSTORM_SOURCE=live batch-baselines; then
    log "ERROR: the baselines job failed"
    return 1
  fi

  if docker compose ps --status running --services | grep -qx q2-alerts; then
    log "Restarting q2-alerts so it loads the new baselines"
    docker compose restart q2-alerts || { log "ERROR: could not restart q2-alerts"; return 1; }
  else
    log "q2-alerts is not running; it will load the new baselines when it starts"
  fi
  log "Baselines done"
}

# Seconds until the next 00:30 UTC.
seconds_to_next_run() {
  local now target
  now=$(date -u +%s)
  target=$(date -u -d "today 00:30" +%s)
  [ "$now" -ge "$target" ] && target=$(date -u -d "tomorrow 00:30" +%s)
  echo $((target - now))
}

run_baselines || exit 1
$ONCE && exit 0

while true; do
  wait=$(seconds_to_next_run)
  log "Next run at $(date -u -d "@$(( $(date -u +%s) + wait ))" '+%Y-%m-%d %H:%M') UTC (in $((wait / 60)) min)"
  sleep "$wait"
  run_baselines || log "Will try again at the next run"
done
