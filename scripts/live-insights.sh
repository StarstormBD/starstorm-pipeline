#!/usr/bin/env bash
# Live mode (STA-14, F7): the day's insights, now and then every hour at 10 minutes past.
#
#   scripts/live-insights.sh            run now, then every hour; leave it running in its own terminal
#   scripts/live-insights.sh --once     run now only
#
# Each run starts batch-insights in live mode. It computes the UTC day it was 2 hours ago and replaces that
# day's documents in `insights`, so a day grows hour by hour and the 01:10 run completes the day before.
# 10 past the hour: GH Archive publishes the hour just ended at 5 past, and the pipeline needs a few minutes.
#
# Start it any time after the pipeline (README, "Live mode"). A run that fails, e.g. because no window is
# stored yet, only warns; the next hour tries again. Trending is left out: there are no archived pages for today.
# Works in Git Bash on Windows (GNU date).

set -uo pipefail

cd "$(dirname "$0")/.."

ONCE=false
[ "${1:-}" = "--once" ] && ONCE=true

log() { echo "[$(date -u '+%Y-%m-%d %H:%M:%S') UTC] $*"; }

run_insights() {
  log "Insights of $(date -u -d '2 hours ago' +%F)"
  if ! docker compose --profile batch run --rm -e STARSTORM_SOURCE=live batch-insights; then
    log "ERROR: the insights job failed"
    return 1
  fi
  log "Insights done"
}

# Seconds until the next HH:10.
seconds_to_next_run() {
  local now target
  now=$(date -u +%s)
  target=$((now / 3600 * 3600 + 600))
  [ "$now" -ge "$target" ] && target=$((target + 3600))
  echo $((target - now))
}

if $ONCE; then
  run_insights
  exit
fi

run_insights || log "Will try again at the next run"
while true; do
  wait=$(seconds_to_next_run)
  log "Next run at $(date -u -d "@$(($(date -u +%s) + wait))" '+%H:%M') UTC (in $((wait / 60)) min)"
  sleep "$wait"
  run_insights || log "Will try again at the next run"
done
