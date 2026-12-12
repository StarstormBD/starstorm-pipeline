#!/usr/bin/env bash
# GitHub's Trending page (all languages, "today") around one day, for the trending_lead insight (STA-14).
#
#   scripts/download-trending.sh              # 2025-03-12, the replayed day
#   scripts/download-trending.sh 2025-03-12
#
# GitHub has no API for past Trending lists. This reads every Wayback Machine snapshot of
# https://github.com/trending from the day before to the day after (UTC) and writes one JSON line per snapshot,
# oldest first, with the repos in page order:
#
#   {"at":"2025-03-12T01:21:08Z","source":"https://web.archive.org/web/...","repos":["owner/name",...]}
#
# into modules/batch/src/main/resources/trending/<day>.jsonl. That file is committed, so the insights job needs
# no network and every run compares with the same lists. Run this only to add a day or to check the file.
# A snapshot that can't be read stops the script and leaves the old file as it was.
# Works in Git Bash on Windows (GNU date).

set -euo pipefail

DAY="${1:-2025-03-12}"
if ! [[ "$DAY" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
  echo "Not a date (YYYY-MM-DD): $DAY" >&2
  exit 2
fi

cd "$(dirname "$0")/.."
OUT="modules/batch/src/main/resources/trending/$DAY.jsonl"
PAGE="https://github.com/trending"
FROM=$(date -u -d "$DAY - 1 day" +%Y%m%d)
TO=$(date -u -d "$DAY + 1 day" +%Y%m%d)

get() { curl -sSfL --compressed --retry 4 --retry-delay 5 --retry-all-errors --max-time 120 "$1"; }

# The repo names of a Trending page (stdin), one per line: the link in each entry's <h2>.
repos_of() {
  tr '\n' ' ' |
    { grep -o '<h2 class="h3 lh-condensed">.\{0,1500\}' || true; } |
    sed -E 's/<\/h2>.*//' |
    { grep -oE 'href="/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+"' || true; } |
    sed -E 's/href="\/(.*)"/\1/' |
    awk '!seen[$0]++'
}

snapshots=$(get "https://web.archive.org/cdx/search/cdx?url=github.com/trending&from=$FROM&to=$TO&filter=statuscode:200&fl=timestamp" | tr -d '\r' | sort -u)
if [ -z "$snapshots" ]; then
  echo "The Wayback Machine has no snapshot of $PAGE from $FROM to $TO" >&2
  exit 1
fi

mkdir -p "$(dirname "$OUT")"
trap 'rm -f "$OUT.part"' EXIT
: >"$OUT.part"
for ts in $snapshots; do
  # "id_" asks for the page as it was archived, without the Wayback toolbar
  repos=$(get "https://web.archive.org/web/${ts}id_/$PAGE" | repos_of)
  if [ -z "$repos" ]; then
    echo "No repos found in snapshot $ts (has GitHub's page layout changed?)" >&2
    exit 1
  fi
  at="${ts:0:4}-${ts:4:2}-${ts:6:2}T${ts:8:2}:${ts:10:2}:${ts:12:2}Z"
  list=$(sed 's/.*/"&"/' <<<"$repos" | paste -sd, -)
  echo "{\"at\":\"$at\",\"source\":\"https://web.archive.org/web/$ts/$PAGE\",\"repos\":[$list]}" >>"$OUT.part"
  echo "$at  $(wc -l <<<"$repos" | tr -d ' ') repos"
  sleep 1 # be gentle with the archive
done

mv "$OUT.part" "$OUT"
echo "Wrote $(wc -l <"$OUT" | tr -d ' ') snapshots to $OUT"
