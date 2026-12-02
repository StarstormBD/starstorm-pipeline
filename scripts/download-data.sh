#!/usr/bin/env bash
# Download GH Archive hourly files into data/ (gitignored).
#
#   scripts/download-data.sh                 # the 3 days we use: 10, 11 and 12 March 2025 (about 10 GB)
#   scripts/download-data.sh 2025-03-12      # one or more days
#
# Each day is 24 files named YYYY-MM-DD-H.json.gz (H = 0..23, no leading zero), as on data.gharchive.org.
# Files are downloaded to .part and renamed when complete, so files already present are skipped
# and an interrupted run can simply be started again. Works in Git Bash on Windows.
# Only one person needs to download; the others can copy the data/ folder.

set -euo pipefail

DATA_DIR="${DATA_DIR:-$(cd "$(dirname "$0")/.." && pwd)/data}"
PARALLEL="${PARALLEL:-4}"
DAYS=("$@")
if [ ${#DAYS[@]} -eq 0 ]; then
  DAYS=(2025-03-10 2025-03-11 2025-03-12)
fi

mkdir -p "$DATA_DIR"

fetch() {
  local name="$1" dir="$2"
  local file="$dir/$name"
  if [ -s "$file" ]; then
    return 0 # already complete
  fi
  if curl -sSfL --retry 3 --retry-delay 5 -o "$file.part" "https://data.gharchive.org/$name"; then
    mv "$file.part" "$file"
    echo "ok      $name"
  else
    rm -f "$file.part"
    echo "FAILED  $name" >&2
    return 1
  fi
}
export -f fetch

names=()
for day in "${DAYS[@]}"; do
  if ! [[ "$day" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
    echo "Not a date (YYYY-MM-DD): $day" >&2
    exit 2
  fi
  for hour in $(seq 0 23); do
    names+=("$day-$hour.json.gz")
  done
done

echo "Downloading ${#names[@]} files for ${DAYS[*]} into $DATA_DIR ($PARALLEL at a time)..."
status=0
printf '%s\n' "${names[@]}" | xargs -P "$PARALLEL" -I {} bash -c 'fetch "$1" "$2"' _ {} "$DATA_DIR" || status=$?

present=0
for name in "${names[@]}"; do
  [ -s "$DATA_DIR/$name" ] && present=$((present + 1))
done
echo "Done: $present of ${#names[@]} files present, $(du -sh "$DATA_DIR" | cut -f1) in $DATA_DIR."
if [ "$present" -ne "${#names[@]}" ]; then
  echo "Some files are missing. Run the script again to retry them." >&2
  exit 1
fi
exit "$status"
