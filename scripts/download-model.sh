#!/usr/bin/env bash
# Download the embedding model for the enricher (F12) into data/models/all-MiniLM-L6-v2/ (gitignored).
#
#   scripts/download-model.sh
#
# Files come from huggingface.co/sentence-transformers/all-MiniLM-L6-v2 at a pinned commit, so every
# member (and the future Python API) uses exactly the same model:
#   onnx/model.onnx -> model.onnx      (about 90 MB)
#   tokenizer.json  -> tokenizer.json  (about 0.5 MB)
# Each file is checked against its SHA-256. Files already present and correct are skipped; files are
# downloaded to .part and renamed when complete, so an interrupted run can simply be started again.
# Works on macOS, Linux and Git Bash on Windows.

set -euo pipefail

REPO="sentence-transformers/all-MiniLM-L6-v2"
REVISION="1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
MODEL_DIR="${MODEL_DIR:-$(cd "$(dirname "$0")/.." && pwd)/data/models/all-MiniLM-L6-v2}"

# remote path | local name | sha256
FILES=(
  "onnx/model.onnx|model.onnx|6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452"
  "tokenizer.json|tokenizer.json|be50c3628f2bf5bb5e3a7f17b1f74611b2561a3a27eeab05e5aa30f411572037"
)

sha256() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -d' ' -f1
  else shasum -a 256 "$1" | cut -d' ' -f1
  fi
}

mkdir -p "$MODEL_DIR"

for entry in "${FILES[@]}"; do
  IFS='|' read -r remote name expected <<<"$entry"
  file="$MODEL_DIR/$name"
  if [ -s "$file" ] && [ "$(sha256 "$file")" = "$expected" ]; then
    echo "present $name"
    continue
  fi
  curl -sSfL --retry 3 --retry-delay 5 -o "$file.part" "https://huggingface.co/$REPO/resolve/$REVISION/$remote"
  actual="$(sha256 "$file.part")"
  if [ "$actual" != "$expected" ]; then
    rm -f "$file.part"
    echo "FAILED  $name: sha256 $actual, expected $expected" >&2
    exit 1
  fi
  mv "$file.part" "$file"
  echo "ok      $name"
done

echo "Model files in $MODEL_DIR"
