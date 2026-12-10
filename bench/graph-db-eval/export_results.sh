#!/usr/bin/env bash
# Copy a publishable subset of a results tree to DEST:
#   results/<host>/<db>-<size>.json, results/<host>/<db>-<size>.samples.json.gz,
#   results/summary.csv, results/summary.md, results/charts/*.png
# Left out on purpose: results/<host>/.meta-* (run.sh metadata; adapter_cfg.json there
# holds the ArcadeDB throwaway password in clear), results/<host>/logs/ (container logs),
# and *.tmp files.
#
# Usage: ./export_results.sh DEST [RESULTS_DIR]     (RESULTS_DIR defaults to ./results)
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
DEST="${1:?usage: $0 DEST [RESULTS_DIR]}"
SRC="${2:-$HERE/results}"
[ -d "$SRC" ] || { echo "no results directory: $SRC" >&2; exit 1; }
SRC="$(cd "$SRC" && pwd)"
mkdir -p "$DEST"
DEST="$(cd "$DEST" && pwd)"
case "$DEST/" in "$SRC/"*) echo "DEST must not be inside $SRC" >&2; exit 1 ;; esac

n=0
for hostdir in "$SRC"/*/; do
  host="$(basename "$hostdir")"
  case "$host" in .*|charts|logs) continue ;; esac
  for f in "$hostdir"*.json "$hostdir"*.samples.json.gz; do
    [ -f "$f" ] || continue
    mkdir -p "$DEST/$host"
    cp -p "$f" "$DEST/$host/"
    n=$((n + 1))
  done
done
for f in summary.csv summary.md; do
  if [ -f "$SRC/$f" ]; then cp -p "$SRC/$f" "$DEST/"; n=$((n + 1)); fi
done
if [ -d "$SRC/charts" ]; then
  for f in "$SRC"/charts/*.png; do
    [ -f "$f" ] || continue
    mkdir -p "$DEST/charts"
    cp -p "$f" "$DEST/charts/"
    n=$((n + 1))
  done
fi

# Result files redact credentials; warn if anything un-redacted slipped through anyway.
if grep -rlE '"(password|secret|token)"[[:space:]]*:[[:space:]]*"[^<"]' "$DEST" --include='*.json' 2>/dev/null; then
  echo "WARNING: the files above contain an un-redacted password/secret/token" >&2
fi
echo "copied $n files from $SRC to $DEST (without .meta-* and logs)"
