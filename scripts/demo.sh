#!/usr/bin/env bash
# Run from any directory; all project paths are relative to this script.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
# Java 8 and the project Hadoop configuration (shell start-up files often export Java 11).
source "$ROOT/scripts/env.sh"
MODE="${1:---sample}"
case "$MODE" in
  --sample|--nasa-smoke|--nasa) ;;
  *) echo "Usage: bash scripts/demo.sh [--sample|--nasa-smoke|--nasa]" >&2; exit 2 ;;
esac
PY="$ROOT/.venv/bin/python"
if [ ! -x "$PY" ] || [ ! -f "$ROOT/.env" ]; then
  echo "First run: bash scripts/setup_wsl.sh (add --skip-system if the tools are installed)." >&2
  exit 1
fi
"$PY" scripts/manage.py start
ETL_TEST_POSTGRES=1 "$PY" -m unittest discover -v
if [ "$MODE" = --sample ]; then
  "$PY" -m nasa_etl.validate --sample
else
  # Download missing official archives, then verify and decompress the inputs.
  "$PY" -m nasa_etl.download_data
  if [ "$MODE" = --nasa-smoke ]; then
    "$PY" -m nasa_etl.validate --nasa --batch-size 10000 --max-batches 2
  else
    "$PY" -m nasa_etl.validate --nasa --batch-size 1000000
  fi
fi
echo "Demo passed. New run IDs, reports and results.json are under work/validation/."
