#!/usr/bin/env bash
# run everything in order
set -euo pipefail
cd "$(dirname "$0")"
for s in s00_download s01_ingest_compare s02_medallion s03_delta_ops s04_analysis s05_incremental s06_optimize; do
  echo "##### $s"; python3 "src/$s.py"
done
