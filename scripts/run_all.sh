#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."; export PYTHONPATH=src
python src/01_download.py
python src/02_csv_to_parquet.py
python src/03_build_lakehouse.py        # initial load = batch 1
python src/04_incremental_batches.py    # batches 2..N + idempotency re-run
python src/05_delta_operations.py
python src/06_optimization.py
python src/07_analysis.py
