# Chicago Food Inspections – Spark Lakehouse Pipeline

CSV → Parquet → Bronze Delta → Silver Delta → Gold Delta, built with PySpark 3.5 + Delta Lake 3.2.

## Requirements
* Java 11 or 17, Python 3.10/3.11
* Windows users: run everything inside **WSL2** (Spark on native Windows needs winutils).
* ~8 GB RAM recommended (`spark.driver_memory` in `config/config.yaml`).

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```
The first Delta run downloads the Delta jars from Maven (needs internet).

## Run
```bash
cd src          # scripts import `common` and `pipeline`
python 01_download.py            # downloads CSV, records download date -> results/dataset_info.json
python 02_csv_to_parquet.py      # Task 2: Parquet, CSV-vs-Parquet queries, compression
python 03_build_lakehouse.py     # Task 3: Bronze/Silver/Gold, DQ, quarantine (batch 1 = initial load)
python 04_incremental_batches.py # Task 5: batches 2..N + idempotent re-run
python 05_delta_operations.py    # Task 3.5: APPEND/MERGE/time travel/schema evolution/constraints
python 06_optimization.py        # Task 5: pruning, caching, broadcast join + explain("formatted")
python 07_analysis.py            # Task 4: KPIs, findings, charts
```
(or everything at once: `bash scripts/run_all.sh` from the repo root).
Re-run order matters: 03 wipes `data/delta`; 04 must follow 03; 05–07 need 03+04.

## Outputs (used as evidence in the report)
`results/*.md` ready-made tables/outputs, `results/plans/*.txt` formatted query plans,
`results/figures/*.png` charts, `results/metrics.jsonl` raw timings.
`data/` (CSV, Parquet, Delta) is git-ignored.

## Configuration
`config/config.yaml`: data range, batch date ranges, Spark memory/partitions, CSV multiline option.
