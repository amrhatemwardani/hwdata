# Chicago Food Inspections: Spark Lakehouse Pipeline
**Course:** Big Data Engineering with Apache Spark  **Author:** Amr Hatem Farouk  **Repo:** https://github.com/amrhatemwardani/hwdata


> Rule: every claim needs evidence (code, output, plan, timing). Paste from `results/` and explain it.

## 1. Dataset
- Source URL, **download date** (`results/dataset_info.json`), selected range (`config.yaml`), row count / min–max date (`metrics.jsonl` → `dataset_stats`).
- Column description table (17 columns) and why a subset/full set was used.
- Environment: Spark 3.5.1, Delta 3.2.0, Java/Python versions, CPU/RAM, `local[*]`.

## 2. CSV → Parquet
| Item | Evidence to include | Explain |
|---|---|---|
| 2.1 Explicit schema | `CSV_SCHEMA` snippet + `results/02_schema_raw.txt` | Why explicit (no inference pass, stable types, date kept as string then parsed) |
| 2.2 Partitioning | `partitionBy("inspection_year")` snippet, directory listing | Why year (queries filter by time; ~15 partitions, no tiny-file explosion) |
| 2.3 Three+ queries on CSV & Parquet | Q1–Q4 code, `02_query_timing.md` | Same logic on both formats |
| 2.4 Size + time + plans | `02_storage.md`, `plans/02_*_csv.txt` vs `*_parquet.txt` | Point at `FileScan csv` vs `FileScan parquet`, `ReadSchema` (column pruning), `PartitionFilters` in Q4 |
| 2.5 Compression | `02_compression.md` (uncompressed/snappy/gzip/zstd) | Size vs write time vs read time trade-off; justify the chosen codec |

Discuss: why Parquet is smaller/faster (columnar, encoding, stats, pruning); cold vs warm runs (OS cache, JIT); multiLine CSV is not splittable.

## 3. Lakehouse & Delta
- 3.1 Architecture diagram (CSV→Parquet→Bronze→Silver→Gold) + table list with purpose.
- 3.2 Bronze: schema (`03_lakehouse.md`), metadata columns `_batch_id/_ingest_ts/_source_file`.
- 3.3 Silver: each cleaning rule (trim/blank→null, result normalisation, risk parsing, facility standardisation, ZIP/geo validation, dedup by `inspection_id`, violations parsing into `silver_violations`) with before/after example rows.
- 3.4 Gold: tables + purpose (`monthly_outcomes`, `facility_risk`, `zip_summary`, `violation_summary`).
- 3.5 Data quality: `dq_results` table (hard vs soft rules), quarantine counts and sample (`03_lakehouse.md`).
- 3.6 Delta operations (`05_delta_operations.md`): APPEND, MERGE (+operationMetrics), time travel (version & timestamp), schema evolution (failure without `mergeSchema`, success with), `DESCRIBE HISTORY`, CHECK constraint rejecting `risk_level=7`.

## 4. Analysis & KPIs (`07_analysis.md`, `figures/`)
- KPI definitions table (formula, denominator, why it matters) + values (`07_kpis.md`). Note: fail rate excludes No Entry / Out of Business.
- Outcomes by year / month / risk / facility / ZIP.
- Violation analysis: top codes, fail rate when cited, co-occurring pairs.
- **≥3 findings**, each as: statement → figure/table → interpretation → caveat (e.g. 2020 COVID dip, selection of inspected facilities).

## 5. Incremental processing & optimisation
- 5.1 Batch definitions (`config.yaml`) and `04_batch_table.md`.
- 5.2 Idempotency design: Bronze `replaceWhere _batch_id`, Silver/violations `MERGE` on key, Quarantine/DQ `replaceWhere`; evidence = unchanged counts after re-run + `silver_total == silver_distinct_ids` + table history.
- 5.3 Optimisation results `06_optimization.md` (pruning, caching, broadcast join).
- 5.4 `explain("formatted")` analysis: `PartitionFilters` vs full scan; `InMemoryTableScan`; `BroadcastHashJoin` + `BroadcastExchange` vs `SortMergeJoin` + two `Exchange` + `Sort`. Explain *why* times differ (and when they don't, e.g. small data, AQE).

## 6. Challenges, limitations, conclusion
## Appendix: run instructions, repo structure, screenshots (Spark UI SQL tab / Delta log folder)
