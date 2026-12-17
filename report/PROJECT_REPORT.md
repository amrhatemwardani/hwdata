# Chicago Food Inspections: Spark Lakehouse Pipeline

**Course:** Big Data Engineering with Apache Spark  
**Author:** Amr Hatem Farouk  
**Repository:** https://github.com/amrhatemwardani/hwdata

## 1. Project Overview

This project implements a data engineering pipeline using Apache Spark and Delta Lake. It processes Chicago food inspection records, converts raw CSV data into Parquet, builds a Bronze-Silver-Gold lakehouse, supports incremental ingestion, applies data quality checks, and performs analytical queries and optimization experiments.

## 2. Dataset and Environment

The project uses the Chicago Food Inspections dataset.

- Total records: 320,014
- Date range: 2010-01-04 to 2026-12-16
- Raw CSV size: 341.63 MB
- Parquet size (Snappy): 109.17 MB
- Processing engine: Apache Spark 3.5.1
- Storage format: Parquet and Delta Lake 3.2.0
- Execution environment: Local Spark

Dataset statistics and metadata are available in `results/dataset_info.json` and `results/metrics.jsonl`.

## 3. CSV to Parquet Conversion

An explicit schema was used to provide consistent data types and avoid relying on automatic schema inference.

The dataset was converted from CSV to Parquet using Snappy compression and partitioned by inspection year.

### Storage comparison

| Format | Size |
|---|---:|
| Raw CSV | 341.63 MB |
| Snappy Parquet | 109.17 MB |
| Uncompressed Parquet | 293.67 MB |
| Gzip Parquet | 63.69 MB |
| Zstandard Parquet | 57.31 MB |

Snappy reduced storage size by approximately 68.1% compared with the raw CSV. Zstandard produced the smallest files, while Snappy was selected as a practical balance between compression and processing performance.

Parquet supports columnar storage, predicate pushdown, and column pruning. Query timings and physical plans are documented in `results/02_query_timing.md` and `results/plans/`.

Cold and warm query timings may differ because of caching and Spark execution overhead.

## 4. Lakehouse Architecture

The pipeline follows a multi-layer architecture:

1. **Bronze:** Stores ingested records in Delta format with ingestion metadata.
2. **Silver:** Contains cleaned and standardized inspection records.
3. **Silver Violations:** Stores individual violation records in a separate table.
4. **Quarantine:** Stores records rejected by hard data quality rules.
5. **Gold:** Contains aggregated datasets for analytical queries.

The initial batch contained 180,675 records. No records were quarantined, and no duplicate inspection IDs were found.

### Data Quality

Hard rules reject records with missing inspection IDs, invalid dates, missing results, or unknown inspection results.

Soft rules identify suspicious values without removing the records. These include invalid ZIP codes, coordinates outside the Chicago bounding box, unknown risk levels, unknown facility types, and non-Illinois state values.

Initial soft-rule failures included:

| Check | Records |
|---|---:|
| Facility type | 4,631 |
| Geographic coordinates | 590 |
| Risk level | 77 |
| State | 24 |
| ZIP code | 34 |

Soft-rule failures are reported for analysis while the affected records remain in Silver.

## 5. Incremental Processing

The full dataset was processed in three batches:

| Batch | Period | Records |
|---|---|---:|
| 1 | Through 2018-12-31 | 180,675 |
| 2 | 2019-2021 | 50,043 |
| 3 | 2022 onward | 89,296 |
| **Total** | | **320,014** |

Bronze uses Delta `replaceWhere` for batch replacement. Silver uses `MERGE` based on `inspection_id`, while violations use a composite key of `inspection_id` and `violation_seq`.

Idempotency was tested by rerunning a batch. The total record counts remained unchanged.

Final validation confirmed:
- Bronze records: 320,014
- Silver records: 320,014
- Distinct Silver inspection IDs: 320,014
- Quarantined records: 0

## 6. Delta Lake Operations

Delta operations were tested on a separate experimental table:

- Initial write: 55,681 records.
- Append: 76,628 records.
- MERGE: 100 updates and 50 inserts.
- Final table size: 76,678 records.

Time travel was verified using table versions 0, 1, and 2.

Schema evolution was tested. Adding new columns failed without schema evolution enabled and succeeded with `mergeSchema=true`.

Table constraints were also tested. Invalid risk level values, such as `risk_level = 7`, were rejected.

These operations were performed on a separate test table, not on the main 320,014-record lakehouse tables.

## 7. Performance Optimization

Several optimization techniques were evaluated:

- **Partition pruning:** Approximately 1.12x improvement in the tested warm query.
- **Caching:** Approximately 18.55x speedup for the tested three-query workload.
- **Broadcast join:** The tested warm measurement was slower than the alternative, showing that broadcast joins are not always beneficial.

The results depend on dataset size, caching state, query structure, and Spark execution decisions. Detailed measurements are available in `results/06_optimization.md`.

## 8. Data Analysis and Findings

The analytical results include inspection outcomes, monthly trends, risk levels, facility information, ZIP code summaries, and violation statistics.

Key findings:

1. The overall failure rate was approximately 22.43%.
2. Inspections with a Pass with Conditions result represented approximately 17.23%.
3. The high-risk group had a failure rate of approximately 21.84%.
4. August had a monthly failure rate of approximately 23.98%.
5. Inspections with violations had an average of 6.25 violations when failed, compared with 2.39 for passed inspections.
6. Violation code 18 was associated with a 96.67% failure rate among inspections citing it, using the analyzed minimum sample threshold.

These findings describe associations in the dataset and do not establish causation. The 2026 data covers only part of the year, so comparisons involving 2026 should be interpreted carefully.

Detailed KPIs and analysis are available in `results/07_kpis.md` and `results/07_analysis.md`.

## 9. Challenges and Limitations

- Query timings can vary between cold and warm executions.
- Broadcast joins may not improve performance for every dataset or query.
- Soft data quality failures require interpretation rather than automatic record removal.
- The 2026 dataset is incomplete for annual comparisons.
- The Delta MERGE, schema evolution, and constraint experiments were performed on a separate test table.

## 10. Conclusion

The project demonstrates an end-to-end data engineering workflow using Apache Spark and Delta Lake. It covers data ingestion, schema definition, Parquet conversion, lakehouse architecture, data quality validation, incremental processing, Delta operations, performance optimization, and analytical reporting.

The final pipeline processed 320,014 inspection records and validated that the Bronze and Silver tables contain matching record totals with unique inspection IDs.

## 11. How to Run

From the project root, activate the project environment and run:

```bash
bash scripts/run_all.sh
EOG
