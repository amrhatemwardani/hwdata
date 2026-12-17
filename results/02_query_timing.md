### Query timing: CSV vs Parquet

| query | csv_cold_s | csv_warm_s | parquet_cold_s | parquet_warm_s | speedup_warm |
|---|---|---|---|---|---|
| Q1_results_distribution | 113.442 | 0.755 | 4.226 | 0.205 | 3.7 |
| Q2_fail_rate_by_year_risk | 28.942 | 1.082 | 6.35 | 0.526 | 2.1 |
| Q3_top_facility_types_by_fails | 68.179 | 0.394 | 3.468 | 0.537 | 0.7 |
| Q4_results_in_2019 | 60.384 | 0.168 | 0.947 | 0.257 | 0.7 |
