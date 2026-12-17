### Optimisation before/after

| technique | before | before_cold_s | before_warm_s | after | after_cold_s | after_warm_s | warm_speedup |
|---|---|---|---|---|---|---|---|
| Partition pruning | unpartitioned Parquet | 0.923 | 0.082 | partitioned by year | 0.411 | 0.073 | 1.12 |
| Caching | Delta Silver, no cache | 26.288 | 19.202 | cached (one-off cost 7.212s) | 0.861 | 1.035 | 18.55 |
| Broadcast join | SortMergeJoin | 9.299 | 0.127 | BroadcastHashJoin | 6.962 | 0.154 | 0.82 |
