
### Idempotency check

```
Totals unchanged after re-running batch 2: True
silver_total == silver_distinct_ids: True
```

### History: bronze

```
 version               timestamp operation                                                                       operationParameters
       3 2026-12-17 18:36:22.397     WRITE {'mode': 'Overwrite', 'partitionBy': '["inspection_year"]', 'predicate': '_batch_id = 2'}
       2 2026-12-17 18:34:35.795     WRITE {'mode': 'Overwrite', 'partitionBy': '["inspection_year"]', 'predicate': '_batch_id = 3'}
       1 2026-12-17 18:32:44.521     WRITE {'mode': 'Overwrite', 'partitionBy': '["inspection_year"]', 'predicate': '_batch_id = 2'}
       0 2026-12-17 18:21:06.843     WRITE                               {'mode': 'Overwrite', 'partitionBy': '["inspection_year"]'}
```

### History: silver

```
 version               timestamp operation                                                                                                                                                                                             operationParameters
       3 2026-12-17 18:36:41.192     MERGE {'matchedPredicates': '[{"actionType":"update"}]', 'predicate': '["(inspection_id#40026 <=> inspection_id#36586)"]', 'notMatchedBySourcePredicates': '[]', 'notMatchedPredicates': '[{"actionType":"insert"}]'}
       2 2026-12-17 18:34:58.314     MERGE {'matchedPredicates': '[{"actionType":"update"}]', 'predicate': '["(inspection_id#23255 <=> inspection_id#19815)"]', 'notMatchedBySourcePredicates': '[]', 'notMatchedPredicates': '[{"actionType":"insert"}]'}
       1 2026-12-17 18:33:10.264     MERGE   {'matchedPredicates': '[{"actionType":"update"}]', 'predicate': '["(inspection_id#5238 <=> inspection_id#1768)"]', 'notMatchedBySourcePredicates': '[]', 'notMatchedPredicates': '[{"actionType":"insert"}]'}
       0 2026-12-17 18:24:29.907     WRITE                                                                                                                                                 {'mode': 'ErrorIfExists', 'partitionBy': '["inspection_year"]'}
```
