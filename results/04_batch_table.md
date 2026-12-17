### Batch runs (last row = idempotency re-run)

| batch_name | input_rows | quarantined | duplicates_removed | bronze_total | silver_total | silver_distinct_ids | quarantine_total | seconds |
|---|---|---|---|---|---|---|---|---|
| inc_2019_2021 | 50043 | 0 | 0 | 230718 | 230718 | 230718 | 0 | 122.73 |
| inc_2022_on | 89296 | 0 | 0 | 320014 | 320014 | 320014 | 0 | 98.51 |
| RE-RUN of inc_2019_2021 | 50043 | 0 | 0 | 320014 | 320014 | 320014 | 0 | 92.52 |
