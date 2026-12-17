
### v0 initial write

```
rows = 55681
```

### v1 APPEND (year 2013)

```
rows = 76628
```

### v2 MERGE (100 updates + 50 inserts)

```
rows = 76678
```

### History after MERGE (see numTargetRowsUpdated / Inserted)

```
 version               timestamp operation                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      operationMetrics
       2 2026-12-17 18:39:06.859     MERGE {'numOutputRows': '13841', 'numTargetBytesAdded': '947604', 'numTargetRowsInserted': '50', 'numTargetFilesAdded': '2', 'numTargetRowsMatchedDeleted': '0', 'numTargetFilesRemoved': '1', 'numTargetRowsMatchedUpdated': '100', 'executionTimeMs': '5186', 'numTargetDeletionVectorsUpdated': '0', 'numTargetRowsCopied': '13691', 'rewriteTimeMs': '1458', 'numTargetRowsUpdated': '100', 'numTargetDeletionVectorsRemoved': '0', 'numTargetRowsDeleted': '0', 'scanTimeMs': '2321', 'numSourceRows': '150', 'numTargetDeletionVectorsAdded': '0', 'numTargetChangeFilesAdded': '0', 'numTargetRowsNotMatchedBySourceUpdated': '0', 'numTargetRowsNotMatchedBySourceDeleted': '0', 'numTargetBytesRemoved': '833298'}
       1 2026-12-17 18:38:57.076     WRITE                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              {'numOutputRows': '20947', 'numOutputBytes': '1501101', 'numFiles': '4'}
       0 2026-12-17 18:38:52.124     WRITE                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              {'numOutputRows': '55681', 'numOutputBytes': '3357055', 'numFiles': '4'}
```

### Time travel counts

```
VERSION AS OF 0: 55681 rows
VERSION AS OF 1: 76628 rows
VERSION AS OF 2: 76678 rows
```

### Time travel by timestamp

```
TIMESTAMP AS OF '2026-12-17 18:38:57.076000': 76628 rows
```

### Same 5 rows at version 1 (before MERGE)

```
 inspection_id result  is_fail
         88639   Pass        0
         88649   Pass        0
         88727   Pass        0
         88734   Pass        0
         88738   Pass        0
```

### Same 5 rows at version 2 (after MERGE)

```
 inspection_id result  is_fail
         88639   Fail        1
         88649   Fail        1
         88727   Fail        1
         88734   Fail        1
         88738   Fail        1
```

### SQL time travel

```
 rows_v1
   76628
```

### Append with new columns WITHOUT mergeSchema (expected failure)

```
[_LEGACY_ERROR_TEMP_DELTA_0007] A schema mismatch detected when writing to the Delta table (Table ID: 8412a18e-2687-4ad4-b54c-26883fcc36a2).
To enable schema migration using DataFrameWriter or DataStreamWriter, please set:
'.option("mergeSchema", "true")'.
For other operations, set the session configuration
spark.databricks.delta.schema.autoMerge.enabled to "true". See the documentation
specific to the operation for details.

Table schema:
root
-- inspection_id: integer (nullable = true)
-- dba_name: string (nullable = true)
-- aka_name: string (nullable = true)
-- license_no: long (nullable =
```

### Schema after mergeSchema=true

```
root
 |-- inspection_id: integer (nullable = true)
 |-- dba_name: string (nullable = true)
 |-- aka_name: string (nullable = true)
 |-- license_no: long (nullable = true)
 |-- facility_type_raw: string (nullable = true)
 |-- facility_type_std: string (nullable = true)
 |-- risk_level: integer (nullable = true)
 |-- risk_label: string (nullable = true)
 |-- address: string (nullable = true)
 |-- city: string (nullable = true)
 |-- state: string (nullable = true)
 |-- zip: string (nullable = true)
 |-- inspection_date: date (nullable = true)
 |-- inspection_date_raw: string (nullable = true)
 |-- inspection_year: integer (nullable = true)
 |-- inspection_month: integer (nullable = true)
 |-- inspection_type: string (nullable = true)
 |-- result: string (nullable = true)
 |-- latitude: double (nullable = true)
 |-- longitude: double (nullable = true)
 |-- _batch_id: integer (nullable = true)
 |-- _ingest_ts: timestamp (nullable = true)
 |-- is_fail: integer (nullable = true)
 |-- is_gradable: integer (nullable = true)
 |-- violation_count: integer (nullable = true)
 |-- data_source: string (nullable = true)
 |-- ingest_priority: integer (nullable = true)

```

### Old rows have NULL in the new columns

```
 inspection_id data_source  ingest_priority
         44259        None              NaN
         44260        None              NaN
         52251        None              NaN
```

### Table properties (constraints)

```
                                                                                                                                              properties
{'delta.constraints.id_present': 'inspection_id IS NOT NULL', 'delta.constraints.valid_risk_level': 'risk_level IS NULL OR risk_level IN ( 1 , 2 , 3 )'}
```

### Invalid row (risk_level=7) rejected by CHECK constraint

```
An error occurred while calling o242.save.
: org.apache.spark.sql.delta.schema.DeltaInvariantViolationException: [DELTA_VIOLATE_CONSTRAINT_WITH_VALUES] CHECK constraint valid_risk_level ((risk_level IS NULL) OR (risk_level IN (1, 2, 3))) violated by row with values:
 - risk_level : 7
	at org.apache.spark.sql.delta.schema.DeltaInvariantViolationException$.getConstraintViolationWithValuesException(InvariantViolationException.scala:75)
	at org.apache.spark.sql.delta.schema.DeltaInvariantViolationException$.apply(InvariantViolationException.scala:101)
	at org.apache.spark.sql.delta.schema.DeltaInv
```

### Final table history

```
 version               timestamp      operation                                                                                                                                                                                       operationParameters                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      operationMetrics
       5 2026-12-17 18:39:32.297 ADD CONSTRAINT                                                                                                                                               {'name': 'id_present', 'expr': 'inspection_id IS NOT NULL'}                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    {}
       4 2026-12-17 18:39:29.704 ADD CONSTRAINT                                                                                                                 {'name': 'valid_risk_level', 'expr': 'risk_level IS NULL OR risk_level IN ( 1 , 2 , 3 )'}                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    {}
       3 2026-12-17 18:39:25.286          WRITE                                                                                                                                                                   {'mode': 'Append', 'partitionBy': '[]'}                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 {'numOutputRows': '1000', 'numOutputBytes': '86032', 'numFiles': '1'}
       2 2026-12-17 18:39:06.859          MERGE {'matchedPredicates': '[{"actionType":"update"}]', 'predicate': '["(inspection_id#3532 = inspection_id#48)"]', 'notMatchedBySourcePredicates': '[]', 'notMatchedPredicates': '[{"actionType":"insert"}]'} {'numOutputRows': '13841', 'numTargetBytesAdded': '947604', 'numTargetRowsInserted': '50', 'numTargetFilesAdded': '2', 'numTargetRowsMatchedDeleted': '0', 'numTargetFilesRemoved': '1', 'numTargetRowsMatchedUpdated': '100', 'executionTimeMs': '5186', 'numTargetDeletionVectorsUpdated': '0', 'numTargetRowsCopied': '13691', 'rewriteTimeMs': '1458', 'numTargetRowsUpdated': '100', 'numTargetDeletionVectorsRemoved': '0', 'numTargetRowsDeleted': '0', 'scanTimeMs': '2321', 'numSourceRows': '150', 'numTargetDeletionVectorsAdded': '0', 'numTargetChangeFilesAdded': '0', 'numTargetRowsNotMatchedBySourceUpdated': '0', 'numTargetRowsNotMatchedBySourceDeleted': '0', 'numTargetBytesRemoved': '833298'}
       1 2026-12-17 18:38:57.076          WRITE                                                                                                                                                                   {'mode': 'Append', 'partitionBy': '[]'}                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              {'numOutputRows': '20947', 'numOutputBytes': '1501101', 'numFiles': '4'}
       0 2026-12-17 18:38:52.124          WRITE                                                                                                                                                            {'mode': 'ErrorIfExists', 'partitionBy': '[]'}                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              {'numOutputRows': '55681', 'numOutputBytes': '3357055', 'numFiles': '4'}
```

### DESCRIBE HISTORY silver (from the incremental batches)

```
 version operation                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          operationMetrics
       3     MERGE {'numOutputRows': '50043', 'numTargetBytesAdded': '2760250', 'numTargetRowsInserted': '0', 'numTargetFilesAdded': '3', 'numTargetRowsMatchedDeleted': '0', 'numTargetFilesRemoved': '3', 'numTargetRowsMatchedUpdated': '50043', 'executionTimeMs': '11105', 'numTargetDeletionVectorsUpdated': '0', 'numTargetRowsCopied': '0', 'rewriteTimeMs': '2080', 'numTargetRowsUpdated': '50043', 'numTargetDeletionVectorsRemoved': '0', 'numTargetRowsDeleted': '0', 'scanTimeMs': '6576', 'numSourceRows': '50043', 'numTargetDeletionVectorsAdded': '0', 'numTargetChangeFilesAdded': '0', 'numTargetRowsNotMatchedBySourceUpdated': '0', 'numTargetRowsNotMatchedBySourceDeleted': '0', 'numTargetBytesRemoved': '2759913'}
       2     MERGE           {'numOutputRows': '89296', 'numTargetBytesAdded': '4852846', 'numTargetRowsInserted': '89296', 'numTargetFilesAdded': '5', 'numTargetRowsMatchedDeleted': '0', 'numTargetFilesRemoved': '0', 'numTargetRowsMatchedUpdated': '0', 'executionTimeMs': '14502', 'numTargetDeletionVectorsUpdated': '0', 'numTargetRowsCopied': '0', 'rewriteTimeMs': '3891', 'numTargetRowsUpdated': '0', 'numTargetDeletionVectorsRemoved': '0', 'numTargetRowsDeleted': '0', 'scanTimeMs': '5693', 'numSourceRows': '89296', 'numTargetDeletionVectorsAdded': '0', 'numTargetChangeFilesAdded': '0', 'numTargetRowsNotMatchedBySourceUpdated': '0', 'numTargetRowsNotMatchedBySourceDeleted': '0', 'numTargetBytesRemoved': '0'}
       1     MERGE           {'numOutputRows': '50043', 'numTargetBytesAdded': '2759913', 'numTargetRowsInserted': '50043', 'numTargetFilesAdded': '3', 'numTargetRowsMatchedDeleted': '0', 'numTargetFilesRemoved': '0', 'numTargetRowsMatchedUpdated': '0', 'executionTimeMs': '14871', 'numTargetDeletionVectorsUpdated': '0', 'numTargetRowsCopied': '0', 'rewriteTimeMs': '1440', 'numTargetRowsUpdated': '0', 'numTargetDeletionVectorsRemoved': '0', 'numTargetRowsDeleted': '0', 'scanTimeMs': '8634', 'numSourceRows': '50043', 'numTargetDeletionVectorsAdded': '0', 'numTargetChangeFilesAdded': '0', 'numTargetRowsNotMatchedBySourceUpdated': '0', 'numTargetRowsNotMatchedBySourceDeleted': '0', 'numTargetBytesRemoved': '0'}
       0     WRITE                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              {'numOutputRows': '180675', 'numOutputBytes': '15084030', 'numFiles': '144'}
```
