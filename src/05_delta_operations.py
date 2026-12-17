"""Task 3.5: APPEND, MERGE, Time Travel, schema evolution, history, constraints (on a demo copy of Silver)."""
import shutil
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from common import *

cfg = load_config()
spark = get_spark("05_delta_ops", cfg)
rep = Report(cfg, "05_delta_operations.md")
silver = spark.read.format("delta").load(delta_path(cfg, "silver"))
demo = delta_path(cfg, "demo_inspections"); shutil.rmtree(demo, ignore_errors=True)
cnt = lambda **kw: (spark.read.format("delta").options(**kw).load(demo)).count()
hist = lambda: DeltaTable.forPath(spark, demo).history().select(
    "version", "timestamp", "operation", "operationMetrics")

# v0: initial write
silver.where("inspection_year <= 2012").write.format("delta").save(demo)
rep.add("v0 initial write", f"rows = {cnt()}")

# v1: APPEND
silver.where("inspection_year = 2013").write.format("delta").mode("append").save(demo)
rep.add("v1 APPEND (year 2013)", f"rows = {cnt()}")

# v2: MERGE = update 100 existing rows + insert 50 new rows
existing = silver.where("inspection_year <= 2012").limit(100)
upd = existing.withColumn("result", F.lit("Fail")).withColumn("is_fail", F.lit(1))
new = silver.where("inspection_year = 2014").limit(50)
ids = [r[0] for r in existing.select("inspection_id").collect()]
(DeltaTable.forPath(spark, demo).alias("t").merge(upd.unionByName(new).alias("s"), "t.inspection_id = s.inspection_id")
    .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
rep.add("v2 MERGE (100 updates + 50 inserts)", f"rows = {cnt()}")
rep.df("History after MERGE (see numTargetRowsUpdated / Inserted)", hist(), 10)

# Time travel
rep.add("Time travel counts", "\n".join(f"VERSION AS OF {v}: {cnt(versionAsOf=v)} rows" for v in (0, 1, 2)))
ts = DeltaTable.forPath(spark, demo).history().where("version = 1").select("timestamp").first()[0]
rep.add("Time travel by timestamp", f"TIMESTAMP AS OF '{ts}': {cnt(timestampAsOf=str(ts))} rows")
rd = lambda v: spark.read.format("delta").option("versionAsOf", v).load(demo).where(F.col("inspection_id").isin(ids[:5]))
rep.df("Same 5 rows at version 1 (before MERGE)", rd(1).select("inspection_id", "result", "is_fail"))
rep.df("Same 5 rows at version 2 (after MERGE)", rd(2).select("inspection_id", "result", "is_fail"))
rep.df("SQL time travel", spark.sql(f"SELECT count(*) AS rows_v1 FROM delta.`{demo}` VERSION AS OF 1"))

# Schema evolution
evo = (silver.where("inspection_year = 2015").limit(1000)
       .withColumn("data_source", F.lit("chicago_open_data")).withColumn("ingest_priority", F.lit(1)))
try:
    evo.write.format("delta").mode("append").save(demo)
    rep.add("Append with new columns WITHOUT mergeSchema", "unexpectedly succeeded")
except Exception as e:
    rep.add("Append with new columns WITHOUT mergeSchema (expected failure)", str(e)[:600])
evo.write.format("delta").mode("append").option("mergeSchema", "true").save(demo)
cur = spark.read.format("delta").load(demo)
rep.add("Schema after mergeSchema=true", cur._jdf.schema().treeString())
rep.df("Old rows have NULL in the new columns", cur.where("inspection_year <= 2012")
       .select("inspection_id", "data_source", "ingest_priority"), 3)

# Constraints
spark.sql(f"ALTER TABLE delta.`{demo}` ADD CONSTRAINT valid_risk_level CHECK (risk_level IS NULL OR risk_level IN (1,2,3))")
spark.sql(f"ALTER TABLE delta.`{demo}` ADD CONSTRAINT id_present CHECK (inspection_id IS NOT NULL)")
rep.df("Table properties (constraints)", spark.sql(f"DESCRIBE DETAIL delta.`{demo}`").select("properties"))
bad = (silver.limit(1).withColumn("risk_level", F.lit(7))
       .withColumn("data_source", F.lit("bad")).withColumn("ingest_priority", F.lit(9)))
try:
    bad.write.format("delta").mode("append").save(demo)
    rep.add("Invalid row (risk_level=7)", "unexpectedly accepted")
except Exception as e:
    rep.add("Invalid row (risk_level=7) rejected by CHECK constraint", str(e)[:600])

rep.df("Final table history", DeltaTable.forPath(spark, demo).history().select(
    "version", "timestamp", "operation", "operationParameters", "operationMetrics"), 20)
rep.df("DESCRIBE HISTORY silver (from the incremental batches)",
       spark.sql(f"DESCRIBE HISTORY delta.`{delta_path(cfg, 'silver')}`").select("version", "operation", "operationMetrics"), 20)
spark.stop()
