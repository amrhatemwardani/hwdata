"""Task 3: build Bronze/Silver/Gold from Parquet. Runs the INITIAL load (batch 1) on a fresh lakehouse."""
import shutil
from common import *
import pipeline

cfg = load_config()
spark = get_spark("03_build_lakehouse", cfg)
shutil.rmtree(cfg["paths"]["delta_dir"], ignore_errors=True)
stats = pipeline.run_batch(spark, cfg, cfg["batches"][0])

rep = Report(cfg, "03_lakehouse.md")
rd = lambda n: spark.read.format("delta").load(delta_path(cfg, n))
for n in ["bronze", "silver", "silver_violations", "quarantine"]:
    rep.add(f"Schema: {n}", rd(n)._jdf.schema().treeString())
rep.df("Silver sample", rd("silver"), 10)
rep.df("Silver violations sample", rd("silver_violations"), 10)
rep.df("Data quality results", rd("dq_results").drop("run_ts").orderBy("severity", "rule"), 30)
rep.df("Quarantine review (failed rules, counts)", rd("quarantine").groupBy("_failed_rules").count(), 20)
rep.df("Quarantine sample", rd("quarantine").select("inspection_id", "inspection_date_raw", "result", "_failed_rules"), 10)
rep.add("Batch statistics", str(stats))
spark.stop()
