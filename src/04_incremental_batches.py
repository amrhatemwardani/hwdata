"""Task 5.1/5.2: process batches 2..N incrementally, then RE-RUN a batch to prove idempotency."""
from common import *
import pipeline

cfg = load_config()
spark = get_spark("04_incremental", cfg)
rep = Report(cfg, "04_incremental.md")
rows = []
for b in cfg["batches"][1:]:
    s = pipeline.run_batch(spark, cfg, b); rows.append(s)

before = rows[-1]
rerun_batch = cfg["batches"][1]
after = pipeline.run_batch(spark, cfg, rerun_batch)
ok = all(before[k] == after[k] for k in ("bronze_total", "silver_total", "quarantine_total"))
rows.append({**after, "batch_name": f"RE-RUN of {rerun_batch['name']}"})
cols = ["batch_name", "input_rows", "quarantined", "duplicates_removed", "bronze_total",
        "silver_total", "silver_distinct_ids", "quarantine_total", "seconds"]
save_md(cfg, "04_batch_table.md", "Batch runs (last row = idempotency re-run)",
        [{c: r.get(c) for c in cols} for r in rows])
rep.add("Idempotency check", f"Totals unchanged after re-running batch {rerun_batch['id']}: {ok}\n"
        f"silver_total == silver_distinct_ids: {after['silver_total'] == after['silver_distinct_ids']}")
assert ok and after["silver_total"] == after["silver_distinct_ids"], "Idempotency violated!"

from delta.tables import DeltaTable
for n in ["bronze", "silver"]:
    h = DeltaTable.forPath(spark, delta_path(cfg, n)).history()
    rep.df(f"History: {n}", h.select("version", "timestamp", "operation", "operationParameters"), 30)
spark.stop()
