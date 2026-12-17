"""Task 5.3/5.4: before/after performance of partition pruning, caching and broadcast join + formatted plans."""
import shutil
from pyspark.sql import functions as F
from common import *

cfg = load_config(); P = cfg["paths"]
spark = get_spark("06_optimization", cfg)
year = cfg["dataset"]["benchmark_year"]
rows = []

def compare(technique, before_label, after_label, b, a):
    rows.append({"technique": technique, "before": before_label, "before_cold_s": b["cold_s"],
                 "before_warm_s": b["warm_median_s"], "after": after_label, "after_cold_s": a["cold_s"],
                 "after_warm_s": a["warm_median_s"],
                 "warm_speedup": round(b["warm_median_s"] / max(a["warm_median_s"], 1e-3), 2)})

# ---- 1. Partition pruning (Parquet partitioned by year vs. unpartitioned copy) ----
flat = f"{P['experiments_dir']}/unpartitioned"
shutil.rmtree(flat, ignore_errors=True)
spark.read.parquet(P["parquet_dir"]).coalesce(4).write.mode("overwrite").parquet(flat)
q = lambda path: spark.read.parquet(path).where(F.col("inspection_year") == year).groupBy("results").count()
q_flat, q_part = q(flat), q(P["parquet_dir"])
b = bench(cfg, "pruning | unpartitioned", lambda: q_flat.collect())
a = bench(cfg, "pruning | partitioned", lambda: q_part.collect())
save_plan(cfg, "06_pruning_unpartitioned", q_flat); save_plan(cfg, "06_pruning_partitioned", q_part)
compare("Partition pruning", "unpartitioned Parquet", "partitioned by year", b, a)

# ---- 2. Caching (repeated analytical queries over Silver) ----
silver = spark.read.format("delta").load(delta_path(cfg, "silver"))
def workload(df):
    df.groupBy("facility_type_std").agg(F.avg("violation_count")).collect()
    df.groupBy("inspection_year", "risk_label").agg(F.sum("is_fail")).collect()
    df.where("is_fail = 1").groupBy("zip").count().collect()
b = bench(cfg, "caching | no cache (3 queries)", lambda: workload(silver))
cached = silver.cache()
mat = bench(cfg, "caching | materialising cache (count)", lambda: cached.count(), runs=1)
a = bench(cfg, "caching | cached (3 queries)", lambda: workload(cached))
save_plan(cfg, "06_cache_uncached", silver.where("is_fail = 1").groupBy("zip").count())
save_plan(cfg, "06_cache_cached", cached.where("is_fail = 1").groupBy("zip").count())
compare("Caching", "Delta Silver, no cache", f"cached (one-off cost {mat['cold_s']}s)", b, a)
cached.unpersist()

# ---- 3. Broadcast join vs sort-merge join ----
viol = spark.read.format("delta").load(delta_path(cfg, "silver_violations"))
dim = (spark.read.format("delta").load(delta_path(cfg, "gold_violation_summary"))
     .select("violation_code", F.col("violation_desc").alias("dim_violation_desc")))
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")   # disable auto-broadcast
spark.conf.set("spark.sql.adaptive.enabled", "false")          # keep the plans deterministic for the comparison
j = lambda hint: (viol.join(dim.hint(hint), "violation_code")
                  .groupBy("dim_violation_desc").count().orderBy(F.desc("count")).limit(10))
j_smj, j_bc = j("merge"), j("broadcast")
b = bench(cfg, "join | sort-merge", lambda: j_smj.collect())
a = bench(cfg, "join | broadcast", lambda: j_bc.collect())
save_plan(cfg, "06_join_sortmerge", j_smj); save_plan(cfg, "06_join_broadcast", j_bc)
compare("Broadcast join", "SortMergeJoin", "BroadcastHashJoin", b, a)

save_md(cfg, "06_optimization.md", "Optimisation before/after", rows)
spark.stop()
