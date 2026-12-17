"""Task 2: explicit-schema CSV load -> partitioned Parquet; CSV vs Parquet queries; compression tests."""
import shutil, time
from pathlib import Path
from pyspark.sql import functions as F
from pyspark.sql.types import *
from common import *

CSV_SCHEMA = StructType([
    StructField("inspection_id", IntegerType()), StructField("dba_name", StringType()),
    StructField("aka_name", StringType()), StructField("license_no", LongType()),
    StructField("facility_type", StringType()), StructField("risk", StringType()),
    StructField("address", StringType()), StructField("city", StringType()),
    StructField("state", StringType()), StructField("zip", StringType()),
    StructField("inspection_date", StringType()),  # parsed afterwards: export format varies
    StructField("inspection_type", StringType()), StructField("results", StringType()),
    StructField("violations", StringType()), StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()), StructField("location", StringType()),
])

def queries(year):
    ok = lambda: F.sum(F.when(F.col("results") == "Fail", 1).otherwise(0))
    return {
        "Q1_results_distribution": lambda d: d.groupBy("results").count().orderBy(F.desc("count")),
        "Q2_fail_rate_by_year_risk": lambda d: d.groupBy("inspection_year", "risk")
            .agg(F.count("*").alias("n"), ok().alias("fails")).orderBy("inspection_year", "risk"),
        "Q3_top_facility_types_by_fails": lambda d: d.groupBy("facility_type")
            .agg(F.count("*").alias("n"), ok().alias("fails")).where("n >= 500")
            .withColumn("fail_rate", F.col("fails") / F.col("n")).orderBy(F.desc("fail_rate")).limit(15),
        f"Q4_results_in_{year}": lambda d: d.where(F.col("inspection_year") == year)
            .groupBy("results").count(),
    }

def main():
    cfg = load_config(); P = cfg["paths"]
    spark = get_spark("02_csv_to_parquet", cfg, delta=False)
    year = cfg["dataset"]["benchmark_year"]

    raw = (spark.read.option("header", True).option("multiLine", cfg["dataset"]["csv_multiline"])
           .option("quote", '"').option("escape", '"').option("mode", "PERMISSIVE")
           .schema(CSV_SCHEMA).csv(P["raw_csv"]))
    (Path(P["results_dir"]) / "02_schema_raw.txt").write_text(raw._jdf.schema().treeString())

    d = F.col("inspection_date_parsed")
    prepared = (raw.withColumn("inspection_date_parsed", parse_date("inspection_date"))
                   .withColumn("inspection_year", F.year(d)))
    lo, hi = cfg["dataset"]["start_date"], cfg["dataset"]["end_date"]
    in_range = d >= F.lit(lo).cast("date")
    if hi:
        in_range = in_range & (d <= F.lit(hi).cast("date"))
    prepared = prepared.where(d.isNull() | in_range)   # unparseable dates are kept for DQ review

    stats = prepared.agg(F.count("*").alias("rows"), F.min(d).alias("min_date"),
                         F.max(d).alias("max_date"),
                         F.sum(F.when(d.isNull(), 1).otherwise(0)).alias("null_dates")).first().asDict()
    print(stats); record(cfg, "dataset_stats", stats)

    # ---- write main Parquet (snappy, partitioned by year) ----
    shutil.rmtree(P["parquet_dir"], ignore_errors=True)
    t = time.perf_counter()
    (prepared.repartition("inspection_year").write.mode("overwrite")
        .partitionBy("inspection_year").option("compression", "snappy").parquet(P["parquet_dir"]))
    write_s = round(time.perf_counter() - t, 2)
    pq = spark.read.parquet(P["parquet_dir"])
    assert pq.count() == stats["rows"], "row count mismatch CSV vs Parquet"

    # ---- storage ----
    csv_mb, pq_mb = dir_size_mb(P["raw_csv"]), dir_size_mb(P["parquet_dir"])
    save_md(cfg, "02_storage.md", "CSV vs Parquet storage", [
        {"format": "CSV", "size_mb": csv_mb, "write_s": "-"},
        {"format": "Parquet (snappy, partitioned by inspection_year)", "size_mb": pq_mb, "write_s": write_s},
        {"format": "ratio CSV/Parquet", "size_mb": round(csv_mb / pq_mb, 2), "write_s": "-"}])

    # ---- equivalent queries on both formats ----
    rows = []
    for name, q in queries(year).items():
        csv_q, pq_q = q(prepared), q(pq)
        c = bench(cfg, f"{name} | CSV", lambda: csv_q.collect())
        p = bench(cfg, f"{name} | Parquet", lambda: pq_q.collect())
        save_plan(cfg, f"02_{name}_csv", csv_q); save_plan(cfg, f"02_{name}_parquet", pq_q)
        rows.append({"query": name, "csv_cold_s": c["cold_s"], "csv_warm_s": c["warm_median_s"],
                     "parquet_cold_s": p["cold_s"], "parquet_warm_s": p["warm_median_s"],
                     "speedup_warm": round(c["warm_median_s"] / max(p["warm_median_s"], 1e-3), 1)})
    save_md(cfg, "02_query_timing.md", "Query timing: CSV vs Parquet", rows)

    # ---- compression comparison ----
    src = spark.read.parquet(P["parquet_dir"]); comp = []
    q2 = queries(year)["Q2_fail_rate_by_year_risk"]
    for codec in ["uncompressed", "snappy", "gzip", "zstd"]:
        out = f"{P['experiments_dir']}/codec_{codec}"; shutil.rmtree(out, ignore_errors=True)
        t = time.perf_counter()
        src.repartition("inspection_year").write.mode("overwrite").partitionBy("inspection_year") \
           .option("compression", codec).parquet(out)
        w = round(time.perf_counter() - t, 2)
        df = q2(spark.read.parquet(out))
        b = bench(cfg, f"compression={codec} | Q2", lambda: df.collect())
        comp.append({"codec": codec, "size_mb": dir_size_mb(out), "write_s": w,
                     "q2_cold_s": b["cold_s"], "q2_warm_s": b["warm_median_s"]})
    save_md(cfg, "02_compression.md", "Parquet compression codecs", comp)
    spark.stop()

if __name__ == "__main__":
    main()
