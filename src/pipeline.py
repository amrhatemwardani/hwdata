"""Lakehouse pipeline: Parquet -> Bronze -> Silver (+violations, quarantine, DQ) -> Gold.
Every layer is written idempotently, so re-running a batch never creates duplicates."""
import time, datetime
from pyspark.sql import functions as F, Window
from pyspark.sql.types import *
from delta.tables import DeltaTable
from common import delta_path, record

KNOWN_RESULTS = ["Pass", "Pass with Conditions", "Fail", "Out Of Business",
                 "No Entry", "Not Ready", "Business Not Located"]


def _txt(c):
    t = F.trim(F.col(c))
    return F.when(t == "", F.lit(None)).otherwise(t)


def batch_condition(batch, is_first):
    d = F.col("inspection_date_parsed"); cond = F.lit(True)
    if batch.get("start"): cond = cond & (d >= F.lit(batch["start"]).cast("date"))
    if batch.get("end"):   cond = cond & (d <= F.lit(batch["end"]).cast("date"))
    return (cond | d.isNull()) if is_first else cond


def _exists(spark, path):
    return DeltaTable.isDeltaTable(spark, path)


def replace_batch(spark, df, path, batch_id, partition=None):
    """Idempotent write: replace only the rows that belong to this batch."""
    w = df.write.format("delta")
    if partition: w = w.partitionBy(partition)
    if _exists(spark, path):
        w.mode("overwrite").option("replaceWhere", f"_batch_id = {batch_id}").save(path)
    else:
        w.mode("overwrite").save(path)


def upsert(spark, df, path, keys, partition=None):
    """Idempotent write: MERGE on business key."""
    if _exists(spark, path):
        cond = " AND ".join(f"t.{k} <=> s.{k}" for k in keys)
        (DeltaTable.forPath(spark, path).alias("t").merge(df.alias("s"), cond)
            .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    else:
        w = df.write.format("delta")
        if partition: w = w.partitionBy(partition)
        w.save(path)


def overwrite(df, path):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)


# ------------------------------------------------------------------ BRONZE
def load_bronze(spark, cfg, batch, is_first):
    raw = spark.read.parquet(cfg["paths"]["parquet_dir"]).where(batch_condition(batch, is_first))
    df = (raw.withColumn("_batch_id", F.lit(batch["id"]))
             .withColumn("_ingest_ts", F.current_timestamp())
             .withColumn("_source_file", F.input_file_name()))
    replace_batch(spark, df, delta_path(cfg, "bronze"), batch["id"], partition="inspection_year")


# ------------------------------------------------------------------ SILVER









def clean(b):
    res = _txt("results"); r = _txt("risk"); ft = F.lower(_txt("facility_type"))
    lat, lon = F.col("latitude"), F.col("longitude")


    geo_ok = lat.between(41.6, 42.1) & lon.between(-87.95, -87.5)
    facility = (F.when(ft.isNull(), "Unknown").when(ft.rlike("restaurant"), "Restaurant")
                .when(ft.rlike("grocery"), "Grocery Store").when(ft.rlike("school"), "School")
                .when(ft.rlike("bakery"), "Bakery").when(ft.rlike("day ?care"), "Daycare")
                .when(ft.rlike("liquor"), "Liquor").otherwise(F.initcap(ft)))
    result = (F.when(res.isNull(), F.lit(None))
              .when(res.rlike(r"(?i)^pass\s*w/\s*conditions?$"), "Pass with Conditions")
              .otherwise(F.initcap(res)))
    d = F.col("inspection_date_parsed")
    return b.select(
        "inspection_id", _txt("dba_name").alias("dba_name"), _txt("aka_name").alias("aka_name"),
        "license_no", _txt("facility_type").alias("facility_type_raw"), facility.alias("facility_type_std"),
        F.regexp_extract(r, r"Risk (\d)", 1).cast("int").alias("risk_level"),
        F.when(F.regexp_extract(r, r"Risk (\d)", 1) != "", F.regexp_extract(r, r"\((\w+)\)", 1)).alias("risk_label"),
        _txt("address").alias("address"), F.upper(_txt("city")).alias("city"),
        F.upper(_txt("state")).alias("state"),
        F.when(F.regexp_extract(_txt("zip"), r"^(\d{5})", 1) != "", F.regexp_extract(_txt("zip"), r"^(\d{5})", 1)).alias("zip"),
        d.alias("inspection_date"), F.col("inspection_date").alias("inspection_date_raw"),
        F.year(d).alias("inspection_year"), F.month(d).alias("inspection_month"),
        F.initcap(_txt("inspection_type")).alias("inspection_type"), result.alias("result"),
        _txt("violations").alias("violations"),
        F.when(geo_ok, lat).alias("latitude"), F.when(geo_ok, lon).alias("longitude"),
        "_batch_id", "_ingest_ts")


def build_silver(spark, cfg, batch):
    bronze = spark.read.format("delta").load(delta_path(cfg, "bronze")).where(F.col("_batch_id") == batch["id"])
    c = clean(bronze)

    HARD_RULES = {
        "inspection_id_not_null": F.col("inspection_id").isNotNull(),
        "inspection_date_valid": F.col("inspection_date").between(F.lit("2010-01-01").cast("date"), F.current_date()),
        "result_not_null": F.col("result").isNotNull(),
        "result_in_known_set": F.col("result").isin(KNOWN_RESULTS),
    }

    SOFT_RULES = {
        "risk_known": F.col("risk_level").isNotNull(),
        "zip_valid_5_digits": F.col("zip").isNotNull(),
        "geo_inside_chicago_bbox": F.col("latitude").isNotNull(),
        "facility_type_known": F.col("facility_type_std") != "Unknown",
        "state_is_IL": F.col("state") == "IL",
    }


    checks = [F.when(~F.coalesce(cond, F.lit(False)), F.lit(n)) for n, cond in HARD_RULES.items()]
    flagged = c.withColumn("_failed_rules", F.filter(F.array(*checks), lambda x: x.isNotNull())).cache()

    # --- data-quality metrics (one pass) ---
    aggs = [F.count("*").alias("_total")]
    for sev, rules in (("hard", HARD_RULES), ("soft", SOFT_RULES)):
        for n, cond in rules.items():
            aggs.append(F.sum(F.when(~F.coalesce(cond, F.lit(False)), 1).otherwise(0)).alias(f"{sev}|{n}"))
    m = flagged.agg(*aggs).first().asDict(); total = m.pop("_total")

    invalid = flagged.where(F.size("_failed_rules") > 0)
    valid = flagged.where(F.size("_failed_rules") == 0)
    w = Window.partitionBy("inspection_id").orderBy(F.col("_ingest_ts").desc(), F.col("inspection_date").desc())
    deduped = (valid.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn", "_failed_rules")).cache()
    n_valid, n_dedup = valid.count(), deduped.count()
    m["hard|duplicate_inspection_id_removed"] = n_valid - n_dedup

    now = datetime.datetime.now()
    dq_rows = [(batch["id"], k.split("|")[1], k.split("|")[0], int(v or 0), int(total), now) for k, v in m.items()]
    dq = spark.createDataFrame(dq_rows, StructType([
        StructField("_batch_id", IntegerType()), StructField("rule", StringType()),
        StructField("severity", StringType()), StructField("failed_rows", LongType()),
        StructField("total_rows", LongType()), StructField("run_ts", TimestampType())]))

    # --- silver main + parsed violations ---
    silver = (deduped.withColumn("is_fail", (F.col("result") == "Fail").cast("int"))
        .withColumn("is_gradable", F.col("result").isin("Pass", "Pass with Conditions", "Fail").cast("int"))
        .withColumn("violation_count", F.when(F.col("violations").isNull(), 0)
                    .otherwise(F.size(F.split("violations", r"\s\|\s"))))
        .drop("violations"))
    items = deduped.where(F.col("violations").isNotNull()).select(
        "inspection_id", "inspection_date", "inspection_year", "_batch_id",
        F.posexplode(F.split("violations", r"\s\|\s")).alias("violation_seq", "item"))
    viol = items.select(
        "inspection_id", "inspection_date", "inspection_year", "_batch_id", "violation_seq",
        F.regexp_extract("item", r"^\s*(\d+)\.", 1).cast("int").alias("violation_code"),
        F.trim(F.regexp_extract("item", r"^\s*\d+\.\s*(.*?)(?:\s+-\s+Comments:|$)", 1)).alias("violation_desc"),
        F.trim(F.regexp_extract("item", r"(?s)Comments:\s*(.*)$", 1)).alias("violation_comment"),
    ).withColumn("violation_category", F.when(F.col("violation_code") <= 14, "Critical")
                 .when(F.col("violation_code") <= 29, "Serious").otherwise("Minor"))

    upsert(spark, silver, delta_path(cfg, "silver"), ["inspection_id"], partition="inspection_year")
    upsert(spark, viol, delta_path(cfg, "silver_violations"), ["inspection_id", "violation_seq"], partition="inspection_year")
    q = invalid.withColumn("_failed_rules", F.concat_ws(",", "_failed_rules")).drop("violations")
    replace_batch(spark, q, delta_path(cfg, "quarantine"), batch["id"])
    replace_batch(spark, dq, delta_path(cfg, "dq_results"), batch["id"])
    flagged.unpersist(); deduped.unpersist()
    return {"input_rows": total, "quarantined": total - n_valid, "duplicates_removed": n_valid - n_dedup, "silver_rows_in_batch": n_dedup}


# ------------------------------------------------------------------ GOLD
def build_gold(spark, cfg):
    s = spark.read.format("delta").load(delta_path(cfg, "silver"))
    v = spark.read.format("delta").load(delta_path(cfg, "silver_violations"))
    base = [F.count("*").alias("inspections"), F.sum("is_gradable").alias("gradable"),
            F.sum("is_fail").alias("fails"),
            F.sum(F.when(F.col("result") == "Pass with Conditions", 1).otherwise(0)).alias("pass_with_conditions"),
            F.sum(F.when(F.col("result") == "Pass", 1).otherwise(0)).alias("passes"),
            F.round(F.avg("violation_count"), 2).alias("avg_violations")]
    rate = lambda df: df.withColumn("fail_rate", F.round(F.col("fails") / F.col("gradable"), 4))

    overwrite(rate(s.groupBy("inspection_year", "inspection_month").agg(*base)), delta_path(cfg, "gold_monthly_outcomes"))
    overwrite(rate(s.groupBy("facility_type_std", "risk_label").agg(*base)), delta_path(cfg, "gold_facility_risk"))
    overwrite(rate(s.where("zip is not null").groupBy("zip").agg(*base, F.avg("latitude").alias("lat"), F.avg("longitude").alias("lon"))),
              delta_path(cfg, "gold_zip_summary"))
    joined = v.join(s.select("inspection_id", "is_fail"), "inspection_id")
    overwrite(joined.groupBy("violation_code", "violation_category").agg(
        F.max("violation_desc").alias("violation_desc"), F.count("*").alias("occurrences"),
        F.countDistinct("inspection_id").alias("inspections_with_violation"),
        F.countDistinct(F.when(F.col("is_fail") == 1, F.col("inspection_id"))).alias("failed_inspections_with_violation")),
        delta_path(cfg, "gold_violation_summary"))


# ------------------------------------------------------------------ ORCHESTRATION
def run_batch(spark, cfg, batch):
    first = batch["id"] == cfg["batches"][0]["id"]
    t = time.perf_counter()
    load_bronze(spark, cfg, batch, first)
    stats = build_silver(spark, cfg, batch)
    build_gold(spark, cfg)
    rd = lambda n: spark.read.format("delta").load(delta_path(cfg, n))
    silver = rd("silver")
    stats.update({"batch_id": batch["id"], "batch_name": batch["name"],
                  "seconds": round(time.perf_counter() - t, 2),
                  "bronze_total": rd("bronze").count(), "silver_total": silver.count(),
                  "silver_distinct_ids": silver.select("inspection_id").distinct().count(),
                  "quarantine_total": rd("quarantine").count()})
    record(cfg, "batch_run", stats); print("[batch]", stats)
    return stats
