"""Task 4: KPIs, outcome analysis, violation patterns, charts. Reads Silver/Gold with Spark SQL."""
from pathlib import Path
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
from common import *

cfg = load_config(); R = Path(cfg["paths"]["results_dir"]); (R / "figures").mkdir(exist_ok=True)
spark = get_spark("07_analysis", cfg)
for n in ["silver", "silver_violations", "quarantine", "dq_results", "gold_monthly_outcomes",
          "gold_facility_risk", "gold_zip_summary", "gold_violation_summary"]:
    spark.read.format("delta").load(delta_path(cfg, n)).createOrReplaceTempView(n)
rep = Report(cfg, "07_analysis.md")
sql = lambda q: spark.sql(q)

# ---------------- KPIs ----------------
kpis = sql("""
WITH s AS (SELECT * FROM silver),
crit AS (SELECT COUNT(DISTINCT v.inspection_id) n FROM silver_violations v JOIN silver s USING(inspection_id)
         WHERE v.violation_category='Critical' AND s.is_gradable=1),
dq AS (SELECT 1 - SUM(failed_rows)/MAX(total_rows) AS r FROM dq_results WHERE severity='hard' AND rule <> 'duplicate_inspection_id_removed' GROUP BY _batch_id)
SELECT 'KPI1 Overall fail rate (Fail / gradable)' AS kpi, ROUND(SUM(is_fail)/SUM(is_gradable),4) AS value FROM s
UNION ALL SELECT 'KPI2 Pass-with-conditions rate', ROUND(SUM(CASE WHEN result='Pass with Conditions' THEN 1 ELSE 0 END)/SUM(is_gradable),4) FROM s
UNION ALL SELECT 'KPI3 High-risk (Risk 1) fail rate', ROUND(SUM(CASE WHEN risk_level=1 THEN is_fail END)/SUM(CASE WHEN risk_level=1 THEN is_gradable END),4) FROM s
UNION ALL SELECT 'KPI4 Avg violations per inspection (failed)', ROUND(AVG(CASE WHEN is_fail=1 THEN violation_count END),2) FROM s
UNION ALL SELECT 'KPI4b Avg violations per inspection (passed)', ROUND(AVG(CASE WHEN result='Pass' THEN violation_count END),2) FROM s
UNION ALL SELECT 'KPI5 Share of gradable inspections with >=1 critical violation', ROUND((SELECT n FROM crit)/SUM(is_gradable),4) FROM s
UNION ALL SELECT 'KPI6 No-entry / out-of-business rate (all inspections)', ROUND(SUM(CASE WHEN result IN ('No Entry','Out of Business','Business Not Located') THEN 1 ELSE 0 END)/COUNT(*),4) FROM s
UNION ALL SELECT 'KPI7 Quarantined share of ingested records', ROUND((SELECT COUNT(*) FROM quarantine)/((SELECT COUNT(*) FROM quarantine)+COUNT(*)),4) FROM s
""")
rep.df("KPIs", kpis, 20)
save_md(cfg, "07_kpis.md", "KPIs", [r.asDict() for r in kpis.collect()])

# ---------------- outcomes ----------------
yearly = sql("SELECT inspection_year, SUM(inspections) n, SUM(fails) fails, ROUND(SUM(fails)/SUM(gradable),4) fail_rate "
             "FROM gold_monthly_outcomes GROUP BY inspection_year ORDER BY 1").toPandas()
rep.add("Fail rate by year", yearly.to_string(index=False))
monthly = sql("SELECT inspection_month, ROUND(SUM(fails)/SUM(gradable),4) fail_rate FROM gold_monthly_outcomes GROUP BY 1 ORDER BY 1").toPandas()
rep.add("Fail rate by calendar month (seasonality)", monthly.to_string(index=False))
risk = sql("SELECT risk_label, SUM(inspections) n, ROUND(SUM(fails)/SUM(gradable),4) fail_rate, ROUND(SUM(avg_violations*inspections)/SUM(inspections),2) avg_violations "
           "FROM gold_facility_risk WHERE risk_label IS NOT NULL GROUP BY 1 ORDER BY fail_rate DESC").toPandas()
rep.add("Outcomes by risk level", risk.to_string(index=False))
fac = sql("SELECT facility_type_std, SUM(inspections) n, ROUND(SUM(fails)/SUM(gradable),4) fail_rate FROM gold_facility_risk "
          "GROUP BY 1 HAVING SUM(inspections) >= 1000 ORDER BY fail_rate DESC LIMIT 10").toPandas()
rep.add("Highest fail rate by facility type (n >= 1000)", fac.to_string(index=False))
zips = sql("SELECT zip, inspections, fails, fail_rate FROM gold_zip_summary WHERE inspections >= 500 ORDER BY fail_rate DESC LIMIT 10").toPandas()
rep.add("Highest fail rate by ZIP (n >= 500)", zips.to_string(index=False))
results_mix = sql("SELECT result, COUNT(*) n, ROUND(COUNT(*)*100/SUM(COUNT(*)) OVER(),2) pct FROM silver GROUP BY 1 ORDER BY n DESC").toPandas()
rep.add("Overall results distribution", results_mix.to_string(index=False))

# ---------------- violations ----------------
top = sql("""SELECT violation_code, violation_category, SUBSTRING(violation_desc,1,60) AS description, inspections_with_violation,
  failed_inspections_with_violation,
  ROUND(failed_inspections_with_violation / (SELECT SUM(is_fail) FROM silver),4) AS share_of_failed_inspections,
  ROUND(failed_inspections_with_violation / inspections_with_violation,4) AS fail_rate_when_cited
  FROM gold_violation_summary ORDER BY inspections_with_violation DESC LIMIT 10""").toPandas()
rep.add("Top 10 most-cited violations", top.to_string(index=False))
lift = sql("""SELECT violation_code, SUBSTRING(violation_desc,1,60) description, inspections_with_violation,
  ROUND(failed_inspections_with_violation/inspections_with_violation,4) fail_rate_when_cited
  FROM gold_violation_summary WHERE inspections_with_violation >= 1000 ORDER BY fail_rate_when_cited DESC LIMIT 10""").toPandas()
rep.add("Violations most associated with failure (n >= 1000)", lift.to_string(index=False))
pair = sql("""SELECT a.violation_code AS code_a, b.violation_code AS code_b, COUNT(*) AS together
  FROM silver_violations a JOIN silver_violations b ON a.inspection_id=b.inspection_id AND a.violation_code < b.violation_code
  JOIN silver s ON s.inspection_id=a.inspection_id WHERE s.is_fail=1 GROUP BY 1,2 ORDER BY together DESC LIMIT 10""").toPandas()
rep.add("Violation pairs that co-occur most in failed inspections", pair.to_string(index=False))

# ---------------- charts ----------------
def save(fig, name): fig.tight_layout(); fig.savefig(R / "figures" / name, dpi=150); plt.close(fig)
f, ax = plt.subplots(figsize=(8, 4)); ax.plot(yearly.inspection_year, yearly.fail_rate * 100, marker="o")
ax.set(title="Fail rate by year", xlabel="Year", ylabel="% of gradable inspections"); save(f, "fail_rate_by_year.png")
f, ax = plt.subplots(figsize=(5, 4)); ax.bar(risk.risk_label, risk.fail_rate * 100)
ax.set(title="Fail rate by risk level", ylabel="%"); save(f, "fail_rate_by_risk.png")
f, ax = plt.subplots(figsize=(8, 4)); ax.barh(fac.facility_type_std[::-1], fac.fail_rate[::-1] * 100)
ax.set(title="Fail rate by facility type (n>=1000)", xlabel="%"); save(f, "fail_rate_by_facility.png")
f, ax = plt.subplots(figsize=(9, 4)); ax.barh(top.violation_code.astype(str)[::-1], top.inspections_with_violation[::-1])
ax.set(title="Top 10 cited violation codes", xlabel="inspections"); save(f, "top_violations.png")
f, ax = plt.subplots(figsize=(7, 3.5)); ax.bar(monthly.inspection_month, monthly.fail_rate * 100)
ax.set(title="Fail rate by calendar month", xlabel="Month", ylabel="%"); save(f, "fail_rate_by_month.png")
spark.stop()
