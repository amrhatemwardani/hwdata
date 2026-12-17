"""Shared helpers: config, Spark session, benchmarking, plan capture, result logging."""
import json, statistics, time, datetime
from pathlib import Path
import yaml
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]


def load_config():
    with open(ROOT / "config" / "config.yaml") as f:
        cfg = yaml.safe_load(f)
    for k, v in cfg["paths"].items():
        cfg["paths"][k] = str((ROOT / v).resolve())
    Path(cfg["paths"]["results_dir"]).mkdir(parents=True, exist_ok=True)
    return cfg


def delta_path(cfg, name):
    return f"{cfg['paths']['delta_dir']}/{name}"


def get_spark(app_name, cfg, delta=True):
    from pyspark.sql import SparkSession
    b = (SparkSession.builder.appName(app_name).master(cfg["spark"]["master"])
         .config("spark.driver.memory", cfg["spark"]["driver_memory"])
         .config("spark.sql.shuffle.partitions", str(cfg["spark"]["shuffle_partitions"]))
         .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
         .config("spark.ui.showConsoleProgress", "false"))
    if delta:
        from delta import configure_spark_with_delta_pip
        b = (b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
              .config("spark.sql.catalog.spark_catalog",
                      "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
        b = configure_spark_with_delta_pip(b)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def parse_date(col):
    """Handles both MM/dd/yyyy and ISO (yyyy-MM-ddT...) exports of the dataset."""
    c = F.col(col)
    return F.coalesce(F.to_date(c, "MM/dd/yyyy"), F.to_date(F.substring(c, 1, 10), "yyyy-MM-dd"))


# ---------- measurement helpers ----------
def bench(cfg, label, action, runs=3):
    """Run action() `runs` times. First run = cold, the rest = warm. Logs to metrics.jsonl."""
    times = []
    for _ in range(runs):
        t = time.perf_counter()
        action()
        times.append(time.perf_counter() - t)
    res = {"label": label, "cold_s": round(times[0], 3),
           "warm_median_s": round(statistics.median(times[1:] or times), 3),
           "all_runs_s": [round(x, 3) for x in times]}
    record(cfg, "bench", res)
    print(f"[bench] {label}: cold={res['cold_s']}s warm_median={res['warm_median_s']}s")
    return res


def plan_text(df):
    jvm = df.sparkSession._jvm
    mode = jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted")
    return df._jdf.queryExecution().explainString(mode)


def save_plan(cfg, name, df):
    d = Path(cfg["paths"]["results_dir"]) / "plans"
    d.mkdir(parents=True, exist_ok=True)
    (d / f"{name}.txt").write_text(plan_text(df))


def dir_size_mb(path):
    p = Path(path)
    files = [p] if p.is_file() else [f for f in p.rglob("*")
                                     if f.is_file() and not f.name.startswith(".") and not f.name.endswith(".crc")]
    return round(sum(f.stat().st_size for f in files) / 1024 / 1024, 2)


def record(cfg, kind, payload):
    payload = {"ts": datetime.datetime.now().isoformat(timespec="seconds"), "kind": kind, **payload}
    with open(Path(cfg["paths"]["results_dir"]) / "metrics.jsonl", "a") as f:
        f.write(json.dumps(payload, default=str) + "\n")


def save_md(cfg, filename, title, rows):
    """Write a list of dicts as a markdown table (paste straight into the report)."""
    if not rows:
        return
    cols = list(rows[0].keys())
    lines = [f"### {title}", "", "| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for r in rows:
        lines.append("| " + " | ".join(str(r[c]) for c in cols) + " |")
    text = "\n".join(lines) + "\n"
    (Path(cfg["paths"]["results_dir"]) / filename).write_text(text)
    print(text)


class Report:
    """Collects titled text blocks (query outputs, histories, errors) into one markdown file."""
    def __init__(self, cfg, filename):
        self.path = Path(cfg["paths"]["results_dir"]) / filename
        self.path.write_text("")

    def add(self, title, text):
        print(f"\n=== {title} ===\n{text}")
        with open(self.path, "a") as f:
            f.write(f"\n### {title}\n\n```\n{text}\n```\n")

    def df(self, title, df, n=20):
        self.add(title, df.limit(n).toPandas().to_string(index=False))
