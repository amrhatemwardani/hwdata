"""Download the CSV and record the download date / size / row count."""
import json, sys, datetime, urllib.request
from pathlib import Path
from common import load_config

cfg = load_config()
dest = Path(cfg["paths"]["raw_csv"]); dest.parent.mkdir(parents=True, exist_ok=True)

ok = False
for url in (cfg["dataset"]["csv_url"], cfg["dataset"]["fallback_csv_url"]):
    try:
        print("Downloading", url)
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=600) as r, open(dest, "wb") as f:
            while chunk := r.read(1 << 20):
                f.write(chunk)
        ok = True; used = url; break
    except Exception as e:
        print("  failed:", e)
if not ok:
    sys.exit(f"Download failed. Download the CSV manually and save it as {dest}")

with open(dest, "rb") as f:
    lines = sum(1 for _ in f)  # approximate (embedded newlines would inflate); exact count is in step 02
info = {"download_date": datetime.date.today().isoformat(), "url": used,
        "size_mb": round(dest.stat().st_size / 1048576, 2), "approx_lines": lines,
        "selected_range": [cfg["dataset"]["start_date"], cfg["dataset"]["end_date"]]}
(Path(cfg["paths"]["results_dir"]) / "dataset_info.json").write_text(json.dumps(info, indent=2))
print(info)
