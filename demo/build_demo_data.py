"""Tạo dữ liệu lớp bản đồ cho demo: mỗi region test tháng 4/2014 với nhãn thực tế chiếm ưu thế,
dự đoán V2 (nhãn chiếm đa số trong dự đoán của V2) và dự đoán HSB (A3, cube t1_2014-04).
Nguồn: reports/hsb/demo_regions_2014-04_test.parquet và models/hsb/hsb_counts. Kết quả khớp c_results.json per_month_T1 2014-04."""
import json, sys
from pathlib import Path
import numpy as np, pandas as pd
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "report/scripts"))
from make_figures import hsb_predict_regions, CUBE, DEMO_REGIONS, C

r = pd.read_parquet(DEMO_REGIONS)
ij = r.region_id.str.split("_", expand=True).astype(int); r["gi"], r["gj"] = ij[0], ij[1]
r["hsb"] = hsb_predict_regions(list(zip(r.gi, r.gj)), CUBE / "source=t1_2014-04")
y = r[["y0", "y1", "y2"]].values
r["dom"] = np.where((y == y.max(1, keepdims=True)).sum(1) > 1, -2, y.argmax(1))
r["hsb_ok"] = np.where(r.hsb >= 0, y[np.arange(len(r)), np.clip(r.hsb, 0, 2)], 0)
mra_hsb = 100 * (r.hsb_ok / r.n).mean(); mra_v2 = 100 * (r.v2_correct / r.n).mean()
assert abs(mra_hsb - C["per_month_T1"]["2014-04"]["a3"]) < 1e-9 and abs(mra_v2 - C["per_month_T1"]["2014-04"]["v2"]) < 1e-9
nyc = r.gi.between(40490, 40920) & r.gj.between(-74270, -73680)
r = r[nyc]
rows = r[["gi", "gj", "n", "dom", "v2_mode", "hsb", "v2_correct", "hsb_ok"]].astype(int).values.tolist()
out = {"month": "2014-04", "mra_all": {"v2": mra_v2, "hsb": mra_hsb}, "columns": ["gi", "gj", "n", "dom", "v2", "hsb", "v2_ok", "hsb_ok"], "rows": rows}
(ROOT / "demo/data/regions_2014-04.json").write_text(json.dumps(out, separators=(",", ":")))
print(len(rows), "regions; MRA v2 %.2f hsb %.2f (all April test)" % (mra_v2, mra_hsb))
