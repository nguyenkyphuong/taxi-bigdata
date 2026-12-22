"""Kiểm tra nhanh kết quả chính (mức 1 trong REPRODUCE.md) — không cần cụm Hadoop, khoảng 5 phút.

1. sha256 của mọi file trong reports/hsb/SHA256SUMS.txt
2. 12 mã băm trong configs/hsb_protocol_lock.json
3. Tính lại MRA từng tháng trên official test (T1) cho HSB A3 (từ count cube, α 8, K 6) và Baseline V2
   (từ dự đoán task11_v2 đã lưu), so với reports/hsb/c_results.json (sai số cho phép 1e-9).
Usage (trong thư mục gốc dự án taxi-bigdata/):  python src/hsb/verify_results.py
"""
import hashlib, json, sys, time
from pathlib import Path
import numpy as np, pandas as pd, pyarrow.dataset as ds

ROOT = Path(sys.argv[1]) if len(sys.argv) > 1 else Path.cwd()
ALPHA, K = 8.0, 6
MONTHS = ["2014-04", "2014-05", "2014-06", "2014-07", "2014-08", "2014-09"]
ok_all = True


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def check(name, cond, detail=""):
    global ok_all
    ok_all &= bool(cond)
    print(f"[{'PASS' if cond else 'FAIL'}] {name} {detail}", flush=True)


t0 = time.time()
lines = (ROOT / "reports/hsb/SHA256SUMS.txt").read_text().split("\n")
bad = [l[66:] for l in lines if l and sha(ROOT / l[66:]) != l[:64]]
check("1. SHA256SUMS", not bad, f"({len([l for l in lines if l])} file, lệch: {bad[:3]})")

lock = json.loads((ROOT / "configs/hsb_protocol_lock.json").read_text())["sha256"]
badl = [p for p, h in lock.items() if sha(ROOT / p) != h]
check("2. Protocol lock", not badl, f"({len(lock)} mã băm, lệch: {badl})")

C = json.loads((ROOT / "reports/hsb/c_results.json").read_text())
cube_ds = ds.dataset(ROOT / "models/hsb/hsb_counts", format="parquet", partitioning="hive")
pred = ds.dataset(ROOT / "data/features/task11_v2_32f6340a068f_predictions/payload", format="parquet", partitioning="hive")
for m in MONTHS:
    t = cube_ds.to_table(filter=(ds.field("source") == f"t1_{m}") & (ds.field("scheme") == "none"),
                         columns=["level", "a", "b", "n0", "n1", "n2"]).to_pandas()
    cnt = {k: t[t.level == k][["a", "b", "n0", "n1", "n2"]] for k in range(K + 1)}
    v = pred.to_table(filter=ds.field("pickup_month") == m, columns=["region_id", "label", "prediction"]).to_pandas()
    v["ok"] = (v.label == v.prediction).astype(int)
    y = pd.crosstab(v.region_id, v.label).reindex(columns=[0, 1, 2], fill_value=0)
    v2 = v.groupby("region_id").ok.mean().reindex(y.index)
    ij = pd.Series(y.index).str.split("_", expand=True).astype(np.int64); gi, gj = ij[0].values, ij[1].values
    g = cnt[K][["n0", "n1", "n2"]].values.sum(0).astype(float); p = np.tile((g + 1) / (g.sum() + 3), (len(gi), 1))
    for k in range(K, -1, -1):
        n = pd.DataFrame({"a": gi >> k, "b": gj >> k}).merge(cnt[k], on=["a", "b"], how="left")[["n0", "n1", "n2"]].fillna(0).values
        p = (n + ALPHA * p) / (n.sum(1, keepdims=True) + ALPHA)
    mx = p.max(1, keepdims=True); yh = np.where((p == mx).sum(1) > 1, -2, p.argmax(1))
    yy = y.values; hok = np.where(yh >= 0, yy[np.arange(len(yy)), np.clip(yh, 0, 2)], 0) / yy.sum(1)
    a3, b = 100 * hok.mean(), 100 * v2.mean()
    ref = C["per_month_T1"][m]
    check(f"3. MRA T1 {m}", abs(a3 - ref["a3"]) < 1e-9 and abs(b - ref["v2"]) < 1e-9, f"HSB {a3:.4f} / V2 {b:.4f}")

print(f"\n{'TẤT CẢ ĐỀU KHỚP' if ok_all else 'CÓ MỤC KHÔNG KHỚP'} — {time.time() - t0:.0f} s")
sys.exit(0 if ok_all else 1)
