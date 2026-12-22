"""Phase E — phân tích bổ sung theo review (chạy trên Colab VM, chỉ pandas/pyarrow, không cần cụm Hadoop).

1. strata:  phân tầng T1 theo borough và theo mức back-off chi phối (protocol v1.1 §5.3, phần "mô tả").
            HSB A3 tính lại từ cube t1_<tháng> (α 8, K 6); V2 từ task11_v2 predictions. Kiểm tra: MRA từng tháng
            phải khớp c_results.json per_month_T1 (sai số < 1e-9), nếu không thì dừng.
2. uberdev: thí nghiệm khám phá (post-hoc, KHÔNG thuộc protocol) chỉ trên Dev (fit → validation, task10):
            luật quyết định ŷ = argmax_c w_c·p0(c) với w = (1, 1, w_u). Chọn w_u trên nửa A của validation
            (chia theo hash region_id), báo cáo trên nửa B. Không đọc split test.
3. sizes:   dung lượng lưu trữ các artifact chính.
Usage: python hsb_e_extra.py <project_root> <out_dir>
"""
import hashlib, json, sys, time
from pathlib import Path
import numpy as np, pandas as pd, pyarrow.dataset as ds

ROOT, OUT = Path(sys.argv[1]), Path(sys.argv[2]); OUT.mkdir(parents=True, exist_ok=True)
ALPHA, K = 8.0, 6
MONTHS = ["2014-04", "2014-05", "2014-06", "2014-07", "2014-08", "2014-09"]
C = json.loads((ROOT / "reports/hsb/c_results.json").read_text())
log = {"started": time.time()}


def parse_region(s):
    ij = s.str.split("_", expand=True).astype(np.int64); return ij[0].values, ij[1].values


def hsb_p0(gi, gj, counts):
    """counts: dict level -> DataFrame(a, b, n0, n1, n2). Trả về p0 (N×3) và mức back-off chi phối."""
    g = np.array([counts[K][["n0", "n1", "n2"]].values.sum(0)], float)[0]
    p = np.tile((g + 1) / (g.sum() + 3), (len(gi), 1)); lvl = np.full(len(gi), -1)
    for k in range(K, -1, -1):
        key = pd.DataFrame({"a": gi >> k, "b": gj >> k})
        n = key.merge(counts[k], on=["a", "b"], how="left")[["n0", "n1", "n2"]].fillna(0).values.astype(float)
        tot = n.sum(1, keepdims=True); p = (n + ALPHA * p) / (tot + ALPHA)
        lvl = np.where(tot[:, 0] >= ALPHA, k, lvl)
    return p, lvl


def argmax_tie(p):
    m = p.max(1, keepdims=True); tie = (p == m).sum(1) > 1
    return np.where(tie, -2, p.argmax(1))


def cube(source):
    t = ds.dataset(ROOT / "models/hsb/hsb_counts", format="parquet", partitioning="hive").to_table(
        filter=(ds.field("source") == source) & (ds.field("scheme") == "none"),
        columns=["level", "a", "b", "n0", "n1", "n2"]).to_pandas()
    return {k: t[t.level == k][["a", "b", "n0", "n1", "n2"]].reset_index(drop=True) for k in range(K + 1)}


# ---------------------------------------------------------------- 1. strata
def strata():
    import geopandas as gpd
    geo = [ROOT / "data/geography/borough_boundaries.geojson"]
    bor = gpd.read_file(geo[0]).to_crs(4326); name_col = [c for c in bor.columns if "name" in c.lower()][0]
    pred = ds.dataset(ROOT / "data/features/task11_v2_32f6340a068f_predictions/payload", format="parquet", partitioning="hive")
    rows = []
    for m in MONTHS:
        t = pred.to_table(filter=ds.field("pickup_month") == m, columns=["region_id", "label", "prediction"]).to_pandas()
        t["ok"] = (t.label == t.prediction).astype(int)
        g = t.groupby("region_id")
        r = pd.DataFrame({"n": g.size(), "v2_ok": g.ok.sum(),
                          **{f"y{c}": g.label.apply(lambda s, c=c: int((s == c).sum())) for c in range(3)}}).reset_index()
        gi, gj = parse_region(r.region_id)
        p, lvl = hsb_p0(gi, gj, cube(f"t1_{m}")); yh = argmax_tie(p)
        y = r[["y0", "y1", "y2"]].values
        r["hsb_ok"] = np.where(yh >= 0, y[np.arange(len(r)), np.clip(yh, 0, 2)], 0); r["lvl"] = lvl
        mra_h, mra_v = 100 * (r.hsb_ok / r.n).mean(), 100 * (r.v2_ok / r.n).mean()
        assert abs(mra_h - C["per_month_T1"][m]["a3"]) < 1e-9 and abs(mra_v - C["per_month_T1"][m]["v2"]) < 1e-9, (m, mra_h, mra_v)
        pts = gpd.GeoDataFrame(r[["region_id"]], geometry=gpd.points_from_xy(gj / 1000, gi / 1000), crs=4326)
        r["borough"] = gpd.sjoin(pts, bor[[name_col, "geometry"]], how="left", predicate="within")[name_col].fillna("Ngoài 5 borough").values
        r["month"] = m; rows.append(r.drop(columns=["region_id"]))
        print("strata", m, round(mra_v, 4), round(mra_h, 4), flush=True)
    R = pd.concat(rows)
    R["acc_v2"], R["acc_hsb"] = R.v2_ok / R.n, R.hsb_ok / R.n
    out = {}
    for col in ["borough", "lvl"]:
        per = R.groupby(["month", col]).agg(regions=("n", "size"), v2=("acc_v2", "mean"), hsb=("acc_hsb", "mean")).reset_index()
        tot = R.groupby("month").size().rename("N").reset_index(); per = per.merge(tot, on="month")
        per["contrib_pp"] = 100 * (per.hsb - per.v2) * per.regions / per.N
        agg = per.groupby(col).agg(regions=("regions", "mean"), v2=("v2", "mean"), hsb=("hsb", "mean"), contrib_pp=("contrib_pp", "mean")).reset_index()
        agg[["v2", "hsb"]] *= 100; agg.to_csv(OUT / f"t1_strata_{col}.csv", index=False); out[col] = agg.to_dict("records")
    log["strata"] = out


# ---------------------------------------------------------------- 2. uberdev
def uberdev():
    d = ds.dataset(ROOT / "data/features/task10", format="parquet", partitioning="hive")
    log["task10_schema"] = d.schema.names
    W = [1, 1.25, 1.5, 2, 3, 4, 6, 8]
    res = {w: {"A": [], "B": []} for w in W}
    for m in MONTHS:
        t = d.to_table(filter=(ds.field("pickup_month") == m) & (ds.field("split") == "train"),
                       columns=["region_id", "label", "train_subset"]).to_pandas()
        fit, val = t[t.train_subset == "fit"], t[t.train_subset == "validation"]
        gi, gj = parse_region(fit.region_id)
        base = pd.DataFrame({"a": gi, "b": gj, "label": fit.label.values})  # gi, gj là numpy int64
        counts = {}
        for k in range(K + 1):
            c = base.assign(a=base.a.values >> k, b=base.b.values >> k).groupby(["a", "b", "label"]).size().unstack(fill_value=0)
            c = c.reindex(columns=[0, 1, 2], fill_value=0); c.columns = ["n0", "n1", "n2"]; counts[k] = c.reset_index()
        g = val.groupby("region_id").label.value_counts().unstack(fill_value=0).reindex(columns=[0, 1, 2], fill_value=0)
        vi, vj = parse_region(pd.Series(g.index)); p, _ = hsb_p0(vi, vj, counts); y = g.values
        half = np.array([int(hashlib.sha256(f"2026|uberdev|{r}".encode()).hexdigest()[:8], 16) % 2 for r in g.index])
        for w in W:
            yh = argmax_tie(p * np.array([1, 1, w]))
            for h, lab in [(0, "A"), (1, "B")]:
                s = half == h; yy, pp = y[s], yh[s]
                ok = np.where(pp >= 0, yy[np.arange(len(yy)), np.clip(pp, 0, 2)], 0)
                # nhầm lẫn theo pickup: mỗi region gán một nhãn dự đoán cho mọi pickup của nó
                cm = np.zeros((3, 3))
                for c in range(3):
                    for q in range(3):
                        cm[c, q] = yy[pp == q, c].sum()
                res[w][lab].append({"mra": float((ok / yy.sum(1)).mean()), "cm": cm.tolist()})
        print("uberdev", m, flush=True)
    summ = {}
    for w in W:
        summ[w] = {}
        for lab in "AB":
            cm = np.sum([np.array(x["cm"]) for x in res[w][lab]], 0)
            rec = cm.diagonal() / cm.sum(1); prec = cm.diagonal() / np.maximum(cm.sum(0), 1)
            f1 = 2 * rec * prec / np.maximum(rec + prec, 1e-12)
            summ[w][lab] = {"mra": 100 * np.mean([x["mra"] for x in res[w][lab]]), "recall_uber": 100 * rec[2],
                            "recall_green": 100 * rec[1], "macro_f1": 100 * f1.mean(), "balanced_acc": 100 * rec.mean(),
                            "pickup_acc": 100 * cm.diagonal().sum() / cm.sum()}
    # chọn w_u trên nửa A: macro-F1 cao nhất trong các w giữ MRA_A ≥ MRA_A(w=1) − 1 điểm
    base = summ[1]["A"]["mra"]
    ok_w = [w for w in W if summ[w]["A"]["mra"] >= base - 1.0]
    best = max(ok_w, key=lambda w: summ[w]["A"]["macro_f1"])
    log["uberdev"] = {"grid": {str(k): v for k, v in summ.items()}, "selected_w_uber": best,
                      "rule": "max macro-F1 on half A s.t. MRA_A >= MRA_A(w=1) - 1.0 pp; report half B"}


# ---------------------------------------------------------------- 3. sizes
def sizes():
    def du(p):
        p = ROOT / p
        return sum(f.stat().st_size for f in p.rglob("*") if f.is_file()) if p.exists() else None
    v2 = sum(du(f"models/task11_v2_32f6340a068f_{m.replace('-', '_')}") or 0 for m in MONTHS)
    log["sizes"] = {"raw_csv": du("data/raw"), "task6_parquet": du("data/processed/task6"),
                    "task10_parquet": du("data/features/task10"), "v2_models_6_months": v2,
                    "hsb_counts_all_sources": du("models/hsb/hsb_counts"),
                    "v2_predictions": du("data/features/task11_v2_32f6340a068f_predictions")}


if __name__ == "__main__":
    steps = {"sizes": sizes, "strata": strata, "uberdev": uberdev}
    only = sys.argv[3].split(",") if len(sys.argv) > 3 else list(steps)
    prev = OUT / "e_extra.json"
    if prev.exists():
        log.update({k: v for k, v in json.loads(prev.read_text()).items() if k != "started"})
    for f in (steps[k] for k in only):
        t0 = time.time(); f(); log[f.__name__ + "_s"] = time.time() - t0
        (OUT / "e_extra.json").write_text(json.dumps(log, indent=1, default=str))
    print("DONE", flush=True)
