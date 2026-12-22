"""C1/C2 stage (a), part 2 — model predictions on the evaluation records (protocol v1.1 §4.1, §8, §10.4a). LABEL-FREE.
Input: records from hsb_c_infer_records.py (no label), B3 count cube, A8 extract (train split only).
  A3 (alpha 8, K 6) and A4 (alpha 8, K 6, tb10, time-first):
     T1 month m: source t1_<m> (train of m);  T2: source t2aug (train 08) [primary], t2 (train 04-08) [A3 secondary].
  A8: exact Dev procedure of hsb_b5_a8.py (fit sample 5M, rng 2026 in month order, OOF features, val-A early stopping,
      num_leaves 127); T1 month m -> model m on test m; T2 -> model 2014-08 on September records. Features from fit counts.
      Reproduction check: mean val-A MRA over 6 months must match Dev (71.8123) within 0.05 pp.
Output: parquet (record_id, tier, pickup_month, train_subset, gi, gj, v2, preds, probs) + report.
argv: records_dir cube_dir a8_extract_dir out_dir report_json"""
import sys, os, json, time, hashlib
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import numpy as np, pandas as pd, pyarrow as pa, pyarrow.parquet as pq, pyarrow.dataset as ds, lightgbm as lgb
import hsb_core as hc

rec_dir, cube_dir, ext, out, report = sys.argv[1:6]
os.makedirs(out, exist_ok=True)
MONTHS = ["2014-04", "2014-05", "2014-06", "2014-07", "2014-08", "2014-09"]
ALPHA, K = 8.0, 6
A8_DEV_VALA = 71.8122794541814
res = {"task": "C stage a2 (label-free)", "lightgbm": lgb.__version__, "parts": {}}
t0 = time.time()

def load_cube(src):
    c = ds.dataset(cube_dir, format="parquet", partitioning="hive").to_table(filter=ds.field("source") == src).to_pandas()
    c["scheme"] = c["scheme"].astype(str); return c

def load_records(tier, month):
    d = ds.dataset(rec_dir, format="parquet", partitioning="hive")
    t = d.to_table(filter=(ds.field("tier") == tier) & (ds.field("pickup_month") == month)).to_pandas()
    assert "label" not in t.columns
    t["tier"] = tier; t["pickup_month"] = month
    return t.reset_index(drop=True)

def hsb_pred(cube, r, scheme):
    keys = ["gi", "gj"] + (["timeband"] if scheme != "none" else [])
    u = r[keys].drop_duplicates().reset_index(drop=True)
    P = hc.hsb_probs(cube, u.gi.values, u.gj.values, ALPHA, K, t=u.timeband.values if scheme != "none" else None,
                     scheme=scheme, order="time" if scheme != "none" else "space")
    u["pred"] = hc.decide(P); u["p0"], u["p1"], u["p2"] = P[:, 0], P[:, 1], P[:, 2]
    m = r[keys].merge(u, on=keys, how="left", validate="many_to_one")
    assert len(m) == len(r)
    return m.pred.values.astype(np.int8), m[["p0", "p1", "p2"]].to_numpy(np.float32)

# ---------------- A8 (exact Dev procedure) ----------------
rng = np.random.default_rng(2026)
def chain_feats(cnt, gi, gj):   # identical to hsb_b5_a8.chain_feats
    g = cnt.sum(0).to_numpy(float); P = np.tile((g + 1) / (g.sum() + 3), (len(gi), 1)); F = {}
    for k in range(6, -1, -1):
        ck = cnt.groupby([cnt.index.get_level_values(0).values >> k, cnt.index.get_level_values(1).values >> k]).sum()
        n = ck.reindex(pd.MultiIndex.from_arrays([gi >> k, gj >> k])).fillna(0).to_numpy(float)
        P = (n + 8.0 * P) / (n.sum(1, keepdims=True) + 8.0)
        if k in [6, 4, 2, 0]:
            F[f"p{k}_0"], F[f"p{k}_1"], F[f"p{k}_2"] = P[:, 0], P[:, 1], P[:, 2]; F[f"logn{k}"] = np.log1p(n.sum(1))
    return pd.DataFrame(F)

BASE = ["lat4", "lon4", "hour", "dow"]
def a8_train(m):
    d = ds.dataset(ext, format="parquet", partitioning="hive").to_table(filter=ds.field("pickup_month") == m).to_pandas()
    fit = d[d.train_subset == "fit"].reset_index(drop=True); val = d[d.train_subset == "validation"].reset_index(drop=True)
    cfit = fit.groupby(["gi", "gj", "label"]).size().unstack(fill_value=0).reindex(columns=[0, 1, 2], fill_value=0)
    parts = []
    byfold = fit.groupby(["fold", "gi", "gj", "label"]).size().unstack(fill_value=0).reindex(columns=[0, 1, 2], fill_value=0)
    for f in range(5):
        cf = cfit.sub(byfold.xs(f, level="fold").reindex(cfit.index).fillna(0), fill_value=0)
        idx = np.where(fit.fold.values == f)[0]
        parts.append(chain_feats(cf, fit.gi.values[idx], fit.gj.values[idx]).set_index(idx))
    Ffit = pd.concat(parts).sort_index()
    Xfit = pd.concat([fit[BASE].reset_index(drop=True), Ffit.reset_index(drop=True)], axis=1)
    Xval = pd.concat([val[BASE].reset_index(drop=True), chain_feats(cfit, val.gi.values, val.gj.values)], axis=1)
    samp = rng.choice(len(fit), size=min(5_000_000, len(fit)), replace=False)
    A = val.val_half.values == "A"
    dtr = lgb.Dataset(Xfit.iloc[samp], fit.label.values[samp], free_raw_data=False)
    dva = lgb.Dataset(Xval[A], val.label.values[A], reference=dtr)
    params = dict(objective="multiclass", num_class=3, learning_rate=0.1, num_leaves=127, min_data_in_leaf=100,
                  num_threads=8, seed=2026, verbose=-1, deterministic=True)
    bst = lgb.train(params, dtr, num_boost_round=500, valid_sets=[dva], callbacks=[lgb.early_stopping(30, verbose=False)])
    v = val[A]; pa_ = hc.decide(bst.predict(Xval[A], num_iteration=bst.best_iteration))
    vala = hc.metrics(v.gi.values, v.gj.values, v.label.values, np.ones(A.sum()), pa_)["mean_region_acc"]
    return bst, cfit, {"best_iter": int(bst.best_iteration), "valA_mra": float(vala), "fit_rows": int(len(fit))}

def a8_predict(bst, cfit, r):
    X = pd.concat([r[BASE].reset_index(drop=True), chain_feats(cfit, r.gi.values, r.gj.values)], axis=1)
    P = bst.predict(X, num_iteration=bst.best_iteration)
    return hc.decide(P).astype(np.int8), P.astype(np.float32)

# ---------------- run ----------------
a8 = {}
t2rec = load_records("T2", "2014-09")
for m in MONTHS:
    tm = time.time()
    bst, cfit, info = a8_train(m)
    a8[m] = info
    r = load_records("T1", m)
    cube = load_cube(f"t1_{m}")
    r["a3"], P3 = hsb_pred(cube, r, "none"); r["a4"], P4 = hsb_pred(cube, r, "tb10"); hc.clear_cache()
    r["a8"], P8 = a8_predict(bst, cfit, r)
    for name, P in (("a3", P3), ("a4", P4), ("a8", P8)):
        for c in range(3): r[f"{name}_p{c}"] = P[:, c]
    if m == "2014-08":
        t2rec["a8"], P8t = a8_predict(bst, cfit, t2rec)
        for c in range(3): t2rec[f"a8_p{c}"] = P8t[:, c]
    del bst
    keep = ["record_id", "tier", "pickup_month", "train_subset", "gi", "gj", "timeband", "v2", "a3", "a4", "a8"] + \
           [f"{n}_p{c}" for n in ("a3", "a4", "a8") for c in range(3)]
    pq.write_table(pa.Table.from_pandas(r[keep], preserve_index=False), f"{out}/T1_{m}.parquet")
    res["parts"][f"T1_{m}"] = {"rows": int(len(r)), "seconds": round(time.time() - tm, 1), "a8": info}
    print("T1", m, len(r), info, round(time.time() - tm, 1), "s", flush=True)

tm = time.time()
caug, cpool = load_cube("t2aug"), load_cube("t2")
t2rec["a3"], P3 = hsb_pred(caug, t2rec, "none"); t2rec["a4"], P4 = hsb_pred(caug, t2rec, "tb10")
t2rec["a3pool"], P3p = hsb_pred(cpool, t2rec, "none"); hc.clear_cache()
for name, P in (("a3", P3), ("a4", P4), ("a3pool", P3p)):
    for c in range(3): t2rec[f"{name}_p{c}"] = P[:, c]
keep = ["record_id", "tier", "pickup_month", "train_subset", "gi", "gj", "timeband", "v2", "a3", "a4", "a8", "a3pool"] + \
       [f"{n}_p{c}" for n in ("a3", "a4", "a8", "a3pool") for c in range(3)]
pq.write_table(pa.Table.from_pandas(t2rec[keep], preserve_index=False), f"{out}/T2_2014-09.parquet")
res["parts"]["T2_2014-09"] = {"rows": int(len(t2rec)), "seconds": round(time.time() - tm, 1)}

va = float(np.mean([a8[m]["valA_mra"] for m in MONTHS]))
res["a8_reproduction"] = {"valA_mean_mra": va, "dev_value": A8_DEV_VALA, "abs_diff_pp": abs(va - A8_DEV_VALA),
                          "pass_le_0.05pp": abs(va - A8_DEV_VALA) <= 0.05, "per_month": a8}
res["files_sha256"] = {f: hashlib.sha256(open(f"{out}/{f}", "rb").read()).hexdigest() for f in sorted(os.listdir(out)) if f.endswith(".parquet")}
res["elapsed_s"] = round(time.time() - t0, 1)
json.dump(res, open(report, "w"), indent=1)
print("C_A2_RESULT", json.dumps({"a8_reproduction": res["a8_reproduction"]["pass_le_0.05pp"], "elapsed_s": res["elapsed_s"]}), flush=True)
