"""B5/A8 — comparator D7: LightGBM per month on (lat4, lon4, hour, dow) + hierarchical count features (protocol §8).
Count features from the HSB chain on the fit source (alpha 8): P after levels 6,4,2,0 (12 probs) + log1p n(g_k), k in {0,2,4,6}.
Training rows get 5-fold out-of-fold features (folds by duplicate_group_id); validation rows use full-fit counts.
Train on fit (random sample <= 5M rows/month, seed 2026); early stopping and num_leaves choice on val-A; report val-B.
Jitter check: |eps| < 5e-5 deg on val-B coordinates, MRA must move <= 0.1 pp.
argv: extract_dir out_dir hsb_counts_dir"""
import sys, os, json, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import numpy as np, pandas as pd, pyarrow.dataset as ds, lightgbm as lgb
import hsb_core as hc
ext, out, cube_dir = sys.argv[1], sys.argv[2], sys.argv[3]
MONTHS = ["2014-04", "2014-05", "2014-06", "2014-07", "2014-08", "2014-09"]
ALPHA, LEVELS = 8.0, [6, 4, 2, 0]
rng = np.random.default_rng(2026)

def chain_feats(cnt, gi, gj):
    """cnt: DataFrame index (gi,gj) cols 0,1,2 of fit counts. Returns (len, 16) features via HSB chain."""
    g = cnt.sum(0).to_numpy(float); P = np.tile((g + 1) / (g.sum() + 3), (len(gi), 1)); F = {}
    for k in range(6, -1, -1):
        ck = cnt.groupby([cnt.index.get_level_values(0).values >> k, cnt.index.get_level_values(1).values >> k]).sum()
        n = ck.reindex(pd.MultiIndex.from_arrays([gi >> k, gj >> k])).fillna(0).to_numpy(float)
        P = (n + ALPHA * P) / (n.sum(1, keepdims=True) + ALPHA)
        if k in LEVELS:
            F[f"p{k}_0"], F[f"p{k}_1"], F[f"p{k}_2"] = P[:, 0], P[:, 1], P[:, 2]; F[f"logn{k}"] = np.log1p(n.sum(1))
    return pd.DataFrame(F)

def month_data(m):
    d = ds.dataset(ext, format="parquet", partitioning="hive").to_table(filter=ds.field("pickup_month") == m).to_pandas()
    fit = d[d.train_subset == "fit"].reset_index(drop=True); val = d[d.train_subset == "validation"].reset_index(drop=True)
    cfit = fit.groupby(["gi", "gj", "label"]).size().unstack(fill_value=0).reindex(columns=[0, 1, 2], fill_value=0)
    # OOF features for fit rows
    parts = []
    byfold = fit.groupby(["fold", "gi", "gj", "label"]).size().unstack(fill_value=0).reindex(columns=[0, 1, 2], fill_value=0)
    for f in range(5):
        cf = cfit.sub(byfold.xs(f, level="fold").reindex(cfit.index).fillna(0), fill_value=0)
        idx = np.where(fit.fold.values == f)[0]
        parts.append(chain_feats(cf, fit.gi.values[idx], fit.gj.values[idx]).set_index(idx))
    Ffit = pd.concat(parts).sort_index()
    Fval = chain_feats(cfit, val.gi.values, val.gj.values)
    base = ["lat4", "lon4", "hour", "dow"]
    Xfit = pd.concat([fit[base].reset_index(drop=True), Ffit.reset_index(drop=True)], axis=1)
    Xval = pd.concat([val[base].reset_index(drop=True), Fval], axis=1)
    return fit, val, Xfit, Xval, cfit

def mra(val, pred, mask):
    v = val[mask]; return hc.metrics(v.gi.values, v.gj.values, v.label.values, np.ones(mask.sum()), pred[mask])

res = {"protocol": "docs/hsb_protocol.md v1.0 §8", "lightgbm": lgb.__version__, "months": {}}
store = {}
t0 = time.time()
for m in MONTHS:
    tm = time.time()
    fit, val, Xfit, Xval, cfit = month_data(m)
    samp = rng.choice(len(fit), size=min(5_000_000, len(fit)), replace=False)
    A = val.val_half.values == "A"; Bm = ~A
    dtr = lgb.Dataset(Xfit.iloc[samp], fit.label.values[samp], free_raw_data=False)
    dva = lgb.Dataset(Xval[A], val.label.values[A], reference=dtr)
    store[m] = {}
    for nl in (31, 127):
        params = dict(objective="multiclass", num_class=3, learning_rate=0.1, num_leaves=nl, min_data_in_leaf=100,
                      num_threads=8, seed=2026, verbose=-1, deterministic=True)
        bst = lgb.train(params, dtr, num_boost_round=500, valid_sets=[dva], callbacks=[lgb.early_stopping(30, verbose=False)])
        P = bst.predict(Xval, num_iteration=bst.best_iteration); pred = hc.decide(P)
        store[m][nl] = {"best_iter": bst.best_iteration, "valA": mra(val, pred, A)["mean_region_acc"], "P": P, "pred": pred, "bst": bst}
        print(m, "num_leaves", nl, "iter", bst.best_iteration, "valA MRA", round(store[m][nl]["valA"], 3), flush=True)
    store[m]["val"] = val; store[m]["Xval"] = Xval
    res["months"][m] = {"fit_rows": int(len(fit)), "train_sample": int(len(samp)), "seconds": round(time.time() - tm, 1)}
# choose num_leaves on mean val-A MRA (one choice for all months)
mean_A = {nl: float(np.mean([store[m][nl]["valA"] for m in MONTHS])) for nl in (31, 127)}
best = max((31, 127), key=lambda nl: (round(mean_A[nl], 2), -nl))
res["valA_mean_mra"] = mean_A; res["num_leaves"] = best
tabs, mets, jit = [], [], []
for m in MONTHS:
    val = store[m]["val"]; Bm = val.val_half.values == "B"; s = store[m][best]
    v = val[Bm]
    mets.append(hc.metrics(v.gi.values, v.gj.values, v.label.values, np.ones(Bm.sum()), s["pred"][Bm], s["P"][Bm]))
    tabs.append(hc.region_table(v.gi.values, v.gj.values, v.label.values, np.ones(Bm.sum()), s["pred"][Bm]))
    Xj = store[m]["Xval"][Bm].copy()
    Xj["lat4"] += rng.uniform(-5e-5, 5e-5, len(Xj)); Xj["lon4"] += rng.uniform(-5e-5, 5e-5, len(Xj))
    pj = hc.decide(s["bst"].predict(Xj, num_iteration=s["bst"].best_iteration))
    jit.append(hc.metrics(v.gi.values, v.gj.values, v.label.values, np.ones(Bm.sum()), pj)["mean_region_acc"] - mets[-1]["mean_region_acc"])
res["valB"] = {k: float(np.mean([x[k] for x in mets])) for k in ["mean_region_acc", "pickup_acc", "balanced_acc", "macro_f1", "log_loss", "brier", "ece"]}
res["valB"]["recall_uber"] = float(np.mean([x["recall_y_g_u"][2] for x in mets]))
res["valB"]["per_month_mra"] = [x["mean_region_acc"] for x in mets]
res["jitter_delta_mra_pp_per_month"] = jit; res["jitter_pass_le_0.1pp"] = bool(max(abs(x) for x in jit) <= 0.1)
a3_tabs = []
for m in MONTHS:
    cube = ds.dataset(cube_dir, format="parquet", partitioning="hive").to_table(filter=ds.field("source") == f"dev_{m}").to_pandas()
    cube["scheme"] = cube["scheme"].astype(str)
    v = store[m]["val"]; v = v[v.val_half.values == "B"]
    q = v.groupby(["gi", "gj", "label"], as_index=False).size()
    pr = hc.decide(hc.hsb_probs(cube, q.gi.values, q.gj.values, 8.0, 6))
    a3_tabs.append(hc.region_table(q.gi.values, q.gj.values, q.label.values, q["size"].values, pr))
res["delta_A8_vs_A3_valB"] = hc.paired_bootstrap(tabs, a3_tabs)
res["A3_valB_mra_check"] = float(np.mean([(t.ok / t.n).mean() * 100 for t in a3_tabs]))
res["elapsed_s"] = round(time.time() - t0, 1)
json.dump(res, open(f"{out}/ablation_A8_lightgbm.json", "w"), indent=1, default=float)
print(json.dumps({k: res[k] for k in ["valA_mean_mra", "num_leaves", "valB", "jitter_pass_le_0.1pp", "elapsed_s"]}, indent=1, default=float))
