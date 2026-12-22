"""B5 — Ablations on Dev (validation only; protocol §4.6/§7). argv: base_counts_dir hsb_counts_dir out_dir
A2 smoothing to global prior only | A5 time band without hierarchy | A6 H3 parent tree (scored on V2 region_id)
A7 pooled earlier months (+decay) | A9 alpha/K sensitivity (from dev_selection.csv) | R1 spatial block hold-out (1.6 km blocks).
Each ablation chooses alpha on val-A (grid {0.5,2,8,32}); val-B reported with paired bootstrap vs A3 (alpha 8, K 6)."""
import sys, os, json, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import numpy as np, pandas as pd, pyarrow.dataset as ds
import hsb_core as hc

base_dir, cube_dir, out = sys.argv[1], sys.argv[2], sys.argv[3]
MONTHS = ["2014-04", "2014-05", "2014-06", "2014-07", "2014-08", "2014-09"]
ALPHAS = [0.5, 2, 8, 32]
t0 = time.time()
B = ds.dataset(base_dir, format="parquet", partitioning="hive").to_table().to_pandas()
B["pickup_month"] = B.pickup_month.astype(str)
hw = B.hour_weekend.values.astype(int); hr = hw % 24
B["tb10"] = np.select([hr < 6, hr < 10, hr < 16, hr < 20], [0, 1, 2, 3], 4) + 5 * (hw // 24)
CUBE = {m: ds.dataset(cube_dir, format="parquet", partitioning="hive").to_table(filter=ds.field("source") == f"dev_{m}").to_pandas() for m in MONTHS}
for m in MONTHS: CUBE[m]["scheme"] = CUBE[m]["scheme"].astype(str)
print("loaded", round(time.time() - t0, 1), flush=True)

def build_cube(df, weight=None, schemes=("none", "tb10")):
    """pandas cube from base rows (gi,gj,tb10,label,count[,w]) — same layout as B3 hsb_counts."""
    w = df["count"].values * (1.0 if weight is None else weight)
    parts = []
    for s in schemes:
        t = np.full(len(df), -1) if s == "none" else df[s].values
        for k in range(7):
            d = pd.DataFrame({"a": df.gi.values >> k, "b": df.gj.values >> k, "t": t, "label": df.label.values, "w": w})
            c = d.groupby(["a", "b", "t", "label"])["w"].sum().unstack(fill_value=0).reindex(columns=[0, 1, 2], fill_value=0)
            c.columns = ["n0", "n1", "n2"]; c = c.reset_index(); c["scheme"] = s; c["level"] = k; parts.append(c)
    return pd.concat(parts, ignore_index=True)

def scoring(m, half, tcol=None, mask=None):
    q = B[(B.pickup_month == m) & (B.train_subset == "validation") & (B.val_half == half)]
    if mask is not None: q = q[mask(q)]
    keys = ["gi", "gj"] + ([tcol] if tcol else []) + ["label"]
    return q.groupby(keys, as_index=False)["count"].sum()

def evaluate(probfn, half, tcol=None, mask=None, keep=False):
    ms, tabs = [], []
    for m in MONTHS:
        q = scoring(m, half, tcol, mask)
        P = probfn(m, q); pred = hc.decide(P) if P.ndim == 2 else P
        ms.append(hc.metrics(q.gi.values, q.gj.values, q.label.values, q["count"].values, pred, P if P.ndim == 2 else None))
        if keep: tabs.append(hc.region_table(q.gi.values, q.gj.values, q.label.values, q["count"].values, pred))
    agg = {k: float(np.mean([x[k] for x in ms])) for k in ["mean_region_acc", "pickup_acc", "balanced_acc", "macro_f1"] }
    agg["recall_uber"] = float(np.mean([x["recall_y_g_u"][2] for x in ms]))
    if "log_loss" in ms[0]: agg["log_loss"] = float(np.mean([x["log_loss"] for x in ms]))
    agg["per_month_mra"] = [x["mean_region_acc"] for x in ms]
    return agg, tabs

def select_and_report(name, make_probfn, tcol=None, mask=None, ref_tabs=None, alphas=ALPHAS):
    tune = {a: evaluate(make_probfn(a), "A", tcol, mask)[0]["mean_region_acc"] for a in alphas}
    best = max(alphas, key=lambda a: (round(tune[a], 2), -abs(np.log2(a) - 3)))
    rep, tabs = evaluate(make_probfn(best), "B", tcol, mask, keep=True)
    r = {"ablation": name, "alpha_tune_valA": tune, "alpha": best, "valB": rep}
    if ref_tabs is not None: r["delta_vs_ref_valB"] = hc.paired_bootstrap(tabs, ref_tabs)
    print(name, "alpha", best, "valB MRA", round(rep["mean_region_acc"], 3), r.get("delta_vs_ref_valB", {}).get("delta_pp"), flush=True)
    return r, tabs

RES = {"protocol": "docs/hsb_protocol.md v1.0", "reference": "A3 alpha=8 K=6 (B4 selection)", "ablations": {}}
a3 = lambda a: (lambda m, q: hc.hsb_probs(CUBE[m], q.gi.values, q.gj.values, a, 6))
ref, ref_tabs = select_and_report("A3_reference", a3, alphas=[8])
RES["ablations"]["A3"] = ref
_, a1_tabs = evaluate(lambda m, q: hc.majority(CUBE[m], q.gi.values, q.gj.values), "B", keep=True)
# A2: smoothing to global prior only (no hierarchy)
RES["ablations"]["A2"], _ = select_and_report("A2_global_smoothing", lambda a: (lambda m, q: hc.hsb_probs(CUBE[m], q.gi.values, q.gj.values, a, 0)), ref_tabs=ref_tabs)
RES["ablations"]["A2"]["delta_vs_A1_valB"] = hc.paired_bootstrap(_, a1_tabs)
# A5: time band without spatial hierarchy: (g0,tau) -> global p(c|tau)
RES["ablations"]["A5"], _ = select_and_report("A5_timeband_no_hierarchy", lambda a: (lambda m, q: hc.hsb_probs(CUBE[m], q.gi.values, q.gj.values, a, 0, t=q.tb10.values, scheme="tb10", order="space")), tcol="tb10", ref_tabs=ref_tabs)

# A6: H3 parent tree (res 9 -> 5) instead of quadtree; finest level is still the V2 region (scored on region_id)
import h3
def h3_parents(gi, gj):
    cells = [h3.latlng_to_cell(a / 1000, b / 1000, 9) for a, b in zip(gi, gj)]
    return {r: np.array([h3.cell_to_parent(c, r) if r < 9 else c for c in cells]) for r in (9, 8, 7, 6, 5)}
H3MAP = {}
def h3_probs(m, q, a):
    f = B[(B.pickup_month == m) & (B.train_subset == "fit")].groupby(["gi", "gj", "label"], as_index=False)["count"].sum()
    key = ("fit", m)
    if key not in H3MAP:
        allc = pd.concat([f[["gi", "gj"]], q[["gi", "gj"]]]).drop_duplicates().reset_index(drop=True)
        par = h3_parents(allc.gi.values, allc.gj.values)
        H3MAP[key] = allc.assign(**{f"h{r}": par[r] for r in par})
    mp = H3MAP[key]
    fm = f.merge(mp, on=["gi", "gj"]); qm = q[["gi", "gj"]].merge(mp, on=["gi", "gj"], how="left")
    g = f.groupby("label")["count"].sum().reindex([0, 1, 2], fill_value=0).values
    P = np.tile((g + 1) / (g.sum() + 3), (len(q), 1))
    for col in ["h5", "h6", "h7", "h8", "h9"]:
        c = fm.groupby([col, "label"])["count"].sum().unstack(fill_value=0).reindex(columns=[0, 1, 2], fill_value=0)
        n = c.reindex(qm[col].values).fillna(0).to_numpy(float)
        P = (n + a * P) / (n.sum(1, keepdims=True) + a)
    c = fm.groupby(["gi", "gj", "label"])["count"].sum().unstack(fill_value=0).reindex(columns=[0, 1, 2], fill_value=0)
    n = c.reindex(pd.MultiIndex.from_frame(q[["gi", "gj"]])).fillna(0).to_numpy(float)
    return (n + a * P) / (n.sum(1, keepdims=True) + a)
RES["ablations"]["A6"], _ = select_and_report("A6_h3_tree", lambda a: (lambda m, q: h3_probs(m, q, a)), ref_tabs=ref_tabs)
RES["ablations"]["A6"]["note"] = "H3 v%s; V2 cell assigned to H3 cells by its grid-point (gi/1000, gj/1000); chain region -> r9 -> r8 -> r7 -> r6 -> r5 -> global" % h3.__version__

# A7: pooled earlier months (full train of months < m) + fit of m, weights decay^(m - m'), decay in {1, 0.5}
POOL = {}
def pooled_cube(m, decay):
    if (m, decay) not in POOL:
        i = MONTHS.index(m)
        cur = B[(B.pickup_month == m) & (B.train_subset == "fit")]
        prev = B[B.pickup_month.isin(MONTHS[:i])]
        w = np.concatenate([np.ones(len(cur)), decay ** (i - prev.pickup_month.map(MONTHS.index).values)])
        POOL[(m, decay)] = build_cube(pd.concat([cur, prev]), weight=w, schemes=("none",))
    return POOL[(m, decay)]
for decay in (1.0, 0.5):
    RES["ablations"][f"A7_decay{decay}"], _ = select_and_report(f"A7_pooled_decay{decay}", lambda a, d=decay: (lambda m, q: hc.hsb_probs(pooled_cube(m, d), q.gi.values, q.gj.values, a, 6)), ref_tabs=ref_tabs)
RES["ablations"]["A7_decay1.0"]["note"] = "April has no earlier month (identical to A3 for 2014-04)."

# A9: sensitivity from dev_selection.csv (val-B, A3 grid)
sel = pd.read_csv(f"{out}/dev_selection.csv")
a9 = sel[(sel.model == "A3") & (sel.half == "B")][["alpha", "K", "mean_region_acc"]]
RES["ablations"]["A9"] = {"valB_A3_grid": a9.to_dict("records"), "range_pp": float(a9.mean_region_acc.max() - a9.mean_region_acc.min())}

# R1: spatial block hold-out — 1.6 km blocks (level-4 cells) in 5 folds; fold blocks removed from the count source, scored only there.
def fold_of(gi, gj): return ((gi >> 4) * 1000003 + (gj >> 4)) % 5
R1 = {"A3": [], "A2": [], "A1_majority": []}
r1_tabs = {k: [] for k in R1}
for m in MONTHS:
    f = B[(B.pickup_month == m) & (B.train_subset == "fit")]
    q = scoring(m, "B")
    qs = {k: [] for k in R1}
    for fold in range(5):
        cube_f = build_cube(f[fold_of(f.gi.values, f.gj.values) != fold], schemes=("none",))
        qq = q[fold_of(q.gi.values, q.gj.values) == fold]
        for name, P in [("A3", hc.hsb_probs(cube_f, qq.gi.values, qq.gj.values, 8, 6)), ("A2", hc.hsb_probs(cube_f, qq.gi.values, qq.gj.values, 8, 0))]:
            qs[name].append(qq.assign(pred=hc.decide(P)))
        qs["A1_majority"].append(qq.assign(pred=hc.majority(cube_f, qq.gi.values, qq.gj.values)))
    for k in R1:
        d = pd.concat(qs[k])
        R1[k].append(hc.metrics(d.gi.values, d.gj.values, d.label.values, d["count"].values, d.pred.values)["mean_region_acc"])
        r1_tabs[k].append(hc.region_table(d.gi.values, d.gj.values, d.label.values, d["count"].values, d.pred.values))
RES["R1_spatial_block_holdout_valB"] = {k: {"mean_region_acc": float(np.mean(v)), "per_month": v} for k, v in R1.items()}
RES["R1_spatial_block_holdout_valB"]["delta_A3_vs_A2"] = hc.paired_bootstrap(r1_tabs["A3"], r1_tabs["A2"])
RES["R1_spatial_block_holdout_valB"]["note"] = "alpha=8, K=6 fixed (no tuning); every scored region is cold-start up to level 4 (its whole 16x16-cell block is removed from the counts)."
print("R1", {k: round(v["mean_region_acc"], 3) for k, v in RES["R1_spatial_block_holdout_valB"].items() if isinstance(v, dict) and "mean_region_acc" in v}, flush=True)
RES["elapsed_s"] = round(time.time() - t0, 1)
json.dump(RES, open(f"{out}/ablation_validation.json", "w"), indent=1, default=float)
rows = [{"ablation": k, "alpha": v.get("alpha"), "valB_mra": v["valB"]["mean_region_acc"], "valB_pickup_acc": v["valB"]["pickup_acc"],
         "valB_balanced_acc": v["valB"]["balanced_acc"], "valB_macro_f1": v["valB"]["macro_f1"], "valB_recall_uber": v["valB"]["recall_uber"],
         "valB_log_loss": v["valB"].get("log_loss"), "delta_vs_A3_pp": v.get("delta_vs_ref_valB", {}).get("delta_pp"),
         "ci95_lo": (v.get("delta_vs_ref_valB", {}).get("ci95") or [None, None])[0], "ci95_hi": (v.get("delta_vs_ref_valB", {}).get("ci95") or [None, None])[1]}
        for k, v in RES["ablations"].items() if "valB" in v]
pd.DataFrame(rows).to_csv(f"{out}/ablation_validation.csv", index=False)
print(pd.DataFrame(rows).round(3).to_string()); print("elapsed", RES["elapsed_s"])
