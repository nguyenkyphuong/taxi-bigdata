"""B4 — Dev selection (protocol §4.2, §7). Runs in the Colab kernel on B3 outputs copied from HDFS.
argv: base_counts_dir hsb_counts_dir out_dir
Selection uses val-A only (mean over 6 months of MRA). All configs are saved; val-B is reported."""
import sys, json, time, itertools, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import numpy as np, pandas as pd, pyarrow.dataset as ds
from hsb_core import hsb_probs, decide, majority, metrics, region_table, paired_bootstrap, support_bins

base_dir, cube_dir, out = sys.argv[1], sys.argv[2], sys.argv[3]
os.makedirs(out, exist_ok=True)
MONTHS = ["2014-04", "2014-05", "2014-06", "2014-07", "2014-08", "2014-09"]
t0 = time.time()
base = ds.dataset(base_dir, format="parquet", partitioning="hive").to_table(
    filter=ds.field("train_subset") == "validation").to_pandas()
base["pickup_month"] = base["pickup_month"].astype(str)
hw = base.hour_weekend.values.astype(int); hr = hw % 24; wk = hw // 24
band = np.select([hr < 6, hr < 10, hr < 16, hr < 20], [0, 1, 2, 3], 4)
base["tb10"] = band + 5 * wk; base["hw48"] = hw
cubes = {m: ds.dataset(cube_dir, format="parquet", partitioning="hive").to_table(
            filter=ds.field("source") == f"dev_{m}").to_pandas() for m in MONTHS}
for m in MONTHS: cubes[m]["scheme"] = cubes[m]["scheme"].astype(str)
print("loaded", round(time.time() - t0, 1), "s", flush=True)

_SC = {}
def scoring(m, half, tcol=None):
    if (m, half, tcol) in _SC: return _SC[(m, half, tcol)]
    q = base[(base.pickup_month == m) & (base.val_half == half)]
    keys = ["gi", "gj"] + ([tcol] if tcol else []) + ["label"]
    _SC[(m, half, tcol)] = q.groupby(keys, as_index=False)["count"].sum()
    return _SC[(m, half, tcol)]

GRID = []
for a, K in itertools.product([0.5, 2, 8, 32], [4, 6]):
    GRID.append({"model": "A3", "alpha": a, "K": K, "scheme": "none", "order": "-"})
for a, K, o, s in itertools.product([0.5, 2, 8, 32], [4, 6], ["space", "time"], ["tb10", "hw48"]):
    GRID.append({"model": "A4", "alpha": a, "K": K, "scheme": s, "order": o})

def run(cfg, m, half, keep=False):
    tcol = None if cfg["scheme"] == "none" else cfg["scheme"]
    q = scoring(m, half, tcol)
    if cfg["model"] == "A1":
        pred = majority(cubes[m], q.gi.values, q.gj.values); P = None
    else:
        P = hsb_probs(cubes[m], q.gi.values, q.gj.values, cfg["alpha"], cfg["K"],
                      t=None if tcol is None else q[tcol].values, scheme=cfg["scheme"], order=cfg["order"])
        pred = decide(P)
    met = metrics(q.gi.values, q.gj.values, q.label.values, q["count"].values, pred, P)
    tab = region_table(q.gi.values, q.gj.values, q.label.values, q["count"].values, pred) if keep else None
    return met, tab

rows = []
for cfg in GRID:
    for half in ["A", "B"]:
        ms = [run(cfg, m, half)[0] for m in MONTHS]
        r = dict(cfg, half=half, mean_region_acc=np.mean([x["mean_region_acc"] for x in ms]),
                 pickup_acc=np.mean([x["pickup_acc"] for x in ms]), balanced_acc=np.mean([x["balanced_acc"] for x in ms]),
                 macro_f1=np.mean([x["macro_f1"] for x in ms]), log_loss=np.mean([x["log_loss"] for x in ms]),
                 brier=np.mean([x["brier"] for x in ms]), ece=np.mean([x["ece"] for x in ms]),
                 recall_uber=np.mean([x["recall_y_g_u"][2] for x in ms]),
                 **{f"mra_{m}": x["mean_region_acc"] for m, x in zip(MONTHS, ms)})
        rows.append(r)
    print(cfg, "valA", round(rows[-2]["mean_region_acc"], 4), "valB", round(rows[-1]["mean_region_acc"], 4), flush=True)
sel = pd.DataFrame(rows)
sel.to_csv(f"{out}/dev_selection.csv", index=False)

def pick(model):
    a = sel[(sel.model == model) & (sel.half == "A")].copy()
    best = a.mean_region_acc.max()
    a = a[a.mean_region_acc >= best - 0.01]                      # ties within 0.01 pp (protocol §7.2)
    a["_k"] = a.K; a["_a"] = (np.log2(a.alpha) - 3).abs()
    a["_o"] = (a.order == "time").astype(int); a["_s"] = (a.scheme == "hw48").astype(int)
    return a.sort_values(["_k", "_a", "_o", "_s"]).iloc[0][["model", "alpha", "K", "scheme", "order"]].to_dict()
chosen = {"A3": pick("A3"), "A4": pick("A4")}
for c in chosen.values(): c["alpha"] = float(c["alpha"]); c["K"] = int(c["K"])
print("chosen", chosen, flush=True)

# ---- val-B report: chosen A3 / A4 vs A1 majority, bootstrap CI, support bins
A1 = {"model": "A1", "scheme": "none"}
rep = {"chosen_on_valA": chosen, "valB": {}}
tabs = {}
for name, cfg in [("A1", A1), ("A3", chosen["A3"]), ("A4", chosen["A4"])]:
    res = [run(cfg, m, "B", keep=True) for m in MONTHS]
    tabs[name] = [t for _, t in res]
    rep["valB"][name] = {"per_month": {m: x for m, (x, _) in zip(MONTHS, res)},
                         "mean_region_acc": float(np.mean([x["mean_region_acc"] for x, _ in res]))}
# A4 tables are by (gi,gj) too (region_table aggregates over t), so all align on region index
rep["delta_A3_vs_A1_valB"] = paired_bootstrap(tabs["A3"], tabs["A1"])
rep["delta_A4_vs_A3_valB"] = paired_bootstrap(tabs["A4"], tabs["A3"])
sb = []
for m, ta, tb in zip(MONTHS, tabs["A3"], tabs["A1"]):
    sup = cubes[m][(cubes[m].scheme == "none") & (cubes[m].level == 0)].set_index(["a", "b"])[["n0", "n1", "n2"]].sum(1)
    sup.index.names = ["gi", "gj"]
    g = support_bins(ta, tb, sup); g["month"] = m; sb.append(g)
sb = pd.concat(sb); sb.to_csv(f"{out}/dev_support_bins_A3_vs_A1_valB.csv", index=False)
rep["support_bins_mean_over_months"] = sb.groupby("bin", observed=False)[["regions", "acc_a", "acc_b", "contrib_pp"]].mean().round(4).reset_index().to_dict("records")
# P0 sanity (protocol §9.2): April, alpha=8, K=6, val-B (new split) vs P0 72.197
p0cfg = {"model": "A3", "alpha": 8, "K": 6, "scheme": "none", "order": "-"}
rep["p0_sanity_2014_04_valB"] = {"mra": run(p0cfg, "2014-04", "B")[0]["mean_region_acc"], "p0_reported": 72.197}
rep["p0_sanity_2014_04_valB"]["abs_diff"] = abs(rep["p0_sanity_2014_04_valB"]["mra"] - 72.197)
rep["p0_sanity_2014_04_valB"]["pass_le_0.5pp"] = rep["p0_sanity_2014_04_valB"]["abs_diff"] <= 0.5
rep["elapsed_s"] = round(time.time() - t0, 1)
json.dump(rep, open(f"{out}/dev_selection_report.json", "w"), indent=1, default=float)
print(json.dumps({k: rep[k] for k in ["chosen_on_valA", "delta_A3_vs_A1_valB", "delta_A4_vs_A3_valB", "p0_sanity_2014_04_valB"]}, indent=1, default=float))
print({k: v["mean_region_acc"] for k, v in rep["valB"].items()})
