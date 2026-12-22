"""C1/C2 stage (b) — one-look evaluation of T1 and T2 (protocol v1.1 §5, §6, §10).
Usage from the Colab kernel (BOOTSTRAP available there):
    import hsb_c_evaluate as ev
    ev.main(submit=lambda script, args, name: BOOTSTRAP.submit(script, args=args, hive=True, name=name, timeout=7200),
            hdfs_get=lambda src, dst: BOOTSTRAP.ns["run_cluster_command"]("hdfs", "dfs", "-get", src, dst),
            cfg=dict(...))
Flow: verify lock SHAs -> access files RUNNING (refuse if RUNNING/COMPLETED) -> label join (Spark) -> V2 reproduction check
-> metrics + paired spatial block bootstrap -> write results -> COMPLETED. On exception: FAILED (protocol §10.5)."""
import os, sys, json, time, hashlib, shutil, traceback, datetime
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import numpy as np, pandas as pd, pyarrow.dataset as ds
import hsb_core as hc

MONTHS = ["2014-04", "2014-05", "2014-06", "2014-07", "2014-08", "2014-09"]
STATES = [0, 1, 2, -1, -2]
SESOI = 1.0

def sha(p): return hashlib.sha256(open(p, "rb").read()).hexdigest()
def now(): return datetime.datetime.now(datetime.timezone.utc).isoformat()

# ---------------------------------------------------------------- access guard
def guard_start(paths, lock_sha, preds_sha):
    for p in paths:
        if os.path.exists(p):
            st = json.load(open(p)).get("status")
            if st in ("RUNNING", "COMPLETED"):
                raise SystemExit(f"REFUSED: {p} status {st} (one-look rule, protocol §10.4-5)")
    for p in paths:
        prev = json.load(open(p)) if os.path.exists(p) else None
        json.dump({"status": "RUNNING", "started_utc": now(), "lock_sha256": lock_sha, "predictions_sha256": preds_sha,
                   "previous_attempt": prev}, open(p, "w"), indent=1)

def guard_set(paths, status, **kw):
    for p in paths:
        d = json.load(open(p)); d.update(status=status, **{f"{status.lower()}_utc": now()}, **kw)
        json.dump(d, open(p, "w"), indent=1)

# ---------------------------------------------------------------- block statistics
class Blocks:
    """Per-block sufficient statistics; one weight vector per bootstrap replicate shared by all months."""
    def __init__(self, frames, level):
        keys = pd.concat([pd.DataFrame({"a": f.gi.values >> level, "b": f.gj.values >> level}) for f in frames]).drop_duplicates()
        self.index = pd.MultiIndex.from_frame(keys)
        self.level = level
    def pos(self, gi, gj):
        p = self.index.get_indexer(pd.MultiIndex.from_arrays([np.asarray(gi) >> self.level, np.asarray(gj) >> self.level]))
        assert (p >= 0).all(); return p
    def agg(self, gi, gj, values):
        """values (n, k) -> (nb, k) block sums."""
        p = self.pos(gi, gj); v = np.asarray(values, float).reshape(len(p), -1)
        return np.stack([np.bincount(p, weights=v[:, j], minlength=len(self.index)) for j in range(v.shape[1])], 1)

def region_frame(d, model):
    """per (gi,gj) region: n, ok for one month's rows d."""
    g = d.assign(ok=(d[model].values == d.label.values)).groupby(["gi", "gj"]).agg(n=("ok", "size"), ok=("ok", "sum")).reset_index()
    return g

def conf(d, model):
    """per-row one-hot of (label, pred-state) -> 15 columns."""
    st = pd.Series(d[model].values).map({s: i for i, s in enumerate(STATES)}).to_numpy()
    assert not np.isnan(st.astype(float)).any()
    idx = d.label.values.astype(int) * 5 + st.astype(int)
    return idx

def dominant(counts):
    """V2 dominant(): max==0 -> -1, ties -> -2, else argmax (counts (n,3))."""
    mx = counts.max(1); ties = (counts == mx[:, None]).sum(1)
    return np.where(mx == 0, -1, np.where(ties > 1, -2, counts.argmax(1)))

class Comparison:
    """Everything needed to evaluate model a vs model b on a list of month frames, with block bootstrap."""
    def __init__(self, frames, a, b, level=4):
        self.frames, self.a, self.b, self.blk = frames, a, b, Blocks(frames, level)
        nb = len(self.blk.index); self.nb = nb
        self.mra = {m: [] for m in (a, b)}      # per month: (S (nb,), N (nb,))
        self.cov = {m: [] for m in (a, b)}      # MRA on V2-covered regions
        self.conf = {m: np.zeros((nb, 15)) for m in (a, b)}
        self.dom = {m: np.zeros((nb, 2)) for m in (a, b)}   # correct, actual-unique
        for d in frames:
            v2cov = d.assign(c=(d.v2.values != -1)).groupby(["gi", "gj"]).c.sum()
            for m in (a, b):
                r = region_frame(d, m); acc = r.ok.values / r.n.values
                S = self.blk.agg(r.gi, r.gj, np.c_[acc, np.ones(len(r))])
                self.mra[m].append((S[:, 0], S[:, 1]))
                covmask = (v2cov.reindex(pd.MultiIndex.from_arrays([r.gi, r.gj])).to_numpy() > 0)
                C = self.blk.agg(r.gi, r.gj, np.c_[acc * covmask, covmask.astype(float)])
                self.cov[m].append((C[:, 0], C[:, 1]))
                oh = np.zeros((len(d), 15)); oh[np.arange(len(d)), conf(d, m)] = 1
                self.conf[m] += self.blk.agg(d.gi.values, d.gj.values, oh)
                # dominant-region agreement (V2 definition): per region actual vs predicted dominant label
                lab = d.groupby(["gi", "gj"]).label.value_counts().unstack(fill_value=0).reindex(columns=[0, 1, 2], fill_value=0)
                prd = d[d[m].isin([0, 1, 2])].groupby(["gi", "gj"])[m].value_counts().unstack(fill_value=0) \
                       .reindex(index=lab.index, columns=[0, 1, 2], fill_value=0)
                act, pdm = dominant(lab.to_numpy()), dominant(prd.to_numpy())
                uniq = np.isin(act, [0, 1, 2]); corr = uniq & (act == pdm)
                gi = lab.index.get_level_values(0).to_numpy(); gj = lab.index.get_level_values(1).to_numpy()
                self.dom[m] += self.blk.agg(gi, gj, np.c_[corr, uniq])

    # ---- metric functions on weighted sums; W shape (R, nb)
    @staticmethod
    def _mra(parts, W):
        return 100 * np.mean([(W @ S) / (W @ N) for S, N in parts], axis=0)
    @staticmethod
    def _confmetrics(C):   # C (R, 15) -> dict of (R,)
        M = C.reshape(-1, 3, 5); tot = M.sum((1, 2))
        tp = np.stack([M[:, c, c] for c in range(3)], 1); sup = M.sum(2); prd = M[:, :, :3].sum(1)
        rec = tp / sup; fp = prd - tp; fn = sup - tp; f1 = 2 * tp / (2 * tp + fp + fn)
        return {"pickup_acc": 100 * tp.sum(1) / tot, "balanced_acc": 100 * rec.mean(1), "macro_f1": 100 * f1.mean(1),
                "recall_green": 100 * rec[:, 1], "recall_uber": 100 * rec[:, 2]}
    def values(self, m, W):
        out = {"mean_region_acc": self._mra(self.mra[m], W), "covered_mra": self._mra(self.cov[m], W)}
        out.update(self._confmetrics(W @ self.conf[m]))
        D = W @ self.dom[m]; out["dominant_agreement"] = 100 * D[:, 0] / D[:, 1]
        return out

    def run(self, B=10000, seed=2026, chunk=250):
        one = np.ones((1, self.nb))
        pa, pb = self.values(self.a, one), self.values(self.b, one)
        point = {k: float(pa[k][0] - pb[k][0]) for k in pa}
        rng = np.random.default_rng(seed); boots = {k: [] for k in pa}; done = 0
        while done < B:
            r = min(chunk, B - done)
            W = rng.multinomial(self.nb, np.full(self.nb, 1.0 / self.nb), size=r).astype(float)
            va, vb = self.values(self.a, W), self.values(self.b, W)
            for k in va: boots[k].append(va[k] - vb[k])
            done += r
        res = {}
        for k in pa:
            bt = np.concatenate(boots[k]); bt = bt[np.isfinite(bt)]
            lo, hi = np.percentile(bt, [2.5, 97.5])
            p = (1 + np.sum(np.abs(bt - point[k]) >= abs(point[k]))) / (len(bt) + 1)
            res[k] = {"a": float(pa[k][0]), "b": float(pb[k][0]), "delta_pp": point[k], "ci95": [float(lo), float(hi)],
                      "boot_sd": float(bt.std(ddof=1)), "p_two_sided": float(p), "B_valid": int(len(bt))}
        res["_meta"] = {"method": "paired spatial block bootstrap, synchronized across months", "block_level": self.blk.level,
                        "n_blocks": int(self.nb), "B": B, "seed": seed, "months": len(self.frames)}
        return res

def holm(pvals, alpha=0.05):
    keys = sorted(pvals, key=pvals.get); m = len(keys); adj, run = {}, 0.0
    for i, k in enumerate(keys):
        run = max(run, min(1.0, (m - i) * pvals[k])); adj[k] = run
    return {k: {"p": pvals[k], "p_holm": adj[k], "reject": adj[k] < alpha} for k in pvals}

def tier_state(ci):
    return "POS" if ci[0] > 0 else ("NEG" if ci[1] < 0 else "UNC")

def decide_h1(s1, s2):
    if "NEG" in (s1, s2):
        return "NEGATIVE" + ("" if s1 == s2 else f" ({'T1' if s1 == 'NEG' else 'T2'})")
    return {("POS", "POS"): "CONFIRMED", ("POS", "UNC"): "NOT CONFIRMED", ("UNC", "POS"): "PARTIAL",
            ("UNC", "UNC"): "INCONCLUSIVE"}[(s1, s2)]

def sesoi(delta, ci):
    if ci[0] > SESOI: return "practically meaningful (lower CI > +1.0 pp)"
    if ci[1] < SESOI: return "below SESOI (upper CI < +1.0 pp)"
    if delta >= SESOI: return "SESOI reached by point estimate only"
    return "SESOI not reached by point estimate (CI contains +1.0 pp)"

def decomposition(frames, a, b="v2"):
    """Delta (MRA weighting) split by the state of the V2 prediction: UNKNOWN / TIE / valid label (protocol §5.1)."""
    out = {"UNKNOWN": [], "TIE": [], "valid": []}
    for d in frames:
        n = d.groupby(["gi", "gj"]).size()
        diff = (d[a].values == d.label.values).astype(float) - (d[b].values == d.label.values).astype(float)
        stt = np.where(d[b].values == -1, "UNKNOWN", np.where(d[b].values == -2, "TIE", "valid"))
        t = pd.DataFrame({"gi": d.gi.values, "gj": d.gj.values, "s": stt, "x": diff}).groupby(["gi", "gj", "s"]).x.sum().unstack(fill_value=0)
        t = t.div(n.reindex(t.index), axis=0)
        for s in out: out[s].append(100 * float(t[s].sum() / len(n)) if s in t else 0.0)
    return {s: float(np.mean(v)) for s, v in out.items()}

def prob_metrics(frames, model):
    rows = []
    for d in frames:
        P = d[[f"{model}_p{c}" for c in range(3)]].to_numpy(float)
        m = hc.metrics(d.gi.values, d.gj.values, d.label.values, np.ones(len(d)), d[model].values, P)
        rows.append({k: m[k] for k in ("log_loss", "brier", "ece")})
    return {k: float(np.mean([r[k] for r in rows])) for k in rows[0]}

def coverage(frames, model):
    c = np.mean([100 * float((d[model].values != -1).mean()) for d in frames])
    v = np.mean([100 * float(np.isin(d[model].values, [0, 1, 2]).mean()) for d in frames])
    return {"coverage_pickups": float(c), "valid_coverage_pickups": float(v)}

def support_table(frames, cubes, a, b="v2"):
    """protocol §5.3: per month then mean over months; support = level-0 count of the count source."""
    tabs = []
    for d, cube in zip(frames, cubes):
        sp = hc.index_counts(cube, "none")[0]
        ta = hc.region_table(d.gi.values, d.gj.values, d.label.values, np.ones(len(d)), d[a].values)
        tb = hc.region_table(d.gi.values, d.gj.values, d.label.values, np.ones(len(d)), d[b].values)
        sup = sp.reindex(pd.MultiIndex.from_arrays([ta.index.get_level_values(0), ta.index.get_level_values(1), np.full(len(ta), -1)])) \
                .fillna(0).sum(1).to_numpy()
        tabs.append(hc.support_bins(ta, tb, pd.Series(sup, index=ta.index)))
    t = pd.concat(tabs).groupby("bin", observed=False).agg(regions=("regions", "mean"), acc_a=("acc_a", "mean"),
                                                            acc_b=("acc_b", "mean"), contrib_pp=("contrib_pp", "mean")).reset_index()
    return t

# ---------------------------------------------------------------- main
def main(submit, hdfs_get, cfg):
    t0 = time.time()
    R, rep = cfg["root"], cfg["reports"]
    lock = json.load(open(cfg["lock"]))
    bad = {p: h for p, h in lock["sha256"].items() if sha(os.path.join(R, p)) != h}
    if bad: raise SystemExit(f"REFUSED: lock SHA mismatch {bad}")
    a2 = json.load(open(cfg["preds_report"]))
    badp = {f: h for f, h in a2["files_sha256"].items() if sha(os.path.join(cfg["preds_local"], f)) != h}
    if badp: raise SystemExit(f"REFUSED: prediction files differ from stage (a) report {badp}")
    acc = [f"{rep}/t1_access.json", f"{rep}/t2_access.json"]
    guard_start(acc, sha(cfg["lock"]), sha(cfg["preds_report"]))
    try:
        res = submit(f"{R}/src/hsb/hsb_c_eval_join.py",
                     [cfg["hsb_v1"], cfg["preds_hdfs"], cfg["joined_hdfs"], f"{rep}/c_label_join.json"], "hsb_c_eval_join")
        jr = json.load(open(f"{rep}/c_label_join.json"))
        if not jr["pass"]: raise RuntimeError(f"label join acceptance failed: {jr}")
        if os.path.exists(cfg["joined_local"]): shutil.rmtree(cfg["joined_local"])
        hdfs_get(cfg["joined_hdfs"], cfg["joined_local"])
        dset = ds.dataset(cfg["joined_local"], format="parquet", partitioning="hive")
        def frame(tier, month, subset=None):
            d = dset.to_table(filter=(ds.field("tier") == tier) & (ds.field("pickup_month") == month)).to_pandas()
            if subset: d = d[d.train_subset == subset]
            d["label"] = d.label.astype(int)
            return d.reset_index(drop=True)
        T1 = [frame("T1", m) for m in MONTHS]
        T2full = [frame("T2", "2014-09")]
        T2fit = [T2full[0][T2full[0].train_subset == "fit"].reset_index(drop=True)]
        out = {"protocol": "docs/hsb_protocol.md v1.1", "lock_sha256": sha(cfg["lock"]), "started": now()}

        # V2 reproduction check (protocol §9.2) before any HSB metric
        v2mra = np.mean([(region_frame(d, "v2").pipe(lambda r: (r.ok / r.n).mean())) for d in T1]) * 100
        v2acc = 100 * sum(int((d.v2 == d.label).sum()) for d in T1) / sum(len(d) for d in T1)
        out["v2_reproduction"] = {"mra": v2mra, "pickup_acc": v2acc, "expected": [59.6361, 91.4734],
                                  "pass": abs(v2mra - 59.6361) <= 1e-4 + 5e-5 and abs(v2acc - 91.4734) <= 1e-4 + 5e-5}
        print("V2_REPRO", out["v2_reproduction"], flush=True)
        if not out["v2_reproduction"]["pass"]: raise RuntimeError("V2 reproduction failed (protocol §9.2)")

        exps = {
            "T1_A3_vs_V2": (T1, "a3", "v2", "primary"),
            "T2_A3_AUG_FIT_vs_V2": (T2fit, "a3", "v2", "primary"),
            "T2_A3_POOL_FIT_vs_V2": (T2fit, "a3pool", "v2", "secondary"),
            "T2_A3_AUG_FULL_vs_V2": (T2full, "a3", "v2", "sensitivity"),
            "T2_A3_POOL_FULL_vs_V2": (T2full, "a3pool", "v2", "sensitivity"),
            "T1_A4_vs_V2": (T1, "a4", "v2", "exploratory"), "T1_A8_vs_V2": (T1, "a8", "v2", "exploratory"),
            "T1_A4_vs_A3": (T1, "a4", "a3", "exploratory"), "T1_A8_vs_A3": (T1, "a8", "a3", "exploratory"),
            "T2_A4_AUG_FIT_vs_V2": (T2fit, "a4", "v2", "exploratory"), "T2_A8_AUG_FIT_vs_V2": (T2fit, "a8", "v2", "exploratory"),
            "T2_A4_AUG_FIT_vs_A3": (T2fit, "a4", "a3", "exploratory"), "T2_A8_AUG_FIT_vs_A3": (T2fit, "a8", "a3", "exploratory"),
        }
        out["experiments"] = {}
        for name, (fr, a, b, role) in exps.items():
            te = time.time()
            r = Comparison(fr, a, b, level=4).run(B=10000, seed=2026)
            r["_meta"]["role"] = role
            out["experiments"][name] = r
            print(name, role, round(r["mean_region_acc"]["delta_pp"], 4), [round(x, 4) for x in r["mean_region_acc"]["ci95"]],
                  round(time.time() - te, 1), "s", flush=True)
        # sensitivity of the primary CIs: block level 5 and v1.0 region bootstrap
        out["ci_sensitivity"] = {}
        for name in ("T1_A3_vs_V2", "T2_A3_AUG_FIT_vs_V2"):
            fr, a, b, _ = exps[name]
            l5 = Comparison(fr, a, b, level=5).run(B=10000, seed=2026)["mean_region_acc"]
            ta = [hc.region_table(d.gi.values, d.gj.values, d.label.values, np.ones(len(d)), d[a].values) for d in fr]
            tb = [hc.region_table(d.gi.values, d.gj.values, d.label.values, np.ones(len(d)), d[b].values) for d in fr]
            out["ci_sensitivity"][name] = {"block_level5": l5, "region_bootstrap_v1_0": hc.paired_bootstrap(ta, tb, B=1000, seed=2026)}
        # Holm over the 7 secondary A3-vs-V2 comparisons, per primary tier
        SEC = ["pickup_acc", "balanced_acc", "macro_f1", "recall_green", "recall_uber", "dominant_agreement", "covered_mra"]
        out["holm"] = {n: holm({k: out["experiments"][n][k]["p_two_sided"] for k in SEC})
                       for n in ("T1_A3_vs_V2", "T2_A3_AUG_FIT_vs_V2")}
        # H1 decision (protocol §6.2)
        c1 = out["experiments"]["T1_A3_vs_V2"]["mean_region_acc"]; c2 = out["experiments"]["T2_A3_AUG_FIT_vs_V2"]["mean_region_acc"]
        s1, s2 = tier_state(c1["ci95"]), tier_state(c2["ci95"])
        out["H1"] = {"T1_state": s1, "T2_state": s2, "decision": decide_h1(s1, s2),
                     "sesoi_T1": sesoi(c1["delta_pp"], c1["ci95"]), "sesoi_T2": sesoi(c2["delta_pp"], c2["ci95"])}
        # descriptive: decomposition, coverage, probabilistic metrics, support bins (H2)
        out["decomposition_vs_v2"] = {"T1_A3": decomposition(T1, "a3"), "T2_A3_AUG_FIT": decomposition(T2fit, "a3")}
        out["coverage"] = {f"{t}_{m}": coverage(fr, m) for t, fr in (("T1", T1), ("T2fit", T2fit)) for m in ("v2", "a3", "a4", "a8")}
        out["prob_metrics"] = {f"{t}_{m}": prob_metrics(fr, m) for t, fr in (("T1", T1), ("T2fit", T2fit)) for m in ("a3", "a4", "a8")}
        out["prob_metrics"]["T2fit_a3pool"] = prob_metrics(T2fit, "a3pool")
        cube_dir = cfg["cube_dir"]
        def cube(src):
            c = ds.dataset(cube_dir, format="parquet", partitioning="hive").to_table(filter=ds.field("source") == src).to_pandas()
            c["scheme"] = c["scheme"].astype(str); return c
        sb1 = support_table(T1, [cube(f"t1_{m}") for m in MONTHS], "a3"); hc.clear_cache()
        sb2 = support_table(T2fit, [cube("t2aug")], "a3"); hc.clear_cache()
        sb1.to_csv(f"{rep}/t1_support_bins.csv", index=False); sb2.to_csv(f"{rep}/t2_support_bins.csv", index=False)
        def h2(sb, delta):
            low = float(sb[sb.bin.astype(str).isin(["0", "1-4", "5-49"])].contrib_pp.sum())
            return {"C_low_pp": low, "delta_pp": delta, "supported": bool(delta > 0 and low > 0.5 * delta)}
        out["H2"] = {"T1": h2(sb1, c1["delta_pp"]), "T2": h2(sb2, c2["delta_pp"])}
        out["per_month_T1"] = {m: {k: float(region_frame(d, k).pipe(lambda r: (r.ok / r.n).mean()) * 100) for k in ("v2", "a3", "a4", "a8")}
                               for m, d in zip(MONTHS, T1)}
        out["elapsed_s"] = round(time.time() - t0, 1); out["finished"] = now()
        t1 = {k: v for k, v in out.items() if not k.startswith("experiments")}
        json.dump(out, open(f"{rep}/c_results.json", "w"), indent=1, default=float)
        json.dump({k: v for k, v in out["experiments"].items() if k.startswith("T1")}, open(f"{rep}/t1_metrics.json", "w"), indent=1)
        json.dump({k: v for k, v in out["experiments"].items() if k.startswith("T2")}, open(f"{rep}/t2_metrics.json", "w"), indent=1)
        guard_set(acc, "COMPLETED", results_sha256=sha(f"{rep}/c_results.json"))
        print("C_RESULT", json.dumps(out["H1"]), out["elapsed_s"], flush=True)
        return out
    except SystemExit:
        raise
    except Exception as e:
        guard_set(acc, "FAILED", error=repr(e), traceback=traceback.format_exc()[-3000:])
        raise
