"""HSB core (protocol docs/hsb_protocol.md v1.1 §3; paired_block_bootstrap = v1.1 §6.1). Pure NumPy/pandas; used by B4/B5/C and by the demo service.
Counts table layout (from B3 hsb_counts): columns scheme, level, a, b, t, n0, n1, n2 (one count source).
"""
import numpy as np, pandas as pd

def _lookup(cnt_level, a, b, t):
    """counts (len(q),3) for query keys; zeros where the key is absent."""
    if cnt_level is None or len(cnt_level) == 0:
        return np.zeros((len(a), 3))
    idx = pd.MultiIndex.from_arrays([a, b, t])
    return cnt_level.reindex(idx).fillna(0).to_numpy(dtype=float)

_IDX_CACHE = {}
def index_counts(cube, scheme):
    """dict level -> DataFrame[n0,n1,n2] indexed by (a,b,t) for one scheme (memoized per cube object)."""
    key = (id(cube), scheme)
    hit = _IDX_CACHE.get(key)
    if hit is None or hit[0] is not cube:        # identity check: id() of a freed object can be reused
        c = cube[cube.scheme == scheme]
        hit = (cube, {int(k): g.set_index(["a", "b", "t"])[["n0", "n1", "n2"]].sort_index() for k, g in c.groupby("level")})
        _IDX_CACHE[key] = hit                    # holding the cube keeps its id unique while cached
    return hit[1]

def clear_cache():
    _IDX_CACHE.clear()

def global_prior(cube_none, cube_t=None, t=None):
    """Laplace global prior from the coarsest level (all levels sum to the source size)."""
    if cube_t is None:
        top = cube_none[max(cube_none)]
        g = top[["n0", "n1", "n2"]].to_numpy(float).sum(0)
        return (g + 1) / (g.sum() + 3)
    top = cube_t[max(cube_t)]
    g = top.groupby(level="t")[["n0", "n1", "n2"]].sum()
    p = (g.to_numpy(float) + 1) / (g.to_numpy(float).sum(1, keepdims=True) + 3)
    return pd.DataFrame(p, index=g.index).reindex(t).fillna(1 / 3).to_numpy()

def hsb_probs(cube, gi, gj, alpha, K, t=None, scheme="none", order="space"):
    """p_0(.) for query cells.
    scheme 'none': spatial chain g_K..g_0 from the global prior.
    scheme tb10/hw48 + order 'space': chain (g_K,t)..(g_0,t) from global p(c|t).
    scheme tb10/hw48 + order 'time' : spatial chain g_K..g_0, then finest (g_0,t).
    K = 0 smooths level 0 directly to the global prior (ablation A2/A5); K = -1 returns the global prior only."""
    gi = np.asarray(gi, dtype=np.int64); gj = np.asarray(gj, dtype=np.int64)
    sp = index_counts(cube, "none")
    if scheme == "none" or order == "time":
        P = np.tile(global_prior(sp), (len(gi), 1))
        tt = np.full(len(gi), -1)
        for k in range(K, -1, -1):
            n = _lookup(sp.get(k), gi >> k, gj >> k, tt)
            P = (n + alpha * P) / (n.sum(1, keepdims=True) + alpha)
        if scheme == "none":
            return P
        ct = index_counts(cube, scheme)
        n = _lookup(ct.get(0), gi, gj, np.asarray(t))
        return (n + alpha * P) / (n.sum(1, keepdims=True) + alpha)
    ct = index_counts(cube, scheme)
    t = np.asarray(t)
    P = global_prior(sp, ct, t)
    for k in range(K, -1, -1):
        n = _lookup(ct.get(k), gi >> k, gj >> k, t)
        P = (n + alpha * P) / (n.sum(1, keepdims=True) + alpha)
    return P

def decide(P):
    """argmax with exact ties -> -2 (TIE, counted incorrect as in V2)."""
    mx = P.max(1, keepdims=True)
    tie = (P == mx).sum(1) > 1
    return np.where(tie, -2, P.argmax(1))

def majority(cube, gi, gj):
    """A1 regional majority on the count source (V2 proxy): unseen -> -1 (UNKNOWN), tie -> -2."""
    sp = index_counts(cube, "none")
    n = _lookup(sp.get(0), np.asarray(gi), np.asarray(gj), np.full(len(gi), -1))
    mx = n.max(1, keepdims=True); tie = (n == mx).sum(1) > 1
    return np.where(n.sum(1) == 0, -1, np.where(tie, -2, n.argmax(1)))

# ---------------- metrics on a weighted scoring summary: rows = (region gi,gj, [t], label, n) ----------------
def metrics(gi, gj, label, n, pred, P=None, region_mask=None):
    """V2 definitions on aggregated rows. pred/P are per row. Returns dict (percent)."""
    label = np.asarray(label); n = np.asarray(n, float); pred = np.asarray(pred)
    ok = (pred == label) * n
    df = pd.DataFrame({"gi": gi, "gj": gj, "ok": ok, "n": n})
    r = df.groupby(["gi", "gj"])[["ok", "n"]].sum()
    out = {"regions": int(len(r)), "pickups": int(n.sum()),
           "mean_region_acc": 100 * float((r.ok / r.n).mean()),
           "pickup_acc": 100 * float(ok.sum() / n.sum())}
    rec, f1 = [], []
    for c in (0, 1, 2):
        tp = n[(pred == c) & (label == c)].sum(); sup = n[label == c].sum(); prd = n[pred == c].sum()
        rc = tp / sup if sup else 0.0; pr = tp / prd if prd else 0.0
        rec.append(rc); f1.append(2 * pr * rc / (pr + rc) if pr + rc else 0.0)
    out["recall_y_g_u"] = [100 * x for x in rec]
    out["balanced_acc"] = 100 * float(np.mean(rec)); out["macro_f1"] = 100 * float(np.mean(f1))
    out["coverage_pickups"] = 100 * float(n[pred != -1].sum() / n.sum())
    if P is not None:
        py = np.clip(P[np.arange(len(label)), label], 1e-12, 1)
        out["log_loss"] = float(-(n * np.log(py)).sum() / n.sum())
        oh = np.eye(3)[label]
        out["brier"] = float((n * ((P - oh) ** 2).sum(1)).sum() / n.sum())
        conf = P.max(1); corr = (pred == label).astype(float)
        bins = np.minimum((conf * 15).astype(int), 14)
        e = 0.0
        for bq in range(15):
            m = bins == bq
            if n[m].sum():
                e += n[m].sum() / n.sum() * abs((corr[m] * n[m]).sum() / n[m].sum() - (conf[m] * n[m]).sum() / n[m].sum())
        out["ece"] = float(e)
    return out

def region_table(gi, gj, label, n, pred):
    """per-region (gi,gj) correct and total; used for bootstrap and support bins."""
    df = pd.DataFrame({"gi": gi, "gj": gj, "ok": (np.asarray(pred) == np.asarray(label)) * np.asarray(n, float), "n": np.asarray(n, float)})
    return df.groupby(["gi", "gj"])[["ok", "n"]].sum()

def paired_bootstrap(tables_a, tables_b, B=1000, seed=2026):
    """Paired cluster bootstrap by region, stratified by month (protocol §6.1).
    tables_a/b: list (one per month) of region tables (index region, cols ok,n) with identical index.
    Returns point delta (pp), 95% percentile CI, and bootstrap sd."""
    rng = np.random.default_rng(seed)
    acc_a = [ (t.ok / t.n).to_numpy() for t in tables_a ]
    acc_b = [ (tb.reindex(ta.index).ok / tb.reindex(ta.index).n).to_numpy() for ta, tb in zip(tables_a, tables_b) ]
    point = 100 * (np.mean([a.mean() for a in acc_a]) - np.mean([b.mean() for b in acc_b]))
    d = [a - b for a, b in zip(acc_a, acc_b)]
    boots = np.empty(B)
    for i in range(B):
        boots[i] = 100 * np.mean([x[rng.integers(0, len(x), len(x))].mean() for x in d])
    lo, hi = np.percentile(boots, [2.5, 97.5])
    return {"delta_pp": float(point), "ci95": [float(lo), float(hi)], "boot_sd": float(boots.std(ddof=1)), "B": B, "seed": seed}

def paired_block_bootstrap(tables_a, tables_b, level=4, B=10000, seed=2026, chunk=500):
    """Paired spatial block bootstrap (protocol v1.1 §6.1, primary CI).
    Blocks = quadtree cells (gi>>level, gj>>level). Each replicate draws blocks with replacement from the union
    of blocks over all months; the block weights w_b are shared by every month (synchronized resampling).
    MRA*_m = sum_r w_b(r) a_mr / sum_r w_b(r); delta* = mean over months. Tables as in paired_bootstrap.
    Returns point delta (pp), 95% percentile CI, bootstrap sd, centered two-sided p, and block count."""
    rng = np.random.default_rng(seed)
    per = []
    for ta, tb in zip(tables_a, tables_b):
        tb = tb.reindex(ta.index)
        d = (ta.ok / ta.n - tb.ok / tb.n).to_numpy()
        gi = ta.index.get_level_values(0).to_numpy(np.int64) >> level
        gj = ta.index.get_level_values(1).to_numpy(np.int64) >> level
        per.append((pd.MultiIndex.from_arrays([gi, gj]), d))
    blocks = per[0][0].unique()
    for idx, _ in per[1:]:
        blocks = blocks.union(idx.unique())
    nb = len(blocks)
    S, N = [], []
    for idx, d in per:
        pos = blocks.get_indexer(idx)
        S.append(np.bincount(pos, weights=d, minlength=nb)); N.append(np.bincount(pos, minlength=nb).astype(float))
    point = 100 * np.mean([s.sum() / n.sum() for s, n in zip(S, N)])
    boots = np.empty(B); done = 0
    while done < B:
        m = min(chunk, B - done)
        W = rng.multinomial(nb, np.full(nb, 1.0 / nb), size=m).astype(float)
        vals = np.zeros(m)
        for s, n in zip(S, N):
            den = W @ n
            vals += np.where(den > 0, (W @ s) / np.where(den > 0, den, 1), np.nan)
        boots[done:done + m] = 100 * vals / len(S); done += m
    boots = boots[~np.isnan(boots)]
    lo, hi = np.percentile(boots, [2.5, 97.5])
    p = (1 + np.sum(np.abs(boots - point) >= abs(point))) / (len(boots) + 1)
    return {"delta_pp": float(point), "ci95": [float(lo), float(hi)], "boot_sd": float(boots.std(ddof=1)),
            "p_two_sided": float(p), "B": int(len(boots)), "seed": seed, "block_level": level, "n_blocks": int(nb),
            "method": "paired spatial block bootstrap, synchronized across months"}

def support_bins(region_tab_a, region_tab_b, support):
    """Decomposition of delta by support of the count source (protocol §5.3). support: Series indexed like the tables."""
    s = support.reindex(region_tab_a.index).fillna(0)
    bins = pd.cut(s, [-1, 0, 4, 49, 499, np.inf], labels=["0", "1-4", "5-49", "50-499", ">=500"])
    a = region_tab_a.ok / region_tab_a.n; b = region_tab_b.reindex(region_tab_a.index); b = b.ok / b.n
    g = pd.DataFrame({"bin": bins, "a": a, "b": b}).groupby("bin", observed=False).agg(regions=("a", "size"), acc_a=("a", "mean"), acc_b=("b", "mean"))
    g["contrib_pp"] = (g.acc_a - g.acc_b) * g.regions / len(a) * 100
    g[["acc_a", "acc_b"]] *= 100
    return g.reset_index()
