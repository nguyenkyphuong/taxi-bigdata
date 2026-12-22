"""D3/E — HSB online lookup service (stdlib only). Loads one count source (scheme none) into per-level dicts.
GET /predict?lat=..&lon=..  -> {"label","probs","support","backoff_level","cell"};  GET /health.
Query path = protocol §3.1 (alpha 8, K 6); gi/gj = HALF_UP(coord*1000) as in V2 region_id.
argv: cube_dir source port"""
import sys, json, time
from decimal import Decimal, ROUND_HALF_UP
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs
import pyarrow.dataset as ds

ALPHA, K = 8.0, 6
NAMES = ["yellow", "green", "uber"]

def load(cube_dir, source):
    t = ds.dataset(cube_dir, format="parquet", partitioning="hive").to_table(
        filter=(ds.field("source") == source) & (ds.field("scheme") == "none"), columns=["level", "a", "b", "n0", "n1", "n2"]).to_pydict()
    lv = [dict() for _ in range(7)]
    for k, a, b, n0, n1, n2 in zip(t["level"], t["a"], t["b"], t["n0"], t["n1"], t["n2"]):
        lv[k][(a, b)] = (n0, n1, n2)
    g = [sum(v[i] for v in lv[6].values()) for i in range(3)]; s = sum(g)
    prior = [(x + 1) / (s + 3) for x in g]
    return lv, prior

def hu(x): return int(Decimal(str(x)).scaleb(3).quantize(Decimal(1), rounding=ROUND_HALF_UP))

def predict(lv, prior, lat, lon):
    gi, gj = hu(lat), hu(lon); p = prior; lvl = None; sup = 0
    for k in range(K, -1, -1):
        n = lv[k].get((gi >> k, gj >> k), (0, 0, 0)); tot = n[0] + n[1] + n[2]
        p = [(n[i] + ALPHA * p[i]) / (tot + ALPHA) for i in range(3)]
        if tot >= ALPHA: lvl = k
        if k == 0: sup = tot
    mx = max(p); lab = -2 if sum(1 for x in p if x == mx) > 1 else p.index(mx)
    return {"label": lab, "name": NAMES[lab] if lab >= 0 else "TIE", "probs": p, "support": sup,
            "backoff_level": lvl, "cell": [gi, gj]}

if __name__ == "__main__":
    cube_dir, source, port = sys.argv[1], sys.argv[2], int(sys.argv[3])
    t0 = time.time(); LV, PRIOR = load(cube_dir, source); load_s = time.time() - t0
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a): pass
        def do_GET(self):
            u = urlparse(self.path); q = parse_qs(u.query)
            if u.path == "/health":
                body = {"ok": True, "source": source, "load_s": load_s, "cells_level0": len(LV[0])}
            elif u.path == "/predict":
                body = predict(LV, PRIOR, float(q["lat"][0]), float(q["lon"][0]))
            else:
                self.send_response(404); self.end_headers(); return
            b = json.dumps(body).encode()
            self.send_response(200); self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*"); self.send_header("Content-Length", str(len(b)))
            self.end_headers(); self.wfile.write(b)
    print("SERVE_READY", port, round(load_s, 2), flush=True)
    ThreadingHTTPServer(("0.0.0.0", port), H).serve_forever()
