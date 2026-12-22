"""Demo HSB — server HTTP (chỉ thư viện chuẩn + pyarrow).

Dùng lại nguyên hàm load()/predict() của dịch vụ đã benchmark ở Phase D (src/hsb/hsb_d_serve.py, bản sao
hsb_d_serve_ref.py), nên kết quả và độ trễ giống phép đo trong báo cáo.

  GET /                      trang bản đồ (index.html)
  GET /predict?lat=&lon=     dự đoán HSB cho một điểm: nhãn, xác suất, support, mức back-off
                             (kèm base_support = support tháng 8: bằng 0 thì V2 trả UNKNOWN)
  GET /suggest?lat=&lon=     chế độ "Paper §6.1": 32 điểm ngẫu nhiên trong bán kính 100 m, bỏ phiếu đa số
  GET /regions               lớp bản đồ tháng 4/2014: thực tế / V2 / HSB theo region
  GET /health

Cập nhật luồng (Structured Streaming): một thread nền quét demo/data/deltas/ mỗi 0.5 s; mọi file Parquet (k, a, b, label, count)
xuất hiện ở đó, do hsb_d_stream.py ghi (out_dir = demo/data) hoặc do bộ phát lại, được cộng vào count cube trong RAM.

  GET  /stream/status        tiến độ batch, số chuyến mới, độ trễ cập nhật
  POST /stream/toggle        chạy / tạm dừng phát lại 24 batch tháng 9 (1.5 s một batch)
  POST /stream/reset         xóa deltas/, đưa cube về tháng 8
  GET  /stream_presets.json  điểm mẫu "ô mới phát sinh tháng 9"

Chạy:  python demo/server.py            (mặc định cổng 8765, cube tháng 8 = nguồn T2)
"""
import json
import math
import os
import random
import re
import shutil
import sys
import threading
import time
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from pathlib import Path
from urllib.parse import urlparse, parse_qs

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import pyarrow.parquet as pq  # noqa: E402
from hsb_d_serve_ref import load, predict, NAMES  # noqa: E402

CUBE = HERE / "data/cube"
SOURCE = "t2aug"
PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 8765

t0 = time.time()
LV, PRIOR = load(str(CUBE), SOURCE)
LOAD_S = time.time() - t0
REGIONS = (HERE / "data/regions_2014-04.json").read_bytes()
INDEX = (HERE / "index.html").read_bytes()

# ---------- cập nhật luồng ----------
BATCHES = sorted((HERE / "data/stream_batches").glob("batch_*.parquet"))
PRESETS = HERE / "data/stream_presets.json"
DELTAS = Path(os.environ.get("HSB_DELTAS_DIR", HERE / "data/deltas"))   # biến môi trường chỉ dùng khi kiểm thử
SCAN_S, REPLAY_S = 0.5, 1.5

BASE_LV, BASE_PRIOR = [dict(d) for d in LV], list(PRIOR)   # bản gốc tháng 8 (tuple bất biến nên sao chép dict là đủ)
LOCK = threading.Lock()                                    # bảo vệ LV, PRIOR và toàn bộ trạng thái bên dưới
WAKE = threading.Event()                                   # đánh thức bộ phát lại ngay khi bấm Chạy
G = [sum(v[i] for v in LV[6].values()) for i in range(3)]  # tổng theo nhãn, để tính lại PRIOR như load()


def fresh_state(epoch=0):
    return {"epoch": epoch, "running": False, "next": 0, "files": set(), "batches": set(), "trips": 0,
            "update_ms": None, "freshness_ms": None, "error": None}


ST = fresh_state()


def batch_id(path):
    """Một micro-batch Spark có thể ghi nhiều part file chung một UUID; file phát lại thì mỗi file là một batch."""
    m = re.match(r"part-\d+-([0-9a-f-]{36})", path.name)
    return m.group(1) if m else path.stem


def delta_files():
    """File đã ghi xong trong deltas/ (bỏ qua _temporary và file ẩn của Spark)."""
    return sorted(f for f in DELTAS.rglob("*.parquet")
                  if not any(p.startswith(("_", ".")) for p in f.relative_to(DELTAS).parts))


def clear_deltas(pattern="*"):
    """Chỉ xóa những thứ Spark / bộ phát lại tạo ra trong deltas/."""
    for f in DELTAS.glob(pattern):
        if f.name == "_temporary":
            shutil.rmtree(f, ignore_errors=True)
        elif f.suffix in (".parquet", ".crc", ".tmp") or f.name == "_SUCCESS":
            f.unlink(missing_ok=True)


def ingest(path, epoch):
    """Đọc một file delta (ngoài khóa) rồi cộng dồn vào LV/PRIOR (trong khóa). Bỏ qua nếu vừa reset giữa chừng."""
    t = time.perf_counter()
    arrived = path.stat().st_ctime                         # lúc file được đổi tên vào deltas/
    d = pq.ParquetFile(path).read(columns=["k", "a", "b", "label", "count"]).to_pydict()
    rows = list(zip(d["k"], d["a"], d["b"], d["label"], d["count"]))
    if any(not (0 <= k <= 6 and 0 <= c <= 2) for k, _, _, c, _ in rows):
        raise ValueError("k hoặc label ngoài phạm vi")
    with LOCK:
        if ST["epoch"] != epoch:
            return
        for k, a, b, c, n in rows:
            v = list(LV[k].get((a, b), (0, 0, 0)))
            v[c] += n
            LV[k][(a, b)] = tuple(v)
            if k == 6:
                G[c] += n
            elif k == 0:
                ST["trips"] += n
        s = sum(G)
        PRIOR[:] = [(x + 1) / (s + 3) for x in G]
        ST["files"].add(path)
        ST["batches"].add(batch_id(path))
        ST["update_ms"] = (time.perf_counter() - t) * 1000
        ST["freshness_ms"] = max(0.0, (time.time() - arrived) * 1000)
        ST["error"] = None


def watch_deltas():
    while True:
        with LOCK:
            epoch, seen = ST["epoch"], set(ST["files"])
        for f in delta_files():
            if f in seen:
                continue
            try:
                ingest(f, epoch)
            except Exception as e:                         # file chưa ghi xong hoặc sai schema: thử lại ở lần quét sau
                with LOCK:
                    if ST["epoch"] == epoch:
                        ST["error"] = f"{f.name}: {e}"[:200]
        time.sleep(SCAN_S)


def replay():
    """Thả lần lượt từng file của stream_batches/ vào deltas/ khi đang ở trạng thái chạy."""
    while True:
        dropped = False
        with LOCK:
            if ST["running"] and ST["next"] < len(BATCHES):
                src = BATCHES[ST["next"]]
                DELTAS.mkdir(parents=True, exist_ok=True)
                tmp = DELTAS / f".{src.name}.tmp"
                shutil.copyfile(src, tmp)
                os.replace(tmp, DELTAS / src.name)         # đổi tên nguyên tử: watcher không bao giờ thấy file dở
                ST["next"] += 1
                dropped = True
            if ST["next"] >= len(BATCHES):
                ST["running"] = False
        if dropped:
            time.sleep(REPLAY_S)
        else:
            WAKE.wait()
            WAKE.clear()


def status():
    """Gọi khi đang giữ LOCK."""
    done, total = len(ST["batches"]), len(BATCHES)
    return {"running": ST["running"], "finished": total > 0 and ST["next"] >= total and done >= total,
            "done": done, "total": total, "new_trips": ST["trips"], "last_update_ms": ST["update_ms"],
            "last_freshness_ms": ST["freshness_ms"], "cells_level0": len(LV[0]), "error": ST["error"]}


def toggle():
    with LOCK:
        ST["running"] = not ST["running"] and ST["next"] < len(BATCHES)
        WAKE.set()
        return status()


def reset():
    with LOCK:
        clear_deltas()
        LV[:] = [dict(d) for d in BASE_LV]
        PRIOR[:] = BASE_PRIOR
        G[:] = [sum(v[i] for v in LV[6].values()) for i in range(3)]
        ST.update(fresh_state(ST["epoch"] + 1))
        return status()


def suggest(lat, lon, n=32, radius_m=100.0, seed=2026):
    """Paper §6.1: lấy n điểm đều trong hình tròn bán kính 100 m, dự đoán từng điểm, chọn dịch vụ nhiều phiếu nhất."""
    rng = random.Random(f"{seed}|{lat:.6f}|{lon:.6f}")
    votes = [0, 0, 0]
    for _ in range(n):
        r = radius_m * math.sqrt(rng.random()); th = 2 * math.pi * rng.random()
        dlat = (r * math.cos(th)) / 111_320.0
        dlon = (r * math.sin(th)) / (111_320.0 * math.cos(math.radians(lat)))
        p = predict(LV, PRIOR, lat + dlat, lon + dlon)
        if p["label"] >= 0:
            votes[p["label"]] += 1
    best = max(votes)
    winner = NAMES[votes.index(best)] if votes.count(best) == 1 else "TIE"
    return {"votes": dict(zip(NAMES, votes)), "suggestion": winner, "points": n, "radius_m": radius_m}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def send(self, body, ctype="application/json"):
        b = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def do_GET(self):
        u = urlparse(self.path); q = parse_qs(u.query)
        try:
            if u.path in ("/", "/index.html"):
                self.send(INDEX, "text/html; charset=utf-8")
            elif u.path == "/predict":
                t = time.perf_counter()
                with LOCK:
                    res = predict(LV, PRIOR, float(q["lat"][0]), float(q["lon"][0]))
                res["base_support"] = sum(BASE_LV[0].get(tuple(res["cell"]), ()))
                res["server_ms"] = (time.perf_counter() - t) * 1000
                self.send(res)
            elif u.path == "/suggest":
                with LOCK:                                 # 32 điểm cùng nhìn một trạng thái cube
                    res = suggest(float(q["lat"][0]), float(q["lon"][0]))
                self.send(res)
            elif u.path == "/regions":
                self.send(REGIONS)
            elif u.path == "/stream/status":
                with LOCK:
                    res = status()
                self.send(res)
            elif u.path == "/stream_presets.json":
                self.send(PRESETS.read_bytes() if PRESETS.exists() else {"presets": []})
            elif u.path == "/health":
                self.send({"ok": True, "source": SOURCE, "load_s": LOAD_S, "cells_level0": len(LV[0])})
            else:
                self.send_response(404); self.end_headers()
        except (KeyError, ValueError):
            self.send_response(400); self.end_headers()

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        action = {"/stream/toggle": toggle, "/stream/reset": reset}.get(urlparse(self.path).path)
        if action:
            self.send(action())
        else:
            self.send_response(404); self.end_headers()


if __name__ == "__main__":
    DELTAS.mkdir(parents=True, exist_ok=True)
    clear_deltas("*batch_*")                               # bản phát lại của lần chạy trước; giữ nguyên file do Spark ghi
    for job in (watch_deltas, replay):
        threading.Thread(target=job, daemon=True).start()
    print(f"HSB demo: cube {SOURCE} nạp trong {LOAD_S:.2f}s, {len(LV[0]):,} ô mức 0 — http://127.0.0.1:{PORT}/", flush=True)
    ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
