"""Kiểm thử tự động phần cập nhật luồng của demo (khoảng 45 s). Chạy: python demo/test_stream.py
Mở server riêng ở cổng 8799 với thư mục deltas tạm, nên không đụng tới server đang trình diễn."""
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from hsb_d_serve_ref import load, predict  # noqa: E402

PORT = 8799
DOC = json.loads((HERE / "data/stream_presets.json").read_text())
P = DOC["presets"][0]
POINTS = [(P["lat"], P["lon"]), (40.758, -73.9855), (40.68, -73.95), (40.8615, -73.8905), (40.58, -74.15)]


BASE_SUPPORT = {}


def call(path, method="GET"):
    req = urllib.request.Request(f"http://127.0.0.1:{PORT}{path}", method=method)
    return json.loads(urllib.request.urlopen(req, timeout=5).read())


def point(lat, lon):
    r = call(f"/predict?lat={lat}&lon={lon}")
    r.pop("server_ms")
    assert r.pop("base_support") == BASE_SUPPORT.setdefault((lat, lon), r["support"])   # không đổi khi luồng chạy
    return r


def wait(cond, timeout, what):
    t = time.time()
    while time.time() - t < timeout:
        s = call("/stream/status")
        if cond(s):
            return s
        time.sleep(0.1)
    raise AssertionError(f"quá {timeout}s: {what}; {s}")


def ok(msg):
    print("  OK ", msg, flush=True)


def main():
    # đáp án độc lập với server: cube tháng 8 + cube tháng 9 gốc
    aug, prior = load(str(HERE / "data/cube"), "t2aug")
    sep, _ = load(str(HERE / "data/stream_source"), DOC["source"])
    full = [dict(d) for d in aug]
    for k in range(7):
        for c, n in sep[k].items():
            full[k][c] = tuple(x + y for x, y in zip(full[k].get(c, (0, 0, 0)), n))
    g = [sum(v[i] for v in full[6].values()) for i in range(3)]
    prior_full = [(x + 1) / (sum(g) + 3) for x in g]

    h = call("/health"); assert h["ok"] and h["cells_level0"] == len(aug[0]); ok(f"/health {h['cells_level0']:,} ô mức 0")
    base = [point(*p) for p in POINTS]
    assert base == [predict(aug, prior, *p) for p in POINTS]; ok("/predict ban đầu = predict() trên cube tháng 8")
    assert b"Structured Streaming" in urllib.request.urlopen(f"http://127.0.0.1:{PORT}/").read()
    assert len(call("/stream_presets.json")["presets"]) == 1; ok("trang chủ và 1 điểm mẫu mới")
    s = call("/stream/status"); assert (s["done"], s["total"], s["new_trips"], s["running"]) == (0, 24, 0, False); ok("/stream/status 0/24")

    t0 = time.time(); assert call("/stream/toggle", "POST")["running"]
    wait(lambda s: s["done"] >= 3, 8, "3 batch đầu")
    assert not call("/stream/toggle", "POST")["running"]; time.sleep(2.2); a = call("/stream/status"); time.sleep(2); b = call("/stream/status")
    assert a["done"] == b["done"] < 24 and not b["running"]; ok(f"tạm dừng giữ nguyên ở {b['done']}/24")
    call("/stream/reset", "POST")
    assert [point(*p) for p in POINTS] == base and not list(DELTAS.glob("*.parquet")); ok("reset giữa chừng về đúng tháng 8")

    t0 = time.time(); call("/stream/toggle", "POST"); trace, upd, fresh = [], [], []
    while True:
        s, r = call("/stream/status"), point(*POINTS[0])
        row = (s["done"], r["support"], r["backoff_level"], r["name"], [round(100 * x, 1) for x in r["probs"]])
        if not trace or trace[-1][1:] != row[1:]:
            trace.append(row)
        if s["last_update_ms"] and (not upd or upd[-1] != s["last_update_ms"]):
            upd.append(s["last_update_ms"]); fresh.append(s["last_freshness_ms"])
        if s["finished"]:
            break
        assert time.time() - t0 < 60 and not s["error"], s
        time.sleep(0.2)
    wall = time.time() - t0
    assert s["done"] == 24 and s["new_trips"] == DOC["trips"] and not s["running"]
    ok(f"24/24 batch, {s['new_trips']:,} chuyến trong {wall:.1f} s")
    upd.sort(); fresh.sort()
    ok(f"cập nhật batch: trung vị {upd[len(upd)//2]:.0f} ms, max {upd[-1]:.0f} ms; file đến -> tra cứu được: trung vị {fresh[len(fresh)//2]:.0f} ms, max {fresh[-1]:.0f} ms")
    assert [point(*p) for p in POINTS] == [predict(full, prior_full, *p) for p in POINTS]
    assert s["cells_level0"] == len(full[0]); ok("sau 24 batch: /predict = predict() trên cube tháng 8 + tháng 9 gốc")
    r = point(*POINTS[0])
    assert all(base[0][x] == P["before"][x] and r[x] == P["after"][x] for x in ("name", "probs", "support", "backoff_level"))
    assert base[0]["support"] == 0 and r["support"] >= 15 and r["backoff_level"] == 0 and r["name"] != base[0]["name"]
    ok(f"điểm mẫu {POINTS[0]}: diễn biến (batch, support, mức, nhãn, % yellow/green/uber)")
    for row in trace:
        print("       ", row)

    t = time.perf_counter(); call("/stream/reset", "POST"); dt = (time.perf_counter() - t) * 1000
    time.sleep(1.2); s = call("/stream/status")
    assert [point(*p) for p in POINTS] == base and s["done"] == 0 and s["new_trips"] == 0; ok(f"/stream/reset trong {dt:.0f} ms, về đúng tháng 8")

    # file theo cách Spark ghi: nhiều part chung UUID, _temporary phải bị bỏ qua, file hỏng không làm chết thread
    t = pq.read_table(HERE / "data/stream_batches/batch_00.parquet"); n0 = sum(c for k, c in zip(t["k"].to_pylist(), t["count"].to_pylist()) if k == 0)
    (DELTAS / "_temporary/0").mkdir(parents=True); pq.write_table(t, DELTAS / "_temporary/0/part-00000-x.parquet")
    (DELTAS / "hong.parquet").write_bytes(b"PAR1")
    u = "11111111-2222-3333-4444-555555555555"; half = t.num_rows // 2
    for i, part in enumerate((t.slice(0, half), t.slice(half))):
        tmp = DELTAS / f".p{i}.tmp"; pq.write_table(part, tmp); os.replace(tmp, DELTAS / f"part-0000{i}-{u}-c000.snappy.parquet")
    s = wait(lambda s: s["new_trips"] == n0, 5, "file kiểu Spark"); assert s["done"] == 1 and not s["running"]
    s = wait(lambda s: s["error"], 5, "báo lỗi file hỏng"); ok("nhận 2 part cùng UUID = 1 batch; bỏ qua _temporary; báo lỗi file hỏng")
    call("/stream/reset", "POST"); assert not any(DELTAS.iterdir()) and [point(*p) for p in POINTS] == base; ok("reset sạch deltas/")
    try:
        call("/stream/khong-co", "POST"); raise AssertionError("phải trả 404")
    except urllib.error.HTTPError as e:
        assert e.code == 404
    print("PASS")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as d:
        DELTAS = Path(d) / "deltas"
        srv = subprocess.Popen([sys.executable, str(HERE / "server.py"), str(PORT)], env={**os.environ, "HSB_DELTAS_DIR": str(DELTAS)}, stdout=subprocess.DEVNULL)
        try:
            for _ in range(100):
                try:
                    call("/health"); break
                except OSError:
                    time.sleep(0.1)
            main()
        finally:
            srv.terminate(); srv.wait()
