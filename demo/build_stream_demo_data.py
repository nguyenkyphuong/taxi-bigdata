"""Chuẩn bị dữ liệu cho phần Structured Streaming của web demo.

Nguồn: count cube THẬT của train tháng 9/2014 (models/hsb/hsb_counts, source=t1_2014-09, scheme=none; 12,397,980 chuyến),
cùng loại tập với cube khởi đầu t2aug (train tháng 8). Bản trích 0.6 MB nằm ở demo/data/stream_source/.

Cube đã gộp theo ô nên không còn thứ tự thời gian của từng chuyến. Script chia số chuyến của mỗi (ô mức 0, nhãn) vào
24 batch bằng phân phối multinomial đều, seed cố định, rồi cộng dồn lên mức 1..6 như hsb_d_stream.py. Vì vậy từng batch là
một cách chia ngẫu nhiên, còn TỔNG 24 batch bằng đúng cube tháng 9 ở cả 7 mức (có kiểm tra bên dưới).

Đầu ra: demo/data/stream_batches/batch_00..23.parquet (k, a, b, label, count — schema của deltas/)
        demo/data/stream_presets.json (1 điểm mẫu: ô mới phát sinh trong tháng 9)
Chạy:   python demo/build_stream_demo_data.py
"""
import hashlib
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from hsb_d_serve_ref import load, predict  # noqa: E402

SOURCE, N_BATCHES, SEED = "t1_2014-09", 24, 20140901
EXPECTED_ROWS = 12_397_980          # source_rows của t1_2014-09 trong reports/hsb/b3_counts_checks_run1.json
MIN_SUPPORT = 15
# Ô được chọn để trình diễn: cạnh bến phà St. George (Staten Island), nằm trên đất liền và đổi nhãn. Ô dịch chuyển qua nhiều
# mức nhất (40659, -74050; mức 5 -> 0) nằm trên mặt nước vịnh Upper Bay, nhiều khả năng do nhiễu GPS, nên không dùng.
DEMO_CELL = (40643, -74075)
SCHEMA = pa.schema([("k", pa.int32()), ("a", pa.int32()), ("b", pa.int32()), ("label", pa.int32()), ("count", pa.int64())])


def find_source():
    for root in (HERE / "data/stream_source", HERE.parent / "models/hsb/hsb_counts"):
        if (root / f"source={SOURCE}/scheme=none").is_dir():
            return root
    sys.exit(f"Không tìm thấy cube {SOURCE}: chép source={SOURCE}/scheme=none từ models/hsb/hsb_counts vào demo/data/stream_source/")


def to_cube(df):
    """Bảng dài (k, a, b, label, count) -> 7 dict {(a, b): (n0, n1, n2)} như load()."""
    lv = [dict() for _ in range(7)]
    for k, a, b, c, n in df.itertuples(index=False):
        t = list(lv[k].get((a, b), (0, 0, 0)))
        t[c] += n
        lv[k][(a, b)] = tuple(t)
    return lv


def make_batches(sep):
    cells = [(a, b, c, n[c]) for (a, b), n in sorted(sep[0].items()) for c in range(3) if n[c] > 0]
    a, b, c, n = (np.array(x) for x in zip(*cells))
    split = np.random.default_rng(SEED).multinomial(n, [1 / N_BATCHES] * N_BATCHES)
    out = []
    for i in range(N_BATCHES):
        m = split[:, i] > 0
        lv = [pd.DataFrame({"k": k, "a": a[m] >> k, "b": b[m] >> k, "label": c[m], "count": split[m, i]}) for k in range(7)]
        out.append(pd.concat(lv).groupby(["k", "a", "b", "label"], as_index=False)["count"].sum())
    return out


def find_presets(aug, prior, sep):
    """Ô có support 0 trong tháng 8, >= MIN_SUPPORT chuyến tháng 9; xếp theo độ dịch chuyển xác suất (total variation)."""
    final = [dict(d) for d in aug]
    for k in range(7):
        for cell, n in sep[k].items():
            final[k][cell] = tuple(x + y for x, y in zip(final[k].get(cell, (0, 0, 0)), n))
    g = [sum(v[i] for v in final[6].values()) for i in range(3)]
    prior2 = [(x + 1) / (sum(g) + 3) for x in g]
    rows = []
    for (gi, gj), n in sep[0].items():
        if (gi, gj) in aug[0] or sum(n) < MIN_SUPPORT:
            continue
        lat, lon = gi / 1000, gj / 1000
        p, q = predict(aug, prior, lat, lon), predict(final, prior2, lat, lon)
        assert p["support"] == 0 and q["support"] == sum(n)
        rows.append({"lat": lat, "lon": lon, "cell": [gi, gj],
                     "before": {x: p[x] for x in ("name", "probs", "support", "backoff_level")},
                     "after": {x: q[x] for x in ("name", "probs", "support", "backoff_level")},
                     "shift_tv": sum(abs(x - y) for x, y in zip(p["probs"], q["probs"])) / 2})
    return sorted(rows, key=lambda r: -r["shift_tv"])


def main():
    root = find_source()
    aug, prior = load(str(HERE / "data/cube"), "t2aug")
    sep, _ = load(str(root), SOURCE)
    for k in range(7):
        assert sum(map(sum, sep[k].values())) == EXPECTED_ROWS, f"mức {k}: tổng chuyến không khớp"

    batches = make_batches(sep)
    total = pd.concat(batches).groupby(["k", "a", "b", "label"], as_index=False)["count"].sum()
    assert to_cube(total) == sep, "tổng 24 batch khác cube tháng 9"

    cand = find_presets(aug, prior, sep)
    best = next((r for r in cand if tuple(r["cell"]) == DEMO_CELL), None)
    if best is None or best["after"]["backoff_level"] != 0 or best["before"]["name"] == best["after"]["name"]:
        sys.exit(f"Ô {DEMO_CELL} không còn thỏa tiêu chí (support 0 -> >= {MIN_SUPPORT}, về mức 0, đổi nhãn)")

    out = HERE / "data/stream_batches"
    out.mkdir(parents=True, exist_ok=True)
    for f in out.glob("batch_*.parquet"):
        f.unlink()
    h = hashlib.sha256()
    for i, b in enumerate(batches):
        f = out / f"batch_{i:02d}.parquet"
        pq.write_table(pa.Table.from_pandas(b, schema=SCHEMA, preserve_index=False), f, compression="snappy")
        h.update(f.read_bytes())

    preset = {"name": "Ô mới phát sinh tháng 9", "zoom": 16, **best}
    doc = {"source": SOURCE, "seed": SEED, "n_batches": N_BATCHES, "trips": EXPECTED_ROWS,
           "criteria": f"support 0 ở t2aug, >= {MIN_SUPPORT} sau 24 batch, về mức 0, đổi nhãn, nằm trên đất liền",
           "candidates_support": len(cand),
           "presets": [preset], "other_candidates": [r for r in cand if r is not best]}
    (HERE / "data/stream_presets.json").write_text(json.dumps(doc, ensure_ascii=False, indent=1))

    rows = [int(b.loc[b.k == 0, "count"].sum()) for b in batches]
    mb = sum(f.stat().st_size for f in out.glob("*.parquet")) / 1e6
    print(f"{N_BATCHES} batch, {sum(rows):,} chuyến ({min(rows):,}–{max(rows):,}/batch), {mb:.1f} MB, sha256 {h.hexdigest()[:16]}")
    p = preset
    print(f"Điểm mẫu: {p['lat']}, {p['lon']} | support {p['before']['support']} -> {p['after']['support']}"
          f" | mức {p['before']['backoff_level']} -> {p['after']['backoff_level']} | {p['before']['name']} -> {p['after']['name']}")
    print(f"({len(cand)} ô có support 0 -> >= {MIN_SUPPORT}; các ô còn lại ghi ở other_candidates)")


if __name__ == "__main__":
    main()
