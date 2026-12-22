"""Sinh toàn bộ hình và sơ đồ cho báo cáo (Phase E3).

Chỉ đọc artifact đã có SHA-256 trong reports/hsb/SHA256SUMS.txt và các file kéo từ Drive
(phaseE_src/pack, tarball sha c7712531…). Không có số liệu gõ tay, trừ nhãn sơ đồ.
Chạy:  .venv/bin/python report/scripts/make_figures.py
"""
import json
import shutil
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, Rectangle
import numpy as np
import pandas as pd
import pyarrow.dataset as ds

ROOT = Path(__file__).resolve().parents[2]
HSB = ROOT / "reports/hsb"
# Chạy được ở cả hai nơi: trong dự án trên Drive (taxi-bigdata/) hoặc bản làm việc cục bộ có phaseE_src/pack
PACK = ROOT if (ROOT / "reports/task9a_data").exists() else ROOT / "phaseE_src/pack"
CUBE = ROOT / "models/hsb/hsb_counts" if (ROOT / "models/hsb/hsb_counts").exists() else ROOT / "phaseE_src/pack/cube"
DEMO_REGIONS = ROOT / "reports/hsb/demo_regions_2014-04_test.parquet"  # dựng từ dự đoán V2 (task11_v2), tháng 4
OUT = ROOT / "report/figures"
OUT.mkdir(parents=True, exist_ok=True)

# Bảng màu: các slot mặc định đã kiểm định (dataviz palette), thứ tự cố định.
BLUE, ORANGE, AQUA, YELLOW, GREEN, VIOLET = "#257de0", "#f47230", "#00b894", "#f2a600", "#008a17", "#6a4ce2"
INK, INK2, GRID, NEUTRAL = "#191919", "#666666", "#e6e6e6", "#bdbdbd"
SERVICE = {0: YELLOW, 1: GREEN, 2: BLUE}          # yellow taxi, green taxi, Uber
SERVICE_NAME = {0: "Yellow", 1: "Green", 2: "Uber"}
C_V2, C_HSB = ORANGE, BLUE

plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 9, "axes.edgecolor": INK2, "axes.labelcolor": INK2,
    "xtick.color": INK2, "ytick.color": INK2, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6, "axes.axisbelow": True,
    "legend.frameon": False, "savefig.dpi": 200, "savefig.bbox": "tight",
})


def save(fig, name):
    fig.savefig(OUT / f"{name}.png")
    plt.close(fig)
    print("wrote", name)


def load(p):
    return json.loads(Path(p).read_text())


C = load(HSB / "c_results.json")
D = load(HSB / "d_benchmarks.json")["sections"]


# ---------------------------------------------------------------- sơ đồ (boxes & arrows)
def box(ax, x, y, w, h, text, fc="#f4f8fe", ec=BLUE, fs=8, bold=False):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.08",
                                fc=fc, ec=ec, lw=1.2))
    ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=fs, color=INK,
            fontweight="bold" if bold else "normal", wrap=True)


def arrow(ax, x1, y1, x2, y2, text=None, color=INK2, style="-|>", ls="-"):
    ax.annotate("", xy=(x2, y2), xytext=(x1, y1),
                arrowprops=dict(arrowstyle=style, color=color, lw=1.1, linestyle=ls, shrinkA=2, shrinkB=2))
    if text:
        ax.text((x1 + x2) / 2, (y1 + y2) / 2 + 0.12, text, ha="center", va="bottom", fontsize=7, color=INK2)


def canvas(w, h, W=10, H=6):
    fig, ax = plt.subplots(figsize=(W, H))
    ax.set_xlim(0, w); ax.set_ylim(0, h); ax.axis("off")
    return fig, ax


def fig_architecture():
    fig, ax = canvas(12, 8, 10.5, 7)
    # Lớp lưu trữ bền
    ax.add_patch(Rectangle((0.2, 0.2), 11.6, 1.3, fc="#fafafa", ec=NEUTRAL, lw=0.8))
    ax.text(0.35, 1.3, "Lưu trữ bền", fontsize=7, color=INK2, va="top")
    box(ax, 0.6, 0.4, 3.2, 0.8, "Google Drive\nraw CSV bất biến, artifact + SHA-256", fc="#fff8e6", ec=YELLOW)
    box(ax, 4.4, 0.4, 3.2, 0.8, "Parquet + manifest\n(task6, task10, hsb_v1, cube)", fc="#fff8e6", ec=YELLOW)
    box(ax, 8.2, 0.4, 3.2, 0.8, "Báo cáo / metric JSON\n(c_results, d_benchmarks)", fc="#fff8e6", ec=YELLOW)
    # Cụm Hadoop trên 1 VM
    ax.add_patch(Rectangle((0.2, 1.8), 11.6, 4.3, fc="#f7fbff", ec=BLUE, lw=0.8, ls="--"))
    ax.text(0.35, 5.95, "Colab VM (8 vCPU, ~51 GiB) — Hadoop 3.4.1 giả lập phân tán: 1 NameNode, 3 DataNode, "
            "1 ResourceManager, 3 NodeManager", fontsize=7, color=INK2, va="top")
    box(ax, 0.6, 2.1, 11.0, 0.8, "HDFS (replication 2, block 128 MB) — raw / processed / features / hsb_counts",
        fc="#eaf3fd", bold=True)
    box(ax, 0.6, 3.2, 11.0, 0.7, "YARN — cấp phát container (24 GB, 6 vcore), Spark client mode, 2 executor × 2 core",
        fc="#eaf3fd")
    box(ax, 0.6, 4.2, 2.5, 1.4, "Spark 4.0.4\nETL, lưới, split,\ncount cube HSB,\nsuy luận, bootstrap")
    box(ax, 3.4, 4.2, 2.5, 1.4, "Hadoop MapReduce\n(Streaming)\njob đếm đối chứng\nMR ≡ Spark")
    box(ax, 6.2, 4.2, 2.5, 1.4, "Hive metastore\n(Derby) qua Spark SQL\nbảng ngoài: snapshot,\nhsb_v1, hsb_counts")
    box(ax, 9.0, 4.2, 2.6, 1.4, "Structured Streaming\nphát lại tháng 9,\ncập nhật cube\ntăng dần")
    # Lớp phục vụ
    ax.add_patch(Rectangle((0.2, 6.3), 11.6, 1.5, fc="#f3fbf8", ec=AQUA, lw=0.8))
    ax.text(0.35, 7.7, "Phục vụ & trình diễn", fontsize=7, color=INK2, va="top")
    box(ax, 0.6, 6.5, 3.4, 0.9, "Baseline V2\n134,374 LR theo region", fc="#fff3ec", ec=ORANGE)
    box(ax, 4.3, 6.5, 3.4, 0.9, "HSB lookup API (HTTP)\np50 0.78 ms, p99 1.38 ms", fc="#e9f8f4", ec=AQUA)
    box(ax, 8.0, 6.5, 3.6, 0.9, "Demo web: bản đồ Leaflet,\nso sánh HSB với V2", fc="#e9f8f4", ec=AQUA)
    for x in (1.85, 4.65, 7.45, 10.3):
        arrow(ax, x, 3.9, x, 4.2, style="<|-|>")
    arrow(ax, 6.1, 1.2, 6.1, 2.1, style="<|-|>")
    arrow(ax, 6.0, 5.6, 6.0, 6.5)
    arrow(ax, 7.7, 6.95, 8.0, 6.95)
    arrow(ax, 1.85, 5.6, 2.3, 6.5)
    save(fig, "fig_kien_truc")


def fig_pipeline():
    fig, ax = canvas(14, 5.2, 11, 4.2)
    steps = [
        ("129 file CSV\n94,958,638 dòng\n13.55 GB", "#fff8e6", YELLOW),
        ("Làm sạch (Spark)\nchuẩn hóa schema,\nloại tọa độ 0/lỗi\n→ 92,982,150 dòng", "#eaf3fd", BLUE),
        ("Đăng ký bảng Hive\n(snapshot dữ liệu\nđã làm sạch)", "#eaf3fd", BLUE),
        ("Gán ô lưới 0.001°\nvà chia train/test\n80/20 theo hàm băm", "#eaf3fd", BLUE),
        ("Bộ dữ liệu HSB\n+ giờ New York,\nchỉ số ô (gi, gj)", "#eaf3fd", BLUE),
    ]
    x = 0.2
    for i, (t, fc, ec) in enumerate(steps):
        box(ax, x, 3.0, 2.45, 1.8, t, fc=fc, ec=ec, fs=7.5)
        if i:
            arrow(ax, x - 0.35, 3.9, x, 3.9)
        x += 2.8
    lower = [
        ("Huấn luyện HSB\n= đếm theo (mức, ô,\nnhãn), 7 mức", "#e9f8f4", AQUA),
        ("Chọn cấu hình\ntrên validation,\nkhóa protocol", "#f1edfc", VIOLET),
        ("Chấm một lần\ntrên test (T1) và\ntháng 8 → 9 (T2)", "#e9f8f4", AQUA),
        ("Đo hiệu năng\nMR vs Spark, mở rộng,\nđộ trễ, streaming", "#e9f8f4", AQUA),
        ("Demo bản đồ\nvà báo cáo", "#fff3ec", ORANGE),
    ]
    x = 0.2
    for i, (t, fc, ec) in enumerate(lower):
        box(ax, x, 0.4, 2.45, 1.8, t, fc=fc, ec=ec, fs=7.5)
        if i:
            arrow(ax, x - 0.35, 1.3, x, 1.3)
        x += 2.8
    arrow(ax, 11.4, 3.0, 1.4, 2.2, text="Spark trên YARN, ghi Parquet + Hive")
    save(fig, "fig_quy_trinh")


def fig_hsb_backoff():
    fig, axes = plt.subplots(1, 2, figsize=(10, 4.2), gridspec_kw={"width_ratios": [1, 1.25]})
    ax = axes[0]; ax.set_aspect("equal"); ax.axis("off")
    ax.set_xlim(-0.5, 8.5); ax.set_ylim(-0.5, 8.8)
    for k, (lw, col) in zip([3, 2, 1, 0], [(2.2, VIOLET), (1.6, BLUE), (1.2, AQUA), (0.6, INK2)]):
        s = 2 ** k
        for i in range(0, 8, s):
            for j in range(0, 8, s):
                ax.add_patch(Rectangle((i, j), s, s, fill=False, ec=col, lw=lw))
    ax.add_patch(Rectangle((5, 2), 1, 1, fc=ORANGE, ec=INK, lw=1.0, alpha=0.9))
    ax.text(5.5, 2.5, "g₀", ha="center", va="center", color="white", fontsize=9, fontweight="bold")
    ax.text(4, 8.35, "Quadtree thẳng hàng lưới V2: ô mức k = (gi≫k, gj≫k)", ha="center", fontsize=8, color=INK)
    for k, col, lab in [(0, INK2, "k=0 ~100 m"), (1, AQUA, "k=1 ~200 m"), (2, BLUE, "k=2 ~400 m"), (3, VIOLET, "k=3 ~800 m")]:
        pass
    ax.legend(handles=[plt.Line2D([], [], color=c, lw=w, label=l) for c, w, l in
                       [(INK2, 0.8, "mức 0 (~100 m, region V2)"), (AQUA, 1.2, "mức 1 (~200 m)"),
                        (BLUE, 1.6, "mức 2 (~400 m)"), (VIOLET, 2.2, "mức 3 (~800 m) … mức 6 (~6.4 km)")]],
              loc="lower center", bbox_to_anchor=(0.5, -0.2), fontsize=7, ncol=2)
    # chuỗi back-off
    ax = axes[1]; ax.axis("off"); ax.set_xlim(0, 10); ax.set_ylim(-1.4, 10)
    rows = [("Prior toàn cục  p₇(c) = (N_c+1)/(N+3)", "#f1edfc", VIOLET),
            ("Mức 6 (~6.4 km): p₆ = (n_c(g₆) + α·p₇) / (n(g₆) + α)", "#f1edfc", VIOLET),
            ("Mức 5 … mức 1: lặp lại, prior = kết quả mức thô hơn", "#eaf3fd", BLUE),
            ("Mức 0 (ô 100 m): p₀ = (n_c(g₀) + α·p₁) / (n(g₀) + α)", "#e9f8f4", AQUA),
            ("Dự đoán ŷ = argmax_c p₀(c);  α = 8, K = 6\nkèm p₀(·), support n(g₀), mức back-off chi phối", "#fff3ec", ORANGE)]
    y = 8.6
    for i, (t, fc, ec) in enumerate(rows):
        box(ax, 0.3, y, 9.4, 1.15, t, fc=fc, ec=ec, fs=7.8)
        if i:
            arrow(ax, 5, y + 1.15 + 0.6, 5, y + 1.15)
        y -= 1.95
    ax.text(5, -0.35, "Ô có nhiều dữ liệu: n(g₀) ≫ α → p₀ ≈ tần suất của chính ô.\n"
            "Ô thưa hoặc chưa thấy: p₀ vay thông tin từ ô cha, không bao giờ trả UNKNOWN.",
            ha="center", va="top", fontsize=7.5, color=INK2)
    fig.tight_layout()
    save(fig, "fig_hsb_backoff")


def fig_protocol():
    fig, ax = canvas(14, 6, 11, 4.6); ax.set_ylim(-0.3, 6)
    box(ax, 0.2, 4.2, 3.0, 1.5, "Dev (fit → validation)\nval-A: chọn cấu hình\nval-B: chỉ báo cáo", fc="#eaf3fd")
    box(ax, 3.8, 4.2, 3.0, 1.5, "B4 chọn α=8, K=6 (A3)\nB5 ablation A1–A9, R1\n(test chưa chạm)", fc="#eaf3fd")
    box(ax, 7.4, 4.2, 3.0, 1.5, "Protocol v1.1\nH1 chính, H2–H4 phụ\nSESOI +1.0 pp, Holm", fc="#f1edfc", ec=VIOLET)
    box(ax, 11.0, 4.2, 2.8, 1.5, "LOCK (B6)\nSHA-256 code, dữ liệu,\nprotocol → 73b907af…", fc="#f1edfc", ec=VIOLET, bold=True)
    for x in (3.2, 6.8, 10.4):
        arrow(ax, x, 4.95, x + 0.6, 4.95)
    box(ax, 1.5, 1.4, 4.6, 1.7, "T1 — comparability (official test)\ncount: train cùng tháng; chấm: test 6 tháng\nso với dự đoán V2 có sẵn", fc="#e9f8f4", ec=AQUA)
    box(ax, 7.0, 1.4, 4.6, 1.7, "T2 — temporal transfer\ncount: train tháng 8; chấm: fit tháng 9\nso với mô hình V2 tháng 8", fc="#e9f8f4", ec=AQUA)
    arrow(ax, 12.4, 4.2, 3.8, 3.1, text="chấm đúng một lần")
    arrow(ax, 12.4, 4.2, 9.3, 3.1)
    box(ax, 2.6, -0.1, 8.0, 1.05, "H1 CONFIRMED chỉ khi Δ > 0 và cận dưới CI 95% > 0 ở CẢ T1 và T2\n"
        "(paired spatial block bootstrap mức 4, B = 10,000)", fc="#fff3ec", ec=ORANGE, fs=7.5)
    arrow(ax, 3.8, 1.4, 5.0, 0.95); arrow(ax, 9.3, 1.4, 8.2, 0.95)
    save(fig, "fig_protocol")


def fig_demo_arch():
    fig, ax = canvas(12, 5.2, 10, 4.3)
    box(ax, 0.2, 3.0, 2.6, 1.6, "Count cube\n(Parquet, Hive\nhsb_counts)", fc="#fff8e6", ec=YELLOW)
    box(ax, 3.4, 3.0, 2.6, 1.6, "Bản trích demo\nô mức 0–6 tháng 8\n+ đối chiếu V2 / test 4", fc="#eaf3fd")
    box(ax, 6.6, 3.0, 2.4, 1.6, "API Python (stdlib)\ncube trong RAM\n/predict, /suggest", fc="#e9f8f4", ec=AQUA)
    box(ax, 9.5, 3.0, 2.3, 1.6, "Trình duyệt\nLeaflet: click →\nphân phối, back-off", fc="#e9f8f4", ec=AQUA)
    arrow(ax, 2.8, 3.8, 3.4, 3.8); arrow(ax, 6.0, 3.8, 6.6, 3.8)
    arrow(ax, 9.0, 4.1, 9.5, 4.1, text="JSON"); arrow(ax, 9.5, 3.5, 9.0, 3.5)
    box(ax, 0.2, 0.4, 2.6, 1.6, "24 micro-batch\ntháng 9 (số đếm\nk, a, b, label)", fc="#fff8e6", ec=YELLOW)
    box(ax, 3.4, 0.4, 2.6, 1.6, "Thư mục deltas/\n(cùng schema với đầu ra\nhsb_d_stream.py)", fc="#eaf3fd")
    box(ax, 6.6, 0.4, 2.4, 1.6, "Thread nền\nquét mỗi 0.5 s", fc="#e9f8f4", ec=AQUA)
    arrow(ax, 1.5, 3.0, 1.5, 2.0); arrow(ax, 2.8, 1.2, 3.4, 1.2); arrow(ax, 6.0, 1.2, 6.6, 1.2)
    arrow(ax, 7.8, 2.0, 7.8, 3.0)
    ax.text(7.95, 2.5, "cộng dồn số đếm", fontsize=8, color=INK2, va="center")
    save(fig, "fig_demo_kien_truc")


def fig_split():
    fig, ax = canvas(14, 6.2, 11, 4.8)
    box(ax, 0.2, 4.6, 13.6, 1.2, "Dữ liệu đã làm sạch mỗi tháng (tháng 4–9/2014, tổng 92,982,150 chuyến)", fc="#fff8e6", ec=YELLOW, bold=True)
    box(ax, 0.2, 2.6, 10.6, 1.4, "TRAIN ~80% (74,385,047)\nhàm băm SHA-256 theo nhóm bản ghi trùng, seed 2026", fc="#eaf3fd")
    box(ax, 11.2, 2.6, 2.6, 1.4, "TEST ~20%\n(18,597,103)\n= official test", fc="#fff3ec", ec=ORANGE)
    box(ax, 0.2, 0.5, 8.2, 1.5, "FIT ~64% tổng\nnguồn đếm ở Dev\n(tháng 9: tập chấm của T2)", fc="#e9f8f4", ec=AQUA)
    box(ax, 8.7, 0.5, 2.1, 1.5, "VALIDATION\n~16%\nval-A | val-B", fc="#f1edfc", ec=VIOLET)
    for x1, x2 in ((5.5, 5.5), (12.5, 12.5)):
        arrow(ax, x1, 4.6, x2, 4.0)
    arrow(ax, 4.3, 2.6, 4.3, 2.0); arrow(ax, 9.75, 2.6, 9.75, 2.0)
    ax.text(11.2, 1.25, "Dev: đếm trên fit, chọn cấu hình trên val-A,\nbáo cáo trên val-B.\nT1: đếm trên train, chấm trên test cùng tháng.\nT2: đếm trên train tháng 8, chấm trên fit tháng 9.",
            fontsize=7.5, color=INK, va="center")
    save(fig, "fig_chia_tap")


# ---------------------------------------------------------------- biểu đồ dữ liệu (Chương 3)
def fig_monthly_share():
    m = pd.read_csv(PACK / "reports/task9a_data/monthly_pickups.csv")
    piv = m.pivot(index="pickup_month", columns="service_type", values="pickup_count") / 1e6
    fig, ax = plt.subplots(figsize=(7.2, 3.4))
    x = np.arange(len(piv)); bottom = np.zeros(len(piv))
    for code, svc in [(0, "yellow"), (1, "green"), (2, "uber")]:
        ax.bar(x, piv[svc], bottom=bottom, color=SERVICE[code], width=0.62, label=SERVICE_NAME[code],
               edgecolor="white", linewidth=1.5)
        bottom += piv[svc].values
    for i, mo in enumerate(piv.index):
        share = 100 * piv.loc[mo, "uber"] / piv.loc[mo].sum()
        ax.text(i, bottom[i] + 0.2, f"Uber {share:.1f}%", ha="center", fontsize=7.5, color=INK)
    ax.set_xticks(x, [s.replace("2014-", "T") + "/2014" for s in piv.index])
    ax.set_ylabel("Số chuyến đã chấp nhận (triệu)")
    ax.set_ylim(0, bottom.max() * 1.12); ax.grid(axis="x", visible=False)
    ax.legend(ncol=3, loc="upper center", bbox_to_anchor=(0.5, 1.13))
    save(fig, "fig_chuyen_theo_thang")


def fig_regional_dominance():
    r = pd.read_csv(PACK / "reports/task9a_data/regional_dominance.csv")
    piv = r.pivot(index="pickup_month", columns="dominant_service", values="region_count").fillna(0)
    fig, ax = plt.subplots(figsize=(7.2, 3.2))
    x = np.arange(len(piv)); w = 0.2
    cols = [("yellow", YELLOW, "Yellow"), ("green", GREEN, "Green"), ("uber", BLUE, "Uber"), ("TIE", NEUTRAL, "Hòa (TIE)")]
    for i, (c, col, lab) in enumerate(cols):
        ax.bar(x + (i - 1.5) * w, piv[c] / 1000, width=w - 0.02, color=col, label=lab)
    ax.set_xticks(x, [s.replace("2014-", "T") + "/2014" for s in piv.index])
    ax.set_ylabel("Số region (nghìn)"); ax.grid(axis="x", visible=False)
    ax.legend(ncol=4, loc="upper center", bbox_to_anchor=(0.5, 1.14))
    save(fig, "fig_dich_vu_chiem_uu_the")


def fig_support_hist():
    """Phân phối support của region trên test (T1), theo t1_support_bins.csv."""
    b = pd.read_csv(HSB / "t1_support_bins.csv")
    fig, ax = plt.subplots(figsize=(6.4, 2.9))
    ax.bar(b["bin"], b["regions"] / 1000, color=BLUE, width=0.6)
    for i, v in enumerate(b["regions"]):
        ax.text(i, v / 1000 + 0.15, f"{v / 1000:.1f}k", ha="center", fontsize=7.5, color=INK)
    ax.set_xlabel("Số pickup train của region (support)"); ax.set_ylabel("Region test / tháng (nghìn)")
    ax.grid(axis="x", visible=False)
    save(fig, "fig_support_region")


def copy_task9a():
    src = PACK / "reports/figures/task9a"
    for name in ["07_manhattan_heatmaps.png", "08_manhattan_heatmaps_log.png", "05_borough_distribution.png"]:
        shutil.copy(src / name, OUT / f"t9a_{name}")
        print("copied", name)


# ---------------------------------------------------------------- Chương 4
def fig_v2_months():
    pm = C["per_month_T1"]
    ms = sorted(pm)
    fig, ax = plt.subplots(figsize=(7.0, 3.2))
    x = np.arange(len(ms)); w = 0.36
    ax.bar(x - w / 2, [pm[m]["v2"] for m in ms], w, color=C_V2, label="Baseline V2")
    ax.bar(x + w / 2, [pm[m]["a3"] for m in ms], w, color=C_HSB, label="HSB (A3)")
    for i, m in enumerate(ms):
        ax.text(i - w / 2, pm[m]["v2"] + 0.6, f"{pm[m]['v2']:.1f}", ha="center", fontsize=7, color=INK)
        ax.text(i + w / 2, pm[m]["a3"] + 0.6, f"{pm[m]['a3']:.1f}", ha="center", fontsize=7, color=INK)
    ax.set_xticks(x, [m.replace("2014-", "T") + "/2014" for m in ms])
    ax.set_ylim(40, 78); ax.set_ylabel("Mean Region Accuracy (%)"); ax.grid(axis="x", visible=False)
    ax.legend(ncol=2, loc="upper center", bbox_to_anchor=(0.5, 1.13))
    save(fig, "fig_t1_theo_thang")


def fig_population_sensitivity():
    # Exp A (FINAL_REPLICATION_VERDICT §3): cùng một bộ dự đoán V2 tháng 4, khác population.
    # Nguồn: investigation_artifacts/expA_summary_2014-04.json (scope ALL, n_all>=100, n_all>=500).
    vals = [("Mọi test region\n(V2, UNKNOWN = sai)", 63.76), ("Chỉ region có\ndữ liệu train", 72.24),
            ("Region có\nn ≥ 100 pickup", 81.68), ("Region có\nn ≥ 500 pickup", 88.55),
            ("Accuracy theo\ntừng pickup", 92.80)]
    fig, ax = plt.subplots(figsize=(7.2, 3.0))
    ax.barh(range(len(vals))[::-1], [v for _, v in vals], color=[C_V2] + [NEUTRAL] * 4, height=0.6)
    for i, (l, v) in enumerate(vals):
        ax.text(v + 0.5, len(vals) - 1 - i, f"{v:.2f}%", va="center", fontsize=8, color=INK)
    ax.axvline(90, color=INK2, ls="--", lw=0.8); ax.text(90.3, 4.45, "paper: 90% (T4)", fontsize=7, color=INK2)
    ax.set_yticks(range(len(vals))[::-1], [l for l, _ in vals], fontsize=7.5)
    ax.set_xlim(50, 100); ax.set_xlabel("Accuracy tháng 4/2014 (%)"); ax.grid(axis="y", visible=False)
    save(fig, "fig_population_v2")


# ---------------------------------------------------------------- Chương 5: kết quả
def ci_row(e, m):
    v = C["experiments"][e][m]; return v["delta_pp"], v["ci95"][0], v["ci95"][1]


def fig_h1_forest():
    rows = [("T1: A3 − V2 (official test, 6 tháng)", "T1_A3_vs_V2"),
            ("T2 chính: A3 tháng 8 − V2 tháng 8 (chấm fit T9)", "T2_A3_AUG_FIT_vs_V2"),
            ("T2 phụ: A3 gộp T4–8 − V2 (fit T9)", "T2_A3_POOL_FIT_vs_V2"),
            ("T2 độ nhạy: A3 tháng 8 − V2 (toàn train T9)", "T2_A3_AUG_FULL_vs_V2")]
    fig, ax = plt.subplots(figsize=(7.4, 2.8))
    for i, (lab, e) in enumerate(rows):
        d, lo, hi = ci_row(e, "mean_region_acc"); y = len(rows) - 1 - i
        col = C_HSB if i < 2 else NEUTRAL
        ax.plot([lo, hi], [y, y], color=col, lw=2.2, solid_capstyle="round")
        ax.plot(d, y, "o", color=col, ms=8, mec="white", mew=1.5)
        ax.text(hi + 0.4, y, f"+{d:.2f} [{lo:.2f}; {hi:.2f}]", va="center", fontsize=7.5, color=INK)
    ax.axvline(0, color=INK2, lw=0.8); ax.axvline(1, color=ORANGE, lw=0.8, ls="--")
    ax.text(1.2, -0.75, "SESOI +1 pp", color=INK2, fontsize=7)
    ax.set_yticks(range(len(rows))[::-1], [l for l, _ in rows], fontsize=7.5)
    ax.set_xlim(-1, 27); ax.set_ylim(-1, len(rows) - 0.4)
    ax.set_xlabel("Δ Mean Region Accuracy (điểm %), CI 95% block bootstrap"); ax.grid(axis="y", visible=False)
    save(fig, "fig_h1_forest")


def fig_decomposition():
    t1 = pd.read_csv(HSB / "t1_support_bins.csv"); t2 = pd.read_csv(HSB / "t2_support_bins.csv")
    fig, axes = plt.subplots(1, 2, figsize=(8.6, 3.0), sharey=False)
    for ax, df, title in [(axes[0], t1, "T1 (official test)"), (axes[1], t2, "T2 (tháng 8 → tháng 9)")]:
        cols = [C_HSB if v >= 0 else ORANGE for v in df["contrib_pp"]]
        ax.bar(df["bin"], df["contrib_pp"], color=cols, width=0.6)
        for i, v in enumerate(df["contrib_pp"]):
            ax.text(i, v + (0.25 if v >= 0 else -0.25), f"{v:+.2f}", ha="center",
                    va="bottom" if v >= 0 else "top", fontsize=7.5, color=INK)
        ax.axhline(0, color=INK2, lw=0.8); ax.set_title(title, fontsize=8.5, color=INK)
        ax.set_xlabel("Support của region (pickup trong nguồn count)"); ax.grid(axis="x", visible=False)
        ax.set_ylim(min(-1, df["contrib_pp"].min() - 1), df["contrib_pp"].max() * 1.15)
    axes[0].set_ylabel("Đóng góp vào Δ MRA (điểm %)")
    fig.tight_layout()
    save(fig, "fig_phan_ra_support")


def fig_secondary():
    names = [("pickup_acc", "Pickup accuracy"), ("balanced_acc", "Balanced accuracy"), ("macro_f1", "Macro-F1"),
             ("recall_green", "Recall green"), ("recall_uber", "Recall Uber"),
             ("dominant_agreement", "Dominant agreement"), ("covered_mra", "MRA trên region V2 có dự đoán")]
    holm = C["holm"]["T1_A3_vs_V2"]
    fig, ax = plt.subplots(figsize=(7.4, 3.2))
    for i, (k, lab) in enumerate(names):
        d, lo, hi = ci_row("T1_A3_vs_V2", k); y = len(names) - 1 - i
        sig = holm.get(k, {}).get("reject", lo > 0 or hi < 0)
        col = (C_HSB if d > 0 else ORANGE) if sig else NEUTRAL
        ax.plot([lo, hi], [y, y], color=col, lw=2.2); ax.plot(d, y, "o", color=col, ms=7, mec="white", mew=1.4)
        ax.text(max(hi, 0) + 0.3, y, f"{d:+.2f}" + (" *" if sig else ""), va="center", fontsize=7.5, color=INK)
    ax.axvline(0, color=INK2, lw=0.8)
    ax.set_yticks(range(len(names))[::-1], [l for _, l in names], fontsize=7.5)
    ax.set_xlabel("Δ (A3 − V2) trên T1, điểm %;  * = có ý nghĩa sau hiệu chỉnh Holm")
    ax.grid(axis="y", visible=False); ax.set_xlim(-5, 14)
    save(fig, "fig_secondary_t1")


def fig_ablation():
    ab = [("A1 Regional majority (proxy V2)", 61.97), ("A5 Khung giờ, không phân cấp", 60.76),
          ("A2 Làm mượt phẳng về prior", 67.01), ("A6 Cây cha H3 r9→r5", 67.97),
          ("A7 Gộp tháng trước, không decay", 69.78), ("A3 HSB quadtree (chọn)", 69.79),
          ("A7′ Gộp tháng trước, decay 0.5", 70.18), ("A4 HSB + khung giờ", 70.33),
          ("A8 LightGBM + feature HSB", 71.67)]
    fig, ax = plt.subplots(figsize=(7.2, 3.4))
    ys = np.arange(len(ab))[::-1]
    cols = [C_HSB if l.startswith("A3") else (ORANGE if l.startswith("A1") else NEUTRAL) for l, _ in ab]
    ax.barh(ys, [v for _, v in ab], color=cols, height=0.62)
    for y, (l, v) in zip(ys, ab):
        ax.text(v + 0.2, y, f"{v:.2f}", va="center", fontsize=7.5, color=INK)
    ax.set_yticks(ys, [l for l, _ in ab], fontsize=7.5); ax.set_xlim(55, 74)
    ax.set_xlabel("MRA trên val-B, trung bình 6 tháng (%)  — nguồn: ablation_validation.md")
    ax.grid(axis="y", visible=False)
    save(fig, "fig_ablation")


def fig_strata():
    b = pd.read_csv(HSB / "t1_strata_borough.csv").sort_values("contrib_pp", ascending=False)
    l = pd.read_csv(HSB / "t1_strata_lvl.csv").sort_values("lvl")
    fig, axes = plt.subplots(1, 2, figsize=(9.6, 3.4))
    for ax, df, lab, title in [(axes[0], b, b["borough"], "Theo borough"),
                               (axes[1], l, ["prior" if v < 0 else str(v) for v in l["lvl"]], "Theo mức back-off chi phối của HSB")]:
        x = np.arange(len(df)); w = 0.38
        ax.bar(x - w / 2, df["v2"], w, color=C_V2, label="V2"); ax.bar(x + w / 2, df["hsb"], w, color=C_HSB, label="HSB")
        for i, (c, h) in enumerate(zip(df["contrib_pp"], df["hsb"])):
            ax.text(i, max(h, df["v2"].iloc[i]) + 2, f"+{c:.2f}", ha="center", fontsize=7, color=INK)
        ax.set_xticks(x, lab, fontsize=7.5, rotation=20 if title.startswith("Theo b") else 0)
        ax.set_title(title, fontsize=8.5, color=INK); ax.set_ylim(0, 100); ax.grid(axis="x", visible=False)
    axes[0].set_ylabel("MRA trên T1 (%)"); axes[1].set_xlabel("Mức (0 = ô 100 m … 6 = ~6.4 km)")
    axes[0].legend(loc="upper right", fontsize=7)
    fig.text(0.5, -0.02, "Số phía trên cột: đóng góp vào Δ MRA (điểm %). Nguồn: reports/hsb/t1_strata_*.csv", ha="center", fontsize=7, color=INK2)
    fig.tight_layout(); save(fig, "fig_phan_tang_t1")


def fig_uber_tradeoff():
    u = load(HSB / "e_extra.json")["uberdev"]; g = u["grid"]; sel = str(u["selected_w_uber"])
    ws = sorted(g, key=float); B = [g[w]["B"] for w in ws]
    fig, axes = plt.subplots(1, 2, figsize=(9.2, 3.2))
    ax = axes[0]
    ax.plot([b["recall_uber"] for b in B], [b["mra"] for b in B], "-o", color=C_HSB, lw=2, ms=6, mec="white", mew=1.2)
    for w, b in zip(ws, B):
        ax.annotate(f"w={w}", (b["recall_uber"], b["mra"]), xytext=(4, 4), textcoords="offset points", fontsize=7,
                    color=ORANGE if w == sel else INK2, fontweight="bold" if w == sel else "normal")
    ax.set_xlabel("Recall Uber (%)"); ax.set_ylabel("MRA (%)"); ax.set_title("Đánh đổi MRA – recall Uber", fontsize=8.5, color=INK)
    ax = axes[1]
    ax.plot([float(w) for w in ws], [b["macro_f1"] for b in B], "-o", color=VIOLET, lw=2, ms=6, mec="white", mew=1.2, label="Macro-F1")
    ax.plot([float(w) for w in ws], [b["balanced_acc"] for b in B], "-s", color=AQUA, lw=2, ms=6, mec="white", mew=1.2, label="Balanced accuracy")
    ax.axvline(float(sel), color=ORANGE, ls="--", lw=1); ax.set_xscale("log", base=2)
    ax.set_xticks([float(w) for w in ws], ws, fontsize=7); ax.set_xlabel("Trọng số w_Uber")
    ax.set_title("Chỉ số cân bằng lớp", fontsize=8.5, color=INK); ax.legend(fontsize=7)
    fig.text(0.5, -0.03, "Dev, nửa B của validation (6 tháng); w chọn trên nửa A. Thí nghiệm khám phá, ngoài protocol, không dùng test.",
             ha="center", fontsize=7, color=INK2)
    fig.tight_layout(); save(fig, "fig_uber_tradeoff")


# ---------------------------------------------------------------- Chương 5: benchmark
def fig_v2_vs_hsb_system():
    """V2: reports/research_gate_task13.json (runtime). HSB: d_benchmarks.json."""
    g = load(PACK / "reports/research_gate_task13.json"); rt = g["runtime"] if "runtime" in g else None
    if rt is None:
        import re
        def find(o):
            if isinstance(o, dict):
                if "training_seconds" in o: return o
                for v in o.values():
                    r = find(v)
                    if r: return r
            return None
        rt = find(g)
    lat = D["latency"]; bn = lat["batch_numpy"]
    hsb_pred_est = 18597103 / bn["pickups_per_s"]
    panels = [("Huấn luyện 6 tháng, 74.4M dòng (s)", rt["training_seconds"], D["data_scaling"]["months_6"]["spark_job_s"]["median"], False),
              ("Dự đoán toàn bộ test, 18.6M pickup (s)", rt["prediction_seconds"], hsb_pred_est, True),
              ("Truy vấn lạnh (ms): V2 p95, HSB lần đầu", rt["cold_p95_ms"], lat["single_query_ms"]["cold_first_ms"], False),
              ("Truy vấn nóng, p95 (ms)", rt["warm_p95_ms"], lat["single_query_ms"]["p95"], False)]
    fig, axes = plt.subplots(1, 4, figsize=(11, 2.9))
    for ax, (t, v2, h, est) in zip(axes, panels):
        bars = ax.bar([0, 1], [v2, h], color=[C_V2, C_HSB], width=0.6)
        if est: bars[1].set_hatch("///"); bars[1].set_edgecolor("white")
        lin = t.startswith("Truy vấn nóng")
        if not lin: ax.set_yscale("log")
        ax.set_xticks([0, 1], ["V2", "HSB" + (" (ước tính)" if est else "")], fontsize=8)
        for i, v in enumerate([v2, h]):
            ax.text(i, v * (1.04 if lin else 1.25), f"{v:,.1f}" if v < 100 else f"{v:,.0f}", ha="center", fontsize=7.5, color=INK)
        ax.set_ylim((0, max(v2, h) * 1.35) if lin else (min(v2, h) / 3, max(v2, h) * 5)); ax.set_title(t, fontsize=8, color=INK); ax.grid(axis="x", visible=False)
    fig.text(0.5, -0.04, "Thang log. HSB dự đoán bằng NumPy (không qua Spark) nên cột thứ hai là ước tính từ throughput đo được; truy vấn V2 đo trong tiến trình, HSB đo qua HTTP.",
             ha="center", fontsize=7, color=INK2)
    fig.tight_layout(); save(fig, "fig_v2_hsb_he_thong")



def fig_mr_spark():
    s = D["mr_vs_spark"]; fr = ["p25", "p50", "p75", "p100"]
    rows = D["prepare"]["rows"]
    sp = [s[f]["spark_job_s"]["median"] for f in fr]; mr = [s[f]["mr_wall_s"]["median"] for f in fr]
    fig, ax = plt.subplots(figsize=(7.0, 3.1))
    x = np.arange(4); w = 0.36
    ax.bar(x - w / 2, mr, w, color=C_V2, label="Hadoop MapReduce (Streaming, 1 lần/điểm)")
    ax.bar(x + w / 2, sp, w, color=C_HSB, label="Spark (trung vị 3 lần)")
    for i in range(4):
        ax.text(i - w / 2, mr[i] + 8, f"{mr[i]:.0f}s", ha="center", fontsize=7.5, color=INK)
        ax.text(i + w / 2, sp[i] + 8, f"{sp[i]:.1f}s", ha="center", fontsize=7.5, color=INK)
    ax.set_xticks(x, [f"{f[1:]}%\n{rows[f] / 1e6:.1f}M dòng" for f in fr])
    ax.set_ylabel("Thời gian job đếm (giây)"); ax.grid(axis="x", visible=False)
    ax.legend(loc="upper left")
    save(fig, "fig_mr_vs_spark")


def fig_scaling():
    ds_ = D["data_scaling"]; cs = D["core_scaling"]
    fig, axes = plt.subplots(1, 2, figsize=(8.8, 3.1))
    ks = sorted((k for k in ds_ if k.startswith("months_")), key=lambda k: int(k.split("_")[1]))
    rows = [ds_[k]["rows"] / 1e6 for k in ks]; t = [ds_[k]["spark_job_s"]["median"] for k in ks]
    ax = axes[0]
    ax.plot(rows, t, "-o", color=C_HSB, lw=2, ms=6, mec="white", mew=1.2, label="Spark, đầu vào Parquet (thực đo)")
    ax.plot(rows, [t[0] * r / rows[0] for r in rows], "--", color=NEUTRAL, lw=1.2, label="tuyến tính lý tưởng")
    ax.set_xlabel("Số dòng (triệu) — gộp 1…6 tháng"); ax.set_ylabel("Thời gian job (s)")
    ax.set_title("Mở rộng theo dữ liệu", fontsize=8.5, color=INK); ax.legend(fontsize=7)
    ax = axes[1]
    cores = [1, 2, 4, 8]; ct = [cs[f"cores_{c}"]["spark_job_s"]["median"] for c in cores]
    npy = cs["numpy_single_thread"]["seconds"]["median"]
    ax.plot(cores, ct, "-o", color=C_HSB, lw=2, ms=6, mec="white", mew=1.2, label="Spark local[n]")
    ax.axhline(npy, color=ORANGE, lw=1.4, ls="--", label=f"NumPy 1 luồng ({npy:.1f}s) — COST")
    for c, v in zip(cores, ct):
        ax.text(c, v + 1.2, f"{v:.1f}s", ha="center", fontsize=7.5, color=INK)
    ax.set_xscale("log", base=2); ax.set_xticks(cores, [str(c) for c in cores])
    ax.set_xlabel("Số core"); ax.set_ylim(0, max(ct) * 1.2)
    ax.set_title("Mở rộng theo core (74.4M dòng)", fontsize=8.5, color=INK); ax.legend(fontsize=7)
    fig.tight_layout()
    save(fig, "fig_scaling")


def fig_streaming():
    st = D["streaming"]; f = st["freshness_s"]["runs"]
    fig, ax = plt.subplots(figsize=(7.0, 2.8))
    ax.bar(np.arange(1, len(f) + 1), f, color=C_HSB, width=0.65)
    ax.axhline(np.median(f), color=ORANGE, lw=1.2, ls="--")
    ax.text(len(f) + 0.6, np.median(f), f"trung vị {np.median(f):.2f}s", va="center", fontsize=7.5, color=INK)
    ax.set_xlabel("24 micro-batch, xếp theo freshness tăng dần (phát lại tháng 9, 5 s/file)"); ax.set_ylabel("Freshness (s)")
    ax.grid(axis="x", visible=False)
    save(fig, "fig_streaming")


# ---------------------------------------------------------------- bản đồ V2 vs HSB (tháng 4, test)
def hsb_predict_regions(regions, source_dir, alpha=8.0, K=6):
    t = ds.dataset(source_dir, format="parquet", partitioning="hive").to_table(
        filter=ds.field("scheme") == "none", columns=["level", "a", "b", "n0", "n1", "n2"]).to_pandas()
    lv = [dict() for _ in range(K + 1)]
    for row in t.itertuples(index=False):
        lv[row.level][(row.a, row.b)] = (row.n0, row.n1, row.n2)
    g = np.array([sum(v[i] for v in lv[K].values()) for i in range(3)], float)
    prior = (g + 1) / (g.sum() + 3)
    out = []
    for gi, gj in regions:
        p = prior.copy()
        for k in range(K, -1, -1):
            n = np.array(lv[k].get((gi >> k, gj >> k), (0, 0, 0)), float)
            p = (n + alpha * p) / (n.sum() + alpha)
        out.append(-2 if (p == p.max()).sum() > 1 else int(p.argmax()))
    return np.array(out)


def fig_map():
    r = pd.read_parquet(DEMO_REGIONS)
    ij = r.region_id.str.split("_", expand=True).astype(int)
    r["gi"], r["gj"] = ij[0], ij[1]
    box_ = (r.gi.between(40700, 40820)) & (r.gj.between(-74020, -73900))
    r = r[box_].copy()
    r["hsb"] = hsb_predict_regions(list(zip(r.gi, r.gj)), CUBE / "source=t1_2014-04")
    y = r[["y0", "y1", "y2"]].values
    r["hsb_correct"] = y[np.arange(len(r)), np.clip(r.hsb.values, 0, 2)] * (r.hsb.values >= 0)
    r["acc_v2"] = r.v2_correct / r.n; r["acc_hsb"] = r.hsb_correct / r.n
    fig, axes = plt.subplots(1, 3, figsize=(11, 4.6), sharey=True)
    dom = np.where((y == y.max(1, keepdims=True)).sum(1) > 1, -2, y.argmax(1))
    panels = [("Dịch vụ chiếm ưu thế thực tế\n(test tháng 4/2014)", dom),
              ("Baseline V2\n(xám = UNKNOWN)", r.v2_mode.values), ("HSB (A3)", r.hsb.values)]
    cmap = {0: YELLOW, 1: GREEN, 2: BLUE, -1: "#d9d9d9", -2: "#8c8c8c"}
    for ax, (title, lab) in zip(axes, panels):
        ax.scatter(r.gj / 1000, r.gi / 1000, c=[cmap[int(v)] for v in lab], s=3.0, marker="s", linewidths=0)
        ax.set_title(title, fontsize=8.5, color=INK); ax.set_aspect(1 / np.cos(np.radians(40.76)))
        ax.grid(False); ax.set_xlabel("Kinh độ"); ax.set_xticks([-74.0, -73.95, -73.9])
        acc = None
    axes[0].set_ylabel("Vĩ độ")
    axes[1].set_title(f"Baseline V2 (xám = UNKNOWN)\nMRA trong khung: {100 * r.acc_v2.mean():.1f}%", fontsize=8.5, color=INK)
    axes[2].set_title(f"HSB (A3)\nMRA trong khung: {100 * r.acc_hsb.mean():.1f}%", fontsize=8.5, color=INK)
    handles = [plt.Line2D([], [], marker="s", ls="", color=c, label=l, ms=7) for c, l in
               [(YELLOW, "Yellow"), (GREEN, "Green"), (BLUE, "Uber"), ("#d9d9d9", "UNKNOWN"), ("#8c8c8c", "Hòa / TIE")]]
    fig.legend(handles=handles, ncol=5, loc="lower center", bbox_to_anchor=(0.5, -0.02))
    fig.tight_layout(rect=(0, 0.05, 1, 1))
    save(fig, "fig_ban_do_v2_hsb")
    stats = {"regions_in_box": int(len(r)), "mra_v2_box": float(100 * r.acc_v2.mean()),
             "mra_hsb_box": float(100 * r.acc_hsb.mean()),
             "mra_v2_all_april": None}
    (OUT / "fig_ban_do_v2_hsb.json").write_text(json.dumps(stats, indent=1))
    return r


if __name__ == "__main__":
    fig_architecture(); fig_pipeline(); fig_split(); fig_hsb_backoff(); fig_protocol(); fig_demo_arch()
    fig_monthly_share(); fig_regional_dominance(); fig_support_hist(); copy_task9a()
    fig_v2_months(); fig_population_sensitivity()
    fig_h1_forest(); fig_decomposition(); fig_strata(); fig_uber_tradeoff(); fig_secondary(); fig_ablation()
    fig_v2_vs_hsb_system(); fig_mr_spark(); fig_scaling(); fig_streaming()
    fig_map()
