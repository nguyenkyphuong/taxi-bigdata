"""Sinh slide bảo vệ và lời thoại quay video: 18 slide chính (cả bìa và cảm ơn) + slide dự phòng cho hỏi đáp.
Mạch: vấn đề → điểm nghẽn → HSB → bảng đếm → bằng chứng → kết luận. Thanh trên cùng cho biết đang ở đâu, lời thoại có câu dẫn sang slide sau,
ô St. George (40.643, −74.075) là ví dụ xuyên suốt từ slide 2 tới demo. Bìa, nền be, font Montserrat và slide cảm ơn theo bản chủ đồ án đã chỉnh.
Số liệu chỉ lấy từ artifact có SHA (c_results.json, d_benchmarks.json, task12/13 V2), cùng nguồn với báo cáo.
Trước khi chạy: so nop_bai/Slide_*.pptx với Drive, vì chủ đồ án có thể đã sửa tay trên Drive.
Chạy: .venv/bin/python report/scripts/make_slides.py  → report/_output/slides.pptx"""
import json
from pathlib import Path

from PIL import Image
from pptx import Presentation
from pptx.chart.data import CategoryChartData
from pptx.dml.color import RGBColor
from pptx.enum.chart import XL_CHART_TYPE, XL_LABEL_POSITION, XL_LEGEND_POSITION
from pptx.enum.shapes import MSO_CONNECTOR, MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.util import Inches, Pt

ROOT = Path(__file__).resolve().parents[2]
FIG = ROOT / "report/figures"
OUT = ROOT / "report/_output/slides.pptx"
C = json.loads((ROOT / "reports/hsb/c_results.json").read_text())
D = json.loads((ROOT / "reports/hsb/d_benchmarks.json").read_text())["sections"]
T1, T2 = (C["experiments"][k] for k in ("T1_A3_vs_V2", "T2_A3_AUG_FIT_vs_V2"))
M1, M2 = T1["mean_region_acc"], T2["mean_region_acc"]
TRAIN_HSB = D["data_scaling"]["months_6"]["spark_job_s"]["median"]
FRESH, COLD = D["streaming"]["freshness_s"]["median"], D["latency"]["single_query_ms"]["cold_first_ms"]
TRAIN_V2, COLD_V2 = 1718, 6257                     # reports/research_gate_task13.json (runtime, serving)
UNK_SHARE = 100 * C["decomposition_vs_v2"]["T1_A3"]["UNKNOWN"] / M1["delta_pp"]


def rgb(h):
    return RGBColor.from_string(h)


INK, INK2, WHITE = rgb("1F2F4A"), rgb("5F5F5F"), rgb("FFFFFF")
BLUE, ORANGE, GREEN, PALE, LINE = rgb("1F6FD0"), rgb("D9541E"), rgb("008A17"), rgb("FBF7F0"), rgb("D3C8B8")
NAVY, BG = rgb("1F497D"), rgb("F2E9DD")
FONT = "Montserrat"
W, H = 13.333, 7.5
prs = Presentation(); prs.slide_width, prs.slide_height = Inches(W), Inches(H)
BLANK = prs.slide_layouts[5]                       # "Title Only": tiêu đề là placeholder thật để có outline
clock = 0


def text(s, x, y, w, h, lines, size=18, color=INK, bold=False, align=PP_ALIGN.LEFT, anchor=MSO_ANCHOR.TOP):
    """lines: chuỗi hoặc danh sách; mỗi phần tử là chuỗi hoặc (chuỗi, size, color, bold)."""
    tf = s.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h)).text_frame
    tf.word_wrap = True; tf.vertical_anchor = anchor
    tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = 0
    for i, ln in enumerate(lines if isinstance(lines, list) else [lines]):
        t, sz, col, b = ln if isinstance(ln, tuple) else (ln, size, color, bold)
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.alignment = align; p.space_after = Pt(4)
        r = p.add_run(); r.text = t
        r.font.size, r.font.bold, r.font.name, r.font.color.rgb = Pt(sz), b, FONT, col
    return tf


def box(s, x, y, w, h, fill=PALE, line=None, shape=MSO_SHAPE.RECTANGLE, lw=1.5):
    b = s.shapes.add_shape(shape, Inches(x), Inches(y), Inches(w), Inches(h))
    b.shadow.inherit = False
    if fill is None: b.fill.background()
    else: b.fill.solid(); b.fill.fore_color.rgb = fill
    if line is None: b.line.fill.background()
    else: b.line.color.rgb = line; b.line.width = Pt(lw)
    return b


def card(s, x, y, w, h, big, small, color=BLUE, size=34, small_size=17):
    text(s, x + 0.25, y, w - 0.5, h, [(big, size, color, True), (small, small_size, INK, False)], anchor=MSO_ANCHOR.MIDDLE)


def picture(s, img, x, y, w, h):
    im = Image.open(FIG / img); r = im.width / im.height
    pw = min(w, h * r); ph = pw / r
    s.shapes.add_picture(str(FIG / img), Inches(x + (w - pw) / 2), Inches(y + (h - ph) / 2), Inches(pw), Inches(ph))


def new(title, size=30):
    s = prs.slides.add_slide(BLANK); t = s.shapes.title
    s.background.fill.solid(); s.background.fill.fore_color.rgb = BG
    t.left, t.top, t.width, t.height = (Inches(v) for v in (0.6, 0.5, 12.1, 0.75))
    tf = t.text_frame; tf.word_wrap = True; tf.vertical_anchor = MSO_ANCHOR.MIDDLE; tf.margin_left = 0
    p = tf.paragraphs[0]; p.alignment = PP_ALIGN.LEFT
    r = p.add_run(); r.text = title; r.font.size, r.font.bold, r.font.name, r.font.color.rgb = Pt(size), True, FONT, NAVY
    text(s, 12.2, 7.05, 0.55, 0.3, str(len(prs.slides)), size=12, color=INK2, align=PP_ALIGN.RIGHT)
    return s


PARTS = ["Vấn đề", "1. Điểm nghẽn", "2. HSB", "3. Bảng đếm", "Bằng chứng", "Kết luận"]


def flow(s, part, bridge=""):
    """Thanh tiến trình trên cùng và câu dẫn sang slide sau."""
    for i, name in enumerate(PARTS):
        x = 0.6 + i * 2.03
        box(s, x, 0.16, 1.95, 0.05, NAVY if i == part else LINE)
        text(s, x, 0.23, 1.95, 0.22, name, size=10, color=NAVY if i == part else INK2, bold=i == part)
    # bridge: chủ đồ án đã bỏ câu dẫn khỏi slide (16/12/2026); chỉ giữ ở đây để nhớ mạch, lời thoại đã có câu chuyển ý


def say(s, script, demo=0):
    """Ghi chú người nói: dòng đầu là mốc thời gian, sau đó là lời thoại. Khoảng 2.5 từ mỗi giây + 2 giây chuyển slide."""
    global clock
    words = sum(len(l.split()) for l in script.split("\n") if not l.startswith("["))
    seconds = max(demo, round(words / 2.5) + 2)
    a, clock = clock, clock + seconds
    f = lambda t: f"{t // 60}:{t % 60:02d}"
    s.notes_slide.notes_text_frame.text = f"[{f(a)}–{f(clock)} · {seconds} giây]\n{script}"


def table(s, x, y, widths, rows, row_h, size=14, head_size=14, colors=None):
    """Bảng kẻ ngang; hàng đầu là tiêu đề. colors: màu chữ theo cột (None = INK)."""
    for i, row in enumerate(rows):
        h = 0.45 if i == 0 else row_h
        cx = x
        if i: box(s, x, y, sum(widths), h - 0.08, PALE)
        for j, (cell, w) in enumerate(zip(row, widths)):
            col = NAVY if i == 0 else (colors[j] if colors and colors[j] else INK)
            text(s, cx + 0.12, y, w - 0.24, h - 0.08, cell, size=head_size if i == 0 else size, color=col,
                 bold=i == 0 or j == 0 or bool(colors and colors[j]), anchor=MSO_ANCHOR.MIDDLE)
            cx += w
        y += h


def backup(title, img, lines=(), notes=""):
    s = new(title, 26)
    bottom = 6.95 - 0.42 * len(lines)
    picture(s, img, 0.6, 1.35, 12.1, bottom - 1.5)
    if lines: text(s, 0.6, bottom, 11.4, 0.42 * len(lines), list(lines), size=17, color=INK2)
    s.notes_slide.notes_text_frame.text = notes or "Slide dự phòng, chỉ mở khi được hỏi."
    return s


# ================= SLIDE CHÍNH =================
# 1
s = new("Phân loại dịch vụ đón khách Taxi/Uber tại New York trên nền tảng Hadoop–Spark")
for x in list(s.shapes): x._element.getparent().remove(x._element)
s.shapes.add_picture(str(FIG / "hinh_bia_slide.jpg"), 0, 0, Inches(W), Inches(H))
say(s, "Em chào thầy và các bạn. Em là Nguyễn Kỳ Phương. Đồ án của em là phân loại dịch vụ đón khách taxi và Uber tại New York trên nền tảng Hadoop và Spark.")

# 2
s = new("Ở ô này, dịch vụ nào đón khách nhiều nhất?")
picture(s, "hinh_o_luoi.png", 0.6, 1.4, 6.6, 4.8)
text(s, 7.6, 1.5, 5.1, 1.2, [("Bài toán", 20, NAVY, True), ("Chia New York thành ô khoảng 100 m. Mỗi ô: taxi vàng, taxi xanh hay Uber?", 16, INK, False)])
text(s, 7.6, 3.0, 5.1, 1.2, [("Dữ liệu", 20, NAVY, True), ("92,982,150 chuyến, tháng 4 đến 9/2014, từ 129 file CSV (13.55 GB)", 16, INK, False)])
text(s, 7.8, 4.5, 4.7, 1.65, [("Ví dụ xuyên suốt: ô St. George", 18, ORANGE, True), ("Cạnh bến phà ở Staten Island. Tháng 8/2014 ô này chưa có chuyến nào.", 16, INK, False)], anchor=MSO_ANCHOR.MIDDLE)
flow(s, 0, "Bài báo gốc trả lời câu hỏi này thế nào?")
say(s, "Em bắt đầu bằng một câu hỏi đơn giản: đứng ở một điểm bất kỳ tại New York, dịch vụ nào đón khách nhiều nhất, taxi vàng, taxi xanh hay Uber? Để trả lời, thành phố được chia thành các ô khoảng một trăm mét, và em dùng gần chín mươi ba triệu chuyến trong sáu tháng của năm hai nghìn không trăm mười bốn. Trong suốt bài nói, em sẽ theo một ô cụ thể: ô St. George, cạnh bến phà ở Staten Island. Điểm đặc biệt là trong tháng tám, ô này chưa có chuyến nào. Vậy làm sao trả lời cho nó? Trước hết, hãy xem bài báo gốc làm thế nào.")

# 3
s = new("Bài báo gốc: mỗi ô một mô hình, nên có ô bị bỏ trống")
picture(s, "fig_support_region.png", 0.6, 1.4, 7.4, 4.4)
card(s, 8.3, 1.4, 4.4, 1.45, f"{M1['b']:.2f}%", "độ chính xác theo ô, bài báo do em chạy lại (V2)", ORANGE, size=30, small_size=14)
card(s, 8.3, 2.95, 4.4, 1.45, "13.35% số ô test", "chưa có chuyến nào để học", ORANGE, size=26, small_size=14)
card(s, 8.3, 4.5, 4.4, 1.45, "St. George: UNKNOWN", "nếu dùng mô hình học từ tháng 8", INK2, size=20, small_size=14)
text(s, 0.6, 6.05, 12.0, 0.7, "Độ chính xác theo ô (MRA): tính cho từng ô rồi lấy trung bình đều, ô bỏ trống tính là sai. Bài báo ghi 85% nhưng không nêu cách tính; em thử 77 cách mà không tái lập được.", size=14, color=INK2)
flow(s, 0, "Từ chỗ trống này, em làm ba việc.")
say(s, "Bài báo gốc huấn luyện cho mỗi ô một mô hình hồi quy logistic riêng. Em cài lại đúng cách đó trên toàn bộ dữ liệu, gọi là V2, và độ chính xác trung bình theo ô là năm mươi chín phẩy sáu phần trăm. Thầy nhìn cột đầu tiên trên biểu đồ: hơn mười ba phần trăm số ô trong tập test chưa có chuyến nào để học. Ô St. George cũng vậy nếu dùng mô hình học từ tháng tám. Không có dữ liệu thì không có mô hình, nên bài báo không trả lời được. Đồ án của em bắt đầu từ chính chỗ trống này.")

# 4
s = new("Đóng góp: ba việc nối tiếp nhau")
for i, (num, name, big, small, desc, col) in enumerate((
        ("1", "Tìm ra điểm nghẽn", "13.35%", "số ô test bị bỏ trống", "Lỗi không nằm ở mô hình yếu mà ở ô thiếu dữ liệu", ORANGE),
        ("2", "Đề xuất HSB", f"+{M1['delta_pp']:.2f} điểm", "độ chính xác theo ô", "Thiếu dữ liệu thì mượn từ ô lớn hơn, nên ô nào cũng có câu trả lời", BLUE),
        ("3", "Mô hình là bảng đếm", f"~{TRAIN_V2 / TRAIN_HSB:.0f} lần", "huấn luyện nhanh hơn", "Mượn thông tin chỉ cần đếm, nên Spark làm rất nhanh và cộng dồn được", BLUE))):
    x = 0.6 + i * 4.2
    box(s, x, 1.5, 3.7, 4.5, PALE)
    text(s, x + 0.2, 1.7, 3.4, 0.5, [(f"{num}. {name}", 18, NAVY, True)])
    text(s, x + 0.2, 2.45, 3.4, 1.3, [(big, 32, col, True), (small, 15, INK, False)])
    text(s, x + 0.2, 4.05, 3.3, 1.8, desc, size=16)
    if i < 2: text(s, x + 3.7, 3.4, 0.5, 0.6, "→", size=26, color=NAVY, bold=True, align=PP_ALIGN.CENTER)
text(s, 0.6, 6.2, 12.0, 0.6, "Bài toán, lưới 100 m và thước đo là của bài báo. Mốc so sánh là phương pháp của bài báo do em chạy lại trên cùng dữ liệu.", size=14, color=INK2)
flow(s, 0, "Bắt đầu từ việc thứ nhất: điểm nghẽn nằm ở đâu?")
say(s, "Đóng góp của em gồm ba việc, việc trước dẫn tới việc sau. Thứ nhất, em tìm ra điểm nghẽn: lỗi không nằm ở mô hình yếu, mà ở những ô thiếu dữ liệu. Vì thiếu dữ liệu, nên việc thứ hai là đề xuất HSB, để ô thiếu dữ liệu mượn thông tin từ ô lớn hơn bao quanh. Và vì mượn thông tin chỉ cần đếm, nên việc thứ ba là biến cả mô hình thành một bảng đếm trên Spark, huấn luyện nhanh hơn khoảng bảy mươi lần. Ba việc này cũng là ba phần tiếp theo của bài nói.")

# 5
s = new("Điểm nghẽn: thiếu dữ liệu, không phải mô hình yếu")
text(s, 0.6, 1.4, 7.4, 0.4, "Ở ô đã có dữ liệu: đổi mô hình, kết quả gần như đứng yên", size=17, color=NAVY, bold=True)
cd = CategoryChartData(); cd.categories = ["Nhãn đa số của ô", "kNN", "Gradient Boosting"]
cd.add_series("Độ chính xác theo ô", (69.33, 69.59, 68.49))          # Mục 4.5 của báo cáo: validation tháng 4
ch = s.shapes.add_chart(XL_CHART_TYPE.COLUMN_CLUSTERED, Inches(0.6), Inches(1.85), Inches(7.4), Inches(4.2), cd).chart
ch.font.size, ch.font.name = Pt(15), FONT
ch.has_legend = False; ch.has_title = False
ch.value_axis.minimum_scale, ch.value_axis.maximum_scale = 0, 85
ch.value_axis.visible = False; ch.value_axis.has_major_gridlines = False; ch.plots[0].gap_width = 70
se = ch.plots[0].series[0]; se.format.fill.solid(); se.format.fill.fore_color.rgb = rgb("9AA7B8")
dl = se.data_labels; dl.show_value = True; dl.number_format, dl.number_format_is_linked = '0.00"%"', False
dl.position = XL_LABEL_POSITION.OUTSIDE_END; dl.font.size, dl.font.bold = Pt(20), True
card(s, 8.3, 1.5, 4.4, 2.1, "88.26%", "là mức trần của mọi mô hình theo ô trong tháng 4, vì số ô còn lại không có dữ liệu", ORANGE, size=32, small_size=15)
card(s, 8.3, 3.9, 4.4, 2.1, "Trong ô 100 m", "tọa độ gần như không nói thêm gì về dịch vụ, nên mô hình phức tạp không giúp nhiều", INK, size=22, small_size=15)
text(s, 0.6, 6.2, 12, 0.5, "Validation tháng 4/2014, chỉ tính ô có dữ liệu. Ba mô hình đã thử, là bằng chứng gợi ý chứ chưa phải kết luận cho mọi mô hình.", size=14, color=INK2)
flow(s, 1, "Nếu thiếu dữ liệu, ô đó lấy thông tin ở đâu?")
say(s, "Phản ứng đầu tiên của nhiều người là thay bằng một mô hình mạnh hơn. Em đã thử trên tập validation tháng tư, ở những ô đã có dữ liệu. Chỉ đoán theo số đông của ô, dùng kNN, hay dùng Gradient Boosting, kết quả đều quanh sáu mươi chín phần trăm. Lý do là trong một ô một trăm mét, tọa độ gần như không nói thêm gì về dịch vụ. Trong khi đó, có một mức trần: trong tháng tư, khoảng mười hai phần trăm số ô test không có dữ liệu, nên mọi mô hình theo từng ô đều không thể vượt quá tám mươi tám phẩy ba phần trăm. Vậy ở ô có dữ liệu thì đổi mô hình không giúp được bao nhiêu, phần còn cải thiện được nằm ở ô thiếu dữ liệu. Câu hỏi đúng là: ô thiếu dữ liệu có thể lấy thông tin ở đâu?")

# 6
s = new("HSB: ô thiếu dữ liệu thì hỏi ô lớn hơn quanh nó")
for size_, col, lab in ((4.8, "EAF1FB", "~800 m"), (2.4, "BBD5F5", "~400 m"), (1.2, "6FA9EA", "~200 m")):
    box(s, 0.8, 1.6 + 4.8 - size_, size_, size_, rgb(col), WHITE)
    text(s, 0.8 + 0.12, 1.6 + 4.8 - size_ + 0.08, 1.4, 0.35, lab, size=14, bold=True)
box(s, 0.8, 5.8, 0.6, 0.6, ORANGE, WHITE)
text(s, 0.8, 6.48, 5.0, 0.4, "Cam: ô 100 m cần dự đoán. Có 7 mức, tới ~6.4 km.", size=14, color=INK2)
text(s, 6.3, 1.5, 6.4, 0.4, "Ô tự tin bao nhiêu vào chính nó? (α = 8)", size=18, bold=True)
for i, (n, own) in enumerate(((0, 0), (2, 20), (72, 90))):
    y = 2.05 + i * 0.72
    text(s, 6.3, y, 1.5, 0.5, f"{n} chuyến", size=17, anchor=MSO_ANCHOR.MIDDLE)
    if own: box(s, 7.9, y, 4.8 * own / 100, 0.5, ORANGE)
    if own < 100: box(s, 7.9 + 4.8 * own / 100, y, 4.8 * (1 - own / 100), 0.5, rgb("BBD5F5"))
    if own: text(s, 7.9, y, 4.8 * own / 100, 0.5, f"{own}%", size=16, color=INK, bold=True, align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE)
    if own < 90: text(s, 7.9 + 4.8 * own / 100, y, 4.8 * (1 - own / 100), 0.5, f"{100 - own}% từ ô cha", size=16, bold=True, align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE)
card(s, 6.3, 4.35, 6.4, 1.0, "Luôn có câu trả lời", "kèm xác suất và mức back-off", size=22, small_size=16)
card(s, 6.3, 5.5, 6.4, 1.2, "Huấn luyện = một phép đếm", "groupBy(mức, ô, nhãn).count() trên Spark", size=22, small_size=16)
flow(s, 2, "Thử ngay trên ô St. George.")
say(s, "Câu trả lời là lấy từ hàng xóm. Một con phố toàn taxi xanh thì phố bên cạnh nhiều khả năng cũng vậy. Đó là ý tưởng của phương pháp em đề xuất, Hierarchical Spatial Back-off, gọi tắt là HSB: ô nào thiếu dữ liệu thì hỏi ô lớn hơn bao quanh nó. Có bảy mức, từ một trăm mét đến hơn sáu ki lô mét. Mỗi ô tin vào chính nó bao nhiêu là tùy số chuyến nó có. Ô có hai chuyến chỉ tin chính nó hai mươi phần trăm, tám mươi phần trăm còn lại hỏi ô cha. Ô có bảy mươi hai chuyến thì tin chính nó chín mươi phần trăm. Còn ô không có chuyến nào thì hỏi hoàn toàn ô cha. Giờ em áp dụng vào ô St. George.")

# 7
s = new("St. George: từ không có chuyến nào tới một câu trả lời")
table(s, 0.6, 1.4, (2.6, 1.8, 3.6), [
    ("Vùng quanh ô", "Số chuyến", "Vàng / Xanh / Uber"),
    ("800 m", "19", "3 / 3 / 13"), ("400 m", "7", "1 / 1 / 5"), ("200 m", "5", "1 / 0 / 4"), ("100 m (chính ô)", "0", "chưa có"),
], 0.85, size=17, head_size=15, colors=(NAVY, None, None))
text(s, 0.6, 5.4, 8.0, 1.2, "Xác suất Uber được tính dần từ vùng lớn vào vùng nhỏ: 66.8% (800 m), 69.0% (400 m), 73.2% (200 m). Chính ô không có chuyến nào nên giữ nguyên 73.2%.", size=16)
box(s, 9.0, 1.4, 3.7, 2.3, PALE); box(s, 9.0, 3.95, 3.7, 2.45, PALE)
text(s, 9.2, 1.4, 3.3, 2.3, [("Bài báo", 18, NAVY, True), ("UNKNOWN", 26, INK2, True), ("không có mô hình", 15, INK, False)], anchor=MSO_ANCHOR.MIDDLE)
text(s, 9.2, 3.95, 3.3, 2.45, [("HSB", 18, NAVY, True), ("Uber 73.2%", 26, BLUE, True), ("chủ yếu dựa vào vùng 800 m", 15, INK, False)], anchor=MSO_ANCHOR.MIDDLE)
flow(s, 2, "Trong cách làm này, phần nào là của em?")
say(s, "Bản thân ô này không có chuyến nào. Nhưng vùng hai trăm mét quanh nó có năm chuyến, bốn là Uber. Vùng tám trăm mét có mười chín chuyến, mười ba là Uber. HSB đi từ vùng lớn vào vùng nhỏ, mỗi bước chỉnh lại xác suất theo số chuyến có được, và kết luận là Uber với bảy mươi ba phần trăm. Bài báo thì không có câu trả lời. Đây mới là dự đoán dựa trên hàng xóm, lát nữa trong phần demo, thầy sẽ thấy nó thay đổi thế nào khi ô này có dữ liệu thật. Trước đó, em xin nói rõ phần nào trong cách làm này là của em.")

# 8
s = new("Trong HSB")
table(s, 0.6, 1.35, (2.7, 3.7, 5.7), [
    ("Thành phần", "Đã có sẵn", "Phần làm tiếp"),
    ("Làm mượt", "Mô hình phân cấp Bayes (Gelman)", "Thay mô hình riêng mỗi ô bằng số đếm"),
    ("Back-off", "Katz 1987, Micci-Barreca 2001", "Đưa từ câu chữ sang bản đồ, 100 m → 6.4 km"),
    ("Quadtree", "Samet 1984", "Căn thẳng hàng với lưới của bài báo"),
    ("Đếm phân tán", "groupBy của Spark", "Đếm cả 7 mức trong một job, cộng dồn được"),
], 0.72, size=15, colors=(NAVY, None, BLUE))
text(s, 0.6, 4.95, 12, 0.4, "Mỗi phần đóng góp bao nhiêu? (độ chính xác theo ô, tập validation)", size=17, color=NAVY, bold=True)
for x, w, big, small, col in ((0.6, 3.2, "61.97%", "chỉ nhìn chính ô đó", INK2), (4.3, 3.6, "67.01%", "thêm làm mượt: +5.04", BLUE), (8.4, 4.2, "69.79%", "thêm phân cấp (HSB): +2.78", BLUE)):
    text(s, x, 5.45, w, 1.2, [(big, 30, col, True), (small, 15, INK, False)])
for x in (3.35, 7.45): text(s, x, 5.45, 0.7, 0.7, "→", size=28, color=INK2, bold=True)
flow(s, 2, "Cả bốn phần đều chỉ cần một thứ: số đếm.")
say(s, "Làm mượt, back-off và quadtree đều là kỹ thuật đã có, em trích nguồn trong báo cáo. Phần của em là đưa ý tưởng back-off từ xử lý ngôn ngữ sang bản đồ, căn cho khớp với lưới của bài báo để so sánh được từng ô, và gộp cả bảy mức vào một phép đếm. Em cũng đo xem mỗi phần đóng góp bao nhiêu. Nếu chỉ nhìn chính ô đó thì được sáu mươi hai phần trăm. Thêm làm mượt tăng năm điểm. Thêm phân cấp tăng gần ba điểm nữa. Điều thú vị là tất cả những bước này chỉ cần một thứ: số đếm. Và điều đó dẫn tới đóng góp thứ ba.")

# 9
s = new("Cả mô hình chỉ là một bảng đếm")
def node(x, y, w, h, head, sub, fill=PALE, col=NAVY):
    box(s, x, y, w, h, fill, LINE)
    text(s, x + 0.12, y, w - 0.24, h, [(head, 16, col, True), (sub, 13, WHITE if fill == NAVY else INK, False)], align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE)
def arrow(x, y, w=0.55):
    text(s, x, y, w, 0.5, "→", size=24, color=NAVY, bold=True, align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE)
text(s, 0.6, 1.4, 6, 0.4, "HSB", size=18, color=BLUE, bold=True)
node(0.6, 2.35, 2.4, 1.3, "74.4 triệu chuyến", "tập train, 6 tháng"); arrow(3.0, 2.75)
node(3.55, 2.35, 2.6, 1.3, "Spark đếm một lần", "theo mức, ô và dịch vụ"); arrow(6.15, 2.75)
node(6.7, 2.35, 2.3, 1.3, "Bảng đếm", "0.54 MB mỗi tháng", NAVY, WHITE)
for y, a, b_ in ((1.4, "Tra cứu", "cộng trừ nhân chia trên 7 ô"), (2.5, "Cập nhật", "chuyến mới thì cộng thêm"), (3.6, "Đánh giá", "cùng bảng, cùng kết quả")):
    arrow(9.0, y + 0.25); node(9.55, y, 3.15, 1.0, a, b_)
text(s, 0.6, 4.75, 6, 0.4, "Bài báo", size=18, color=ORANGE, bold=True)
node(0.6, 5.25, 2.4, 1.2, "74.4 triệu chuyến", "chia theo từng ô"); arrow(3.0, 5.6)
node(3.55, 5.25, 2.6, 1.2, "134,374 lần tối ưu", "mỗi ô một mô hình"); arrow(6.15, 5.6)
node(6.7, 5.25, 2.3, 1.2, "Kho mô hình", "~14.7 MB mỗi tháng"); arrow(9.0, 5.6)
node(9.55, 5.25, 3.15, 1.2, "Có dữ liệu mới", "phải huấn luyện lại")
flow(s, 3, "Bảng đếm này cần một hệ thống như thế nào?")
say(s, "Với HSB, Spark chỉ cần đếm một lần: mỗi ô, ở mỗi mức, có bao nhiêu chuyến của từng dịch vụ. Bảng đếm đó chính là mô hình. Muốn tra cứu thì đọc bảy ô rồi tính vài phép cộng và nhân. Có chuyến mới thì cộng thêm vào bảng. Còn cách của bài báo phải giải hơn một trăm ba mươi nghìn bài toán tối ưu, lưu thành một kho mô hình, và khi có dữ liệu mới thì huấn luyện lại. Nhờ chỉ còn một bảng, phần HSB trong hệ thống gọn hơn hẳn. Slide tiếp theo là kiến trúc chạy cả hai phương pháp.")

# 10
s = new("Kiến trúc chạy bảng đếm đó")
picture(s, "hinh_kien_truc.png", 0.6, 1.3, 5.0, 5.5)
for i, (a, b_) in enumerate((("Lưu bền: Google Drive", "Máy ảo Colab bị thu hồi sau mỗi phiên, nên dữ liệu gốc nằm ngoài cụm"),
        ("Hạ tầng: HDFS và YARN", "3 DataNode, 3 NodeManager; lưu trữ và cấp tài nguyên"),
        ("Xử lý: Spark, MapReduce, Hive", "Spark làm chính, MapReduce đối chiếu, Hive quản lý bảng"),
        ("Công việc: từ ETL tới streaming", "Chạy cả V2 và HSB; HSB chỉ cần một bảng đếm"))):
    y = 1.45 + i * 1.3
    text(s, 6.2, y, 0.6, 0.6, str(i + 1), size=30, color=BLUE, bold=True)
    text(s, 6.9, y, 5.8, 1.2, [(a, 20, NAVY, True), (b_, 15, INK, False)])
text(s, 6.2, 6.5, 5.9, 0.4, "8 vCPU, ~51 GiB RAM. Giả lập phân tán trên một máy ảo.", size=14, color=INK2)
flow(s, 3, "Vì sao là những thành phần này mà không phải cái khác?")
say(s, "Sơ đồ này đọc từ trên xuống theo bốn lớp. Trên cùng là Google Drive, nơi giữ dữ liệu gốc, vì máy ảo Colab bị thu hồi sau mỗi phiên. Lớp thứ hai là hạ tầng Hadoop: HDFS lưu trữ, YARN cấp tài nguyên. Lớp thứ ba là các công cụ xử lý: Spark làm phép đếm, MapReduce để đối chiếu, Hive quản lý bảng. Dưới cùng là các công việc của đồ án, gồm cả V2 và HSB. Cụm này em dựng từ lúc chạy lại bài báo, sau đó HSB dùng lại nguyên vẹn. Toàn bộ chạy trên một máy ảo, nên đây là giả lập phân tán, không phải nhiều máy thật.")

# 11
s = new("Vì sao chọn từng thành phần?")
table(s, 0.6, 1.35, (3.0, 4.5, 4.6), [
    ("Thành phần", "Để làm gì", "Nếu làm cách khác"),
    ("HDFS: 3 DataNode, 2 bản sao", "Mất một node vẫn đọc được và tự nhân bản lại (đã thử)", "Một node thì hỏng là dừng; ba bản sao trên cùng đĩa chỉ tốn chỗ"),
    ("YARN", "Spark và MapReduce dùng chung tài nguyên, so sánh được", "Spark Standalone không chạy được MapReduce"),
    ("Spark, 2 executor", "Một engine cho ETL, huấn luyện, đánh giá và streaming", "MapReduce cho cùng kết quả nhưng chậm hơn khoảng 8 lần*"),
    ("Hive metastore", "Các job gọi dữ liệu bằng tên bảng, chung schema", "Mỗi job tự nhớ đường dẫn và kiểu dữ liệu"),
    ("Bảng đếm HSB", "Huấn luyện, streaming và tra cứu dùng chung một bảng", "Cách của bài báo: lưu và nạp 134,374 mô hình"),
], 0.84, size=14, colors=(NAVY, None, None))
text(s, 0.6, 6.1, 11.4, 0.75, "* Bản MapReduce viết bằng Python qua Hadoop Streaming. Đổi lại, trên một máy thì HDFS và YARN có thêm chi phí: Spark cục bộ 8 core mất 14.6 s, qua YARN 4 core mất 24.6 s.", size=13, color=INK2)
flow(s, 3, "Hệ thống đã có. Nó có tốt hơn bài báo thật không?")
say(s, "Mỗi thành phần trả lời một yêu cầu. HDFS có ba DataNode và hai bản sao, để mất một node vẫn đọc được. Em đã thử tắt một node, và hệ thống tự nhân bản lại. YARN giúp Spark và MapReduce dùng chung tài nguyên, nên so sánh được với nhau, và hai bên cho kết quả trùng khớp. Spark là một engine dùng cho mọi bước, từ làm sạch tới streaming. Đổi lại, trên một máy thì HDFS và YARN có thêm chi phí, chạy Spark cục bộ còn nhanh hơn. Em chấp nhận điều đó để pipeline chuyển được sang cụm nhiều máy mà không phải viết lại. Vậy là đã có phương pháp và hệ thống. Câu hỏi còn lại là: nó có tốt hơn bài báo thật không?")

# 12
s = new("So sánh công bằng: cùng dữ liệu, cùng tập test")
picture(s, "hinh_quy_trinh.png", 0.6, 1.35, 8.2, 5.4)
card(s, 9.1, 1.45, 3.7, 1.6, "Cùng dữ liệu", "làm sạch một lần, chia train/test 80/20", INK, size=20, small_size=14)
card(s, 9.1, 3.2, 3.7, 1.6, "Khóa rồi mới chấm", "cấu hình và mã khóa bằng SHA-256, chấm 1 lần", INK, size=20, small_size=14)
card(s, 9.1, 4.95, 3.7, 1.6, "Hai bài kiểm tra", "cùng tháng, và học tháng 8 đoán tháng 9", INK, size=20, small_size=14)
flow(s, 4, "Kết quả thế nào?")
say(s, "Để so sánh công bằng, dữ liệu được làm sạch một lần bằng Spark, rồi mới tách thành hai nhánh: V2 của bài báo và HSB của em. Hai nhánh được chấm trên cùng tập test, cùng thước đo. Em chọn cấu hình trên tập validation, khóa toàn bộ cấu hình và mã nguồn bằng mã băm, rồi chỉ chấm một lần, để không chỉnh mô hình theo tập test. Có hai bài kiểm tra: một là trong cùng tháng, hai là học từ tháng tám để dự đoán tháng chín, giống tình huống thực tế hơn.")

# 13
s = new("Kết quả: HSB chính xác hơn, rõ nhất khi sang tháng mới")
cd = CategoryChartData(); cd.categories = ["Official test, 6 tháng", "Học tháng 8 → dự đoán tháng 9"]
cd.add_series("Phương pháp bài báo (V2)", (round(M1["b"], 2), round(M2["b"], 2)))
cd.add_series("HSB", (round(M1["a"], 2), round(M2["a"], 2)))
ch = s.shapes.add_chart(XL_CHART_TYPE.COLUMN_CLUSTERED, Inches(0.6), Inches(1.4), Inches(7.4), Inches(5.05), cd).chart
ch.font.size, ch.font.name = Pt(15), FONT
ch.has_legend = True; ch.legend.position = XL_LEGEND_POSITION.TOP; ch.legend.include_in_layout = False
ch.value_axis.minimum_scale, ch.value_axis.maximum_scale = 0, 80
ch.value_axis.visible = False; ch.value_axis.has_major_gridlines = False
ch.plots[0].gap_width, ch.plots[0].overlap = 60, -5
for se, col in zip(ch.plots[0].series, (ORANGE, BLUE)):
    se.format.fill.solid(); se.format.fill.fore_color.rgb = col
    dl = se.data_labels; dl.show_value = True; dl.number_format, dl.number_format_is_linked = '0.00"%"', False
    dl.position = XL_LABEL_POSITION.OUTSIDE_END; dl.font.size, dl.font.bold = Pt(20), True
for y, m, lab in ((1.5, M1, "Official test"), (3.3, M2, "Sang tháng 9")):
    card(s, 8.4, y, 4.3, 1.6, f"+{m['delta_pp']:.2f} điểm", f"{lab} · CI 95% [{m['ci95'][0]:.2f}; {m['ci95'][1]:.2f}]", small_size=15)
card(s, 8.4, 5.1, 4.3, 1.6, "Khóa rồi mới chấm", "protocol và mã khóa bằng SHA-256", INK, size=22, small_size=15)
text(s, 0.6, 6.55, 11, 0.3, "Thước đo: Mean Region Accuracy. CI: bootstrap theo khối không gian, B = 10,000. Đánh giá hồi cứu.", size=14, color=INK2)
flow(s, 4, "Mức tăng này có đến đúng từ điểm nghẽn đã chỉ ra không?")
say(s, "Ở bài kiểm tra thứ nhất, HSB đạt sáu mươi tám phẩy bốn phần trăm, cao hơn bài báo gần chín điểm. Ở bài kiểm tra thứ hai, khoảng cách lên tới mười tám điểm. Lý do là khi sang tháng mới, có rất nhiều ô giống như St. George: tháng tám chưa có chuyến nào, tháng chín mới có. Bài báo phải bỏ trống những ô đó, còn HSB vẫn trả lời được. Cả hai khoảng tin cậy đều nằm xa số không. Nhưng để chắc chắn mức tăng này đến từ đúng điểm nghẽn em đã chỉ ra, em tách nó ra thành từng phần.")

# 14
s = new("Mức tăng đến đúng từ điểm nghẽn, cái giá là Uber")
text(s, 0.6, 1.4, 8.2, 0.4, f"Đóng góp vào mức tăng {M1['delta_pp']:.2f} điểm MRA (official test)", size=18, bold=True)
dec = C["decomposition_vs_v2"]["T1_A3"]
cd = CategoryChartData(); cd.categories = ["Ô bài báo bỏ trống", "Ô bài báo có dự đoán"]
cd.add_series("Điểm MRA", (round(dec["UNKNOWN"], 2), round(dec["valid"], 2)))
ch = s.shapes.add_chart(XL_CHART_TYPE.COLUMN_CLUSTERED, Inches(0.6), Inches(1.9), Inches(8.2), Inches(4.8), cd).chart
ch.font.size, ch.font.name = Pt(17), FONT
ch.has_legend = False; ch.has_title = False
ch.value_axis.minimum_scale, ch.value_axis.maximum_scale = 0, 9
ch.value_axis.visible = False; ch.value_axis.has_major_gridlines = False
ch.plots[0].gap_width = 70
se = ch.plots[0].series[0]; se.format.fill.solid(); se.format.fill.fore_color.rgb = BLUE
dl = se.data_labels; dl.show_value = True; dl.number_format, dl.number_format_is_linked = '"+"0.00', False
dl.position = XL_LABEL_POSITION.OUTSIDE_END; dl.font.size, dl.font.bold = Pt(24), True
card(s, 9.2, 1.5, 3.6, 1.6, f"{UNK_SHARE:.1f}%", "mức tăng đến từ ô bài báo bỏ trống", small_size=16)
card(s, 9.2, 3.3, 3.6, 1.6, "≈ ngang nhau", "ở các ô đông khách", INK, size=26, small_size=16)
card(s, 9.2, 5.1, 3.6, 1.6, f"{T1['recall_uber']['delta_pp']:.2f} điểm".replace("-", "−"), f"recall Uber: {T1['recall_uber']['b']:.2f}% → {T1['recall_uber']['a']:.2f}%", ORANGE, small_size=16)
flow(s, 4, "Độ chính xác đã rõ. Còn tốc độ thì sao?")
say(s, "Hơn chín mươi phần trăm mức tăng đến từ những ô bài báo bỏ trống. Như vậy chẩn đoán ban đầu là đúng: sửa đúng chỗ nghẽn thì kết quả tăng. Ở những ô đông khách, hai bên gần như ngang nhau. Nhưng mượn thông tin từ hàng xóm cũng có cái giá. Uber thường là thiểu số, nên ở ô thưa, nó dễ bị lấn bởi dịch vụ phổ biến quanh đó, và tỷ lệ nhận ra đúng chuyến Uber giảm gần ba điểm. Em đã thử tăng trọng số cho Uber trên tập validation và tỷ lệ này tăng trở lại, nhưng chưa chấm trên test nên em chỉ coi là hướng khắc phục.")

# 15
s = new("Bảng đếm giúp nhanh hơn ở cả ba việc")
text(s, 4.6, 1.4, 3.6, 0.4, "Phương pháp bài báo (V2)", size=17, color=ORANGE, bold=True)
text(s, 8.9, 1.4, 3.8, 0.4, "HSB", size=17, color=BLUE, bold=True)
for i, (what, cond, a, b) in enumerate((
        ("Huấn luyện 6 tháng", "cùng cụm YARN, 74.4 triệu dòng", f"{TRAIN_V2:,} s", f"{TRAIN_HSB:.1f} s"),
        ("Truy vấn lạnh", "V2: p95 · HSB: lần đầu", f"{COLD_V2:,} ms", f"{COLD:.1f} ms"),
        ("Có dữ liệu mới", "Spark Structured Streaming, trung vị", "Huấn luyện lại", f"Cộng dồn, {FRESH:.2f} s"))):
    y = 1.9 + i * 1.4
    text(s, 0.85, y, 3.6, 1.25, [(what, 19, INK, True), (cond, 13, INK2, False)], anchor=MSO_ANCHOR.MIDDLE)
    text(s, 4.6, y, 4.0, 1.25, a, size=28, color=ORANGE, bold=True, anchor=MSO_ANCHOR.MIDDLE)
    text(s, 8.9, y, 3.8, 1.25, b, size=28, color=BLUE, bold=True, anchor=MSO_ANCHOR.MIDDLE)
text(s, 0.6, 6.2, 12.1, 0.7, "Cube cập nhật bằng streaming trùng checksum với cube tính lại từ đầu. Với 74 triệu dòng, NumPy một luồng (12.7 s) vẫn nhanh hơn Spark 8 core (14.6 s) trên một máy.", size=15, color=INK2)
flow(s, 4, "Cập nhật bằng phép cộng trông ra sao? Mời thầy xem demo.")
say(s, "Về tốc độ, đây là lúc bảng đếm phát huy tác dụng. Trên cùng cụm và cùng dữ liệu, huấn luyện giảm từ gần hai mươi chín phút xuống hai mươi lăm giây. Truy vấn lần đầu giảm từ hơn sáu giây xuống khoảng hai mili giây, vì không phải nạp mô hình của từng ô. Khi có dữ liệu mới, Spark Structured Streaming cộng thêm vào bảng trong khoảng hai giây, và kết quả trùng khớp với tính lại từ đầu. Bây giờ em xin quay lại ô St. George để xem việc cập nhật diễn ra thế nào.")

# 16
s = new("Demo: quay lại ô St. George")
picture(s, "demo_luong.jpg", 0.6, 1.35, 8.9, 4.7)
card(s, 9.8, 1.4, 3.0, 1.45, "UNKNOWN", "bài báo, trước và sau", INK2, size=22, small_size=14)
card(s, 9.8, 2.95, 3.0, 1.45, "0 → 15", "chuyến trong ô", INK, size=26, small_size=14)
card(s, 9.8, 4.5, 3.0, 1.45, "Uber → Green", "HSB: 73.2% → 90.2%", GREEN, size=20, small_size=14)
text(s, 0.6, 6.12, 11.4, 0.75, "Demo phát lại số đếm thật của tháng 9 (12,397,980 chuyến, chia ngẫu nhiên thành 24 batch); Spark Streaming được đo riêng trên YARN.", size=13, color=INK2)
flow(s, 4, "Ô từng bị bỏ trống giờ tự trả lời được.")
say(s, """[Chuyển sang trình duyệt. Bấm "Ô chưa có dữ liệu (Staten Island)", chọn lớp "Dự đoán Baseline V2"]
Trước hết là bản đồ dự đoán của bài báo ở khu Staten Island. Những ô màu xám đậm là ô bài báo không trả lời được, đúng là điểm nghẽn em nói lúc đầu.
[Chọn lớp "Dự đoán HSB"]
Cũng khu vực đó, đây là HSB. Các ô xám đã có màu, ô nào cũng có câu trả lời.
[Bấm "Ô mới phát sinh tháng 9"]
Và đây là ô St. George. Tháng tám chưa có chuyến nào, nên dòng của bài báo ghi UNKNOWN. HSB đoán Uber, bảy mươi ba phần trăm, đúng con số em vừa tính ở phần trước.
[Bấm "Chạy luồng"]
Bây giờ em cho dữ liệu tháng chín chảy vào. Đây là số liệu thật được phát lại theo từng lô, cùng định dạng với đầu ra của Spark. Nhãn vừa chuyển sang taxi xanh. Tức là khi có chuyến thật, HSB tự sửa lại dự đoán ban đầu. Máy chủ chỉ cộng số đếm, không huấn luyện lại. Mời thầy nhìn dòng mức back-off: nó giảm dần về không, nghĩa là ô đã đủ dữ liệu để tự trả lời, không cần hỏi hàng xóm nữa.
[Chờ tới Batch 24/24]
Đủ hai mươi bốn lô, hơn mười hai triệu chuyến: xác suất taxi xanh là chín mươi phần trăm. Còn dòng của bài báo vẫn là UNKNOWN, cho tới khi huấn luyện lại.
[Quay lại slide, sang slide 17]""", demo=115)

# 17
s = new("Kết luận")
for i, (a, b_, c_) in enumerate((("Tìm ra điểm nghẽn", "Thiếu dữ liệu, không phải thiếu mô hình", "13.35% số ô test"),
        ("Đề xuất HSB", "Nên mượn từ ô lớn hơn, ô nào cũng trả lời", f"{M1['b']:.2f}% → {M1['a']:.2f}%"),
        ("Mô hình là bảng đếm", "Nên đếm một lần, rồi chỉ cộng thêm", f"{TRAIN_V2:,} s → {TRAIN_HSB:.1f} s"))):
    y = 1.4 + i * 1.0
    text(s, 0.8, y, 3.8, 0.88, f"{i + 1}. {a}", size=18, color=NAVY, bold=True, anchor=MSO_ANCHOR.MIDDLE)
    text(s, 4.6, y, 4.6, 0.88, b_, size=15, anchor=MSO_ANCHOR.MIDDLE)
    text(s, 9.3, y, 3.4, 0.88, c_, size=18, color=BLUE if i else ORANGE, bold=True, anchor=MSO_ANCHOR.MIDDLE)
text(s, 0.6, 4.6, 5.8, 2.2, [("Hạn chế", 20, ORANGE, True), ("Cụm chạy trên một máy ảo", 16, INK, False),
     ("Nhận diện Uber còn yếu", 16, INK, False), ("Test đã được xem ở giai đoạn tái lập", 16, INK, False)])
text(s, 6.9, 4.6, 5.8, 2.2, [("Bước tiếp theo", 20, BLUE, True), ("Đo trên cụm nhiều máy", 16, INK, False),
     ("Đưa trọng số lớp Uber vào protocol mới", 16, INK, False), ("Kiểm chứng trên dữ liệu 2015 ở mức taxi zone", 16, INK, False)])
flow(s, 5)
say(s, "Em xin khép lại bằng câu hỏi quan trọng nhất: vậy đóng góp của em là gì? Một, em chỉ ra bài báo mất điểm vì thiếu dữ liệu ở nhiều ô, không phải vì mô hình yếu. Hai, từ đó em đề xuất HSB để ô thiếu dữ liệu mượn thông tin từ ô lớn hơn, đưa độ chính xác từ năm mươi chín phẩy sáu lên sáu mươi tám phẩy bốn phần trăm. Ba, vì HSB chỉ cần đếm, cả mô hình trở thành một bảng đếm trên Spark, huấn luyện trong hai mươi lăm giây và cập nhật bằng phép cộng. Đồ án còn ba hạn chế, và mỗi hạn chế có một bước tiếp theo: cụm mới chạy trên một máy ảo, nên cần đo trên nhiều máy. Uber còn yếu, nên cần đưa trọng số vào protocol mới. Và tập test đã được xem ở giai đoạn tái lập, nên cần kiểm chứng trên dữ liệu năm hai nghìn không trăm mười lăm.")

# 18
s = new("CẢM ƠN THẦY VÀ CÁC BẠN ĐÃ LẮNG NGHE", 35)
s.shapes.title.top = Inches(3.3)
say(s, "Em cảm ơn thầy và các bạn đã lắng nghe.")
assert len(prs.slides) == 18 and clock <= 960, clock
N_MAIN = 18

# ================= DỰ PHÒNG =================
B = [
    ("Bài báo đạt 85%, sao đồ án chỉ 59.64%?", backup("Con số 85% của bài báo không tái lập được", "fig_population_v2.png",
        ["Cận trên của mô hình theo ô = tỷ lệ ô có dữ liệu train: 88.26% (tháng 4) < 90% bài báo ghi",
         "77 cách tính đã thử, không cách nào khớp. Không khẳng định bài báo sai, chỉ là không đủ mô tả để tái lập"])),
    ("Test đã bị xem, kết quả có tin được không?", backup("Protocol khóa trước, chấm một lần", "fig_protocol.png",
        ["Cấu hình chọn trên validation; T1 và T2 cho kết quả cùng chiều. Vẫn là đánh giá hồi cứu"])),
    ("Uber kém hơn, có khắc phục được không?", backup("Tăng trọng số lớp Uber (thí nghiệm trên Dev)", "fig_uber_tradeoff.png",
        ["w = 1.5: recall Uber 6.70% → 10.14%, macro-F1 +1.54, MRA −0.33 điểm","Thí nghiệm khám phá, ngoài protocol, chưa chấm trên test"])),
    ("NumPy nhanh hơn Spark, vậy cần Spark làm gì?", backup("Khả năng mở rộng và chỉ số COST", "fig_scaling.png",
        ["NumPy 1 luồng 12.7 s, Spark 8 core 14.6 s: 74 triệu dòng sau khi rút gọn vẫn vừa RAM một máy",
         "Spark cần cho CSV gốc trên HDFS, dùng chung mã cho batch và streaming, và mở rộng ra nhiều máy"])),
    ("Spark có chạy trong demo không?", backup("Structured Streaming đo thật trên YARN", "fig_streaming.png",
        ["9,922,015 chuyến, 24 file: độ tươi trung vị 2.13 s, p95 4.54 s; cube cuối trùng checksum với batch",
         "Demo chỉ phát lại batch có cùng schema để chạy được trên laptop"])),
    ("Kiến trúc demo", backup("Kiến trúc demo", "fig_demo_kien_truc.png")),
    ("Công thức HSB", backup("Công thức HSB đầy đủ", "fig_hsb_backoff.png")),
    ("Kết quả từng tháng", backup("HSB tốt hơn V2 ở cả 6 tháng", "fig_t1_theo_thang.png")),
    ("Khoảng tin cậy của mọi phép so sánh", backup("Khoảng tin cậy của T1, T2 và các biến thể", "fig_h1_forest.png")),
    ("Phân tầng theo borough, mức back-off", backup("Phân tầng theo borough và mức back-off", "fig_phan_tang_t1.png",
        ["4.82 trong 8.77 điểm đến từ ô ngoài 5 borough; ở Manhattan hai bên gần ngang nhau (81.9% và 82.5%)"])),
    ("Các chỉ số phụ", backup("Các chỉ số phụ: HSB kém hơn ở lớp thiểu số", "fig_secondary_t1.png",
        ["Macro-F1 −1.60, recall Uber −2.83, balanced accuracy −0.70 điểm (có ý nghĩa sau hiệu chỉnh Holm)"])),
    ("Ablation, LightGBM", backup("Ablation trên Dev", "fig_ablation.png",
        ["Làm mượt +5.04, phân cấp thêm +2.78; khung giờ +0.6; LightGBM dùng feature HSB +1.8"])),
    ("MapReduce so với Spark", backup("MapReduce và Spark trên cùng job đếm", "fig_mr_vs_spark.png",
        ["Cả spark-submit: Spark 67 s, MapReduce 540 s (~8×). Cột Spark trong hình chỉ tính phần job",
         "MapReduce ở đây là Hadoop Streaming bằng Python, không đại diện cho bản viết bằng Java"])),
    ("Bản đồ V2 và HSB", backup("Dự đoán trên bản đồ, test tháng 4", "fig_ban_do_v2_hsb.png")),
    ("Cách chia dữ liệu", backup("Các tầng chia dữ liệu", "fig_chia_tap.png")),
]
prs.save(OUT)
print("wrote", OUT, len(prs.slides), f"slides; bài nói {clock // 60}:{clock % 60:02d}")
for sl in list(prs.slides)[:N_MAIN]:
    body = [l for l in sl.notes_slide.notes_text_frame.text.split("\n")[1:] if not l.startswith("[")]
    print(len(" ".join(body).split()), "từ |", sl.notes_slide.notes_text_frame.text.split("\n")[0], "|", sl.shapes.title.text if sl.shapes.title else "Bìa")
