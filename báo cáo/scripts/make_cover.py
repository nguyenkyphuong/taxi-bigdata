"""Chèn trang bìa (mẫu UIT) vào bao_cao.docx sau khi Quarto render.

Thay khối tiêu đề Quarto (Title/Subtitle/Author/Date) bằng trang bìa có viền khung, logo UIT,
tên đề tài, môn học, sinh viên, GVHD; trang bìa là một section riêng nên viền chỉ có ở trang 1.
Chạy: .venv/bin/python report/scripts/make_cover.py   (render.sh gọi tự động)
"""
import copy
from pathlib import Path

from docx import Document
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Cm, Pt, RGBColor

ROOT = Path(__file__).resolve().parents[1]
DOCX = ROOT / "_output/bao_cao.docx"
LOGO = ROOT / "templates/uit_logo.png"

COVER = {
    "school": ["ĐẠI HỌC QUỐC GIA THÀNH PHỐ HỒ CHÍ MINH", "TRƯỜNG ĐẠI HỌC CÔNG NGHỆ THÔNG TIN"],
    "kind": "BÁO CÁO ĐỒ ÁN",
    "title": ["PHÂN TÍCH DỮ LIỆU LỚN VÀ PHÂN LOẠI", "DỊCH VỤ ĐÓN KHÁCH TAXI/UBER TẠI NEW YORK",
              "TRÊN NỀN TẢNG HADOOP – SPARK"],
    "course": "CÔNG NGHỆ DỮ LIỆU LỚN – IE212.R12",
    "students": [("Nguyễn Kỳ Phương", "23521243")],
    "advisor": "TS. Hà Minh Tân",
    "place_date": "TP. HỒ CHÍ MINH, THÁNG 12 NĂM 2026",
}
FONT, NAVY, RED = "Times New Roman", RGBColor(0x1F, 0x2A, 0x7A), RGBColor(0xE0, 0x2B, 0x20)


def para_before(anchor, text="", size=13, bold=False, color=None, space_after=6, space_before=0):
    p = anchor.insert_paragraph_before()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    pf = p.paragraph_format; pf.space_after = Pt(space_after); pf.space_before = Pt(space_before)
    pf.first_line_indent = Cm(0); pf.left_indent = Cm(0)
    if text:
        r = p.add_run(text); r.font.name = FONT; r.font.size = Pt(size); r.bold = bold
        r._element.rPr.rFonts.set(qn("w:eastAsia"), FONT)
        if color is not None:
            r.font.color.rgb = color
    return p


def main():
    doc = Document(DOCX)
    body = doc.element.body
    # 1. Bỏ khối tiêu đề của Quarto
    for p in list(doc.paragraphs[:6]):
        if p.style.name in ("Title", "Subtitle", "Author", "Date"):
            p._element.getparent().remove(p._element)
    anchor = doc.paragraphs[0]  # "Tóm tắt nội dung"

    # 2. Nội dung bìa
    for line in COVER["school"]:
        para_before(anchor, line, 14, True, space_after=4)
    pl = para_before(anchor, space_before=18, space_after=18)
    pl.add_run().add_picture(str(LOGO), width=Cm(4.6))
    para_before(anchor, COVER["kind"], 16, True, space_before=6, space_after=8)
    for i, line in enumerate(COVER["title"]):
        para_before(anchor, line, 17, True, NAVY, space_after=2 if i < len(COVER["title"]) - 1 else 14)
    para_before(anchor, "MÔN HỌC:", 13, True, space_after=4)
    para_before(anchor, COVER["course"], 16, True, RED, space_after=26)
    para_before(anchor, "Sinh viên thực hiện:", 13, False, space_after=4)

    for name, mssv in COVER["students"]:
        para_before(anchor, f"{name}  –  MSSV: {mssv}", 14, True, space_after=2)

    para_before(anchor, f"Giảng viên hướng dẫn: {COVER['advisor']}", 13, True, space_before=26, space_after=34)
    last = para_before(anchor, COVER["place_date"], 13, True, space_after=0)

    # 3. Section break sau bìa: section riêng có viền trang, cùng khổ giấy/lề với phần còn lại
    sect_main = body.find(qn("w:sectPr"))
    sect = copy.deepcopy(sect_main)
    for tag in ("w:headerReference", "w:footerReference", "w:pgNumType"):
        for e in sect.findall(qn(tag)):
            sect.remove(e)
    typ = OxmlElement("w:type"); typ.set(qn("w:val"), "nextPage"); sect.insert(0, typ)
    borders = OxmlElement("w:pgBorders"); borders.set(qn("w:offsetFrom"), "page")
    for side in ("top", "left", "bottom", "right"):
        b = OxmlElement(f"w:{side}")
        b.set(qn("w:val"), "thinThickSmallGap"); b.set(qn("w:sz"), "24"); b.set(qn("w:space"), "24"); b.set(qn("w:color"), "1F2A7A")
        borders.append(b)
    pgmar = sect.find(qn("w:pgMar"))
    (pgmar.addnext if pgmar is not None else sect.append)(borders)
    va = OxmlElement("w:vAlign"); va.set(qn("w:val"), "center"); sect.append(va)
    ppr = last._element.get_or_add_pPr(); ppr.append(sect)

    # phần chính bắt đầu đánh số trang từ 1
    num = sect_main.find(qn("w:pgNumType"))
    if num is None:
        num = OxmlElement("w:pgNumType"); sect_main.append(num)
    num.set(qn("w:start"), "1")

    doc.core_properties.author = "Nguyễn Kỳ Phương"
    doc.save(DOCX)
    print("cover inserted ->", DOCX)


if __name__ == "__main__":
    main()
