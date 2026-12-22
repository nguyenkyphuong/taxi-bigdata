# Tạo templates/reference.docx: mẫu định dạng cho mọi bản xuất Word của Quarto.
# Chạy lại khi muốn đổi định dạng (cần python-docx):  python templates/make_reference_docx.py
# Nếu khoa có file mẫu Word riêng: đổi tên các style trong file đó cho trùng tên style bên dưới
# (Normal, Body Text, First Paragraph, Heading 1–3, Title, Caption, Image Caption, Table Caption…)
# rồi đặt thành templates/reference.docx.
from pathlib import Path
from docx import Document
from docx.enum.section import WD_ORIENT
from docx.enum.text import WD_ALIGN_PARAGRAPH, WD_LINE_SPACING
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Cm, Pt, RGBColor

HERE = Path(__file__).parent
SRC = HERE / "pandoc_default_reference.docx"   # sinh bằng: quarto pandoc -o … --print-default-data-file reference.docx
OUT = HERE / "reference.docx"

FONT, SIZE = "Times New Roman", 13
doc = Document(SRC)

def set_font(style, size=SIZE, bold=None, italic=None, color=RGBColor(0, 0, 0)):
    f = style.font; f.name = FONT; f.size = Pt(size); f.color.rgb = color
    if bold is not None: f.bold = bold
    if italic is not None: f.italic = italic
    rpr = style.element.get_or_add_rPr()                     # đảm bảo font cho cả ký tự tiếng Việt / East Asian
    rfonts = rpr.find(qn("w:rFonts"))
    if rfonts is None: rfonts = OxmlElement("w:rFonts"); rpr.append(rfonts)
    for a in ("w:ascii", "w:hAnsi", "w:cs", "w:eastAsia"): rfonts.set(qn(a), FONT)
    for a in ("w:asciiTheme", "w:hAnsiTheme", "w:cstheme", "w:eastAsiaTheme"):
        if rfonts.get(qn(a)) is not None: del rfonts.attrib[qn(a)]

def para(style, align=None, before=0, after=6, line=1.5, indent_first=None, keep_next=False, page_break=False):
    p = style.paragraph_format
    p.space_before = Pt(before); p.space_after = Pt(after)
    p.line_spacing_rule = WD_LINE_SPACING.MULTIPLE; p.line_spacing = line
    if align is not None: p.alignment = align
    if indent_first is not None: p.first_line_indent = indent_first
    p.keep_with_next = keep_next; p.page_break_before = page_break

S = doc.styles
for name in ("Normal", "Body Text", "First Paragraph", "Compact", "Block Text"):
    if name in [s.name for s in S]:
        set_font(S[name]); para(S[name], WD_ALIGN_PARAGRAPH.JUSTIFY, after=6, line=1.5,
                                indent_first=Cm(1.0) if name in ("Body Text", "First Paragraph") else None)
para(S["Compact"], WD_ALIGN_PARAGRAPH.LEFT, after=0, line=1.3)

heads = {"Title": (18, True, WD_ALIGN_PARAGRAPH.CENTER, 0, 12, False),
         "Subtitle": (14, False, WD_ALIGN_PARAGRAPH.CENTER, 0, 12, False),
         "Heading 1": (16, True, WD_ALIGN_PARAGRAPH.CENTER, 0, 18, True),    # mỗi chương sang trang mới
         "Heading 2": (14, True, WD_ALIGN_PARAGRAPH.LEFT, 12, 6, False),
         "Heading 3": (13, True, WD_ALIGN_PARAGRAPH.LEFT, 6, 6, False),
         "Heading 4": (13, False, WD_ALIGN_PARAGRAPH.LEFT, 6, 6, False)}
for name, (size, bold, align, before, after, pb) in heads.items():
    if name in [s.name for s in S]:
        set_font(S[name], size, bold=bold, italic=(name == "Heading 4"))
        para(S[name], align, before, after, 1.3, Cm(0), keep_next=True, page_break=pb)

for name in ("Caption", "Image Caption", "Table Caption"):
    if name in [s.name for s in S]:
        set_font(S[name], 12, bold=False, italic=True); para(S[name], WD_ALIGN_PARAGRAPH.CENTER, 3, 9, 1.2, Cm(0))
for name in ("Bibliography",):
    if name in [s.name for s in S]:
        set_font(S[name], 12); para(S[name], WD_ALIGN_PARAGRAPH.LEFT, 0, 4, 1.2, Cm(0))
for name in ("Source Code", "Verbatim Char"):
    if name in [s.name for s in S]:
        S[name].font.size = Pt(10)
if "TOC Heading" in [s.name for s in S]:
    set_font(S["TOC Heading"], 16, bold=True); para(S["TOC Heading"], WD_ALIGN_PARAGRAPH.CENTER, 0, 12, 1.3, Cm(0))
for lvl in (1, 2, 3):
    n = f"toc {lvl}"
    try: st = S[n]
    except KeyError: st = S.add_style(n, 1)
    set_font(st, 13, bold=(lvl == 1)); para(st, WD_ALIGN_PARAGRAPH.LEFT, 0, 2, 1.3, Cm(0)); st.paragraph_format.left_indent = Cm(0.6 * (lvl - 1))

for sec in doc.sections:  # A4, lề: trái 3 cm, phải 2 cm, trên/dưới 2.5 cm
    sec.orientation = WD_ORIENT.PORTRAIT; sec.page_width, sec.page_height = Cm(21.0), Cm(29.7)
    sec.left_margin, sec.right_margin, sec.top_margin, sec.bottom_margin = Cm(2.0), Cm(2.0), Cm(2.5), Cm(2.5)
    sec.footer_distance = Cm(1.2)
    fp = sec.footer.paragraphs[0] if sec.footer.paragraphs else sec.footer.add_paragraph()
    fp.alignment = WD_ALIGN_PARAGRAPH.CENTER
    for r in list(fp.runs): r._r.getparent().remove(r._r)
    run = fp.add_run()                                       # số trang tự động (field PAGE)
    for tag, attr in (("w:fldChar", {"w:fldCharType": "begin"}), ("w:instrText", None), ("w:fldChar", {"w:fldCharType": "end"})):
        el = OxmlElement(tag)
        if attr: [el.set(qn(k), v) for k, v in attr.items()]
        else: el.set(qn("xml:space"), "preserve"); el.text = "PAGE"
        run._r.append(el)
    run.font.name = FONT; run.font.size = Pt(12)

doc.save(OUT)
print("saved", OUT)
