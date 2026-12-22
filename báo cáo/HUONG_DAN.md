# Hướng dẫn viết báo cáo bằng Quarto

**Công cụ:** Quarto, miễn phí, chạy trên máy, không phải dịch vụ web. Trang chủ: https://quarto.org

**Vì sao dùng Quarto:** bạn viết nội dung bằng Markdown. Quarto tự sinh ra:
- file Word theo mẫu `templates/reference.docx`;
- file PDF;
- file HTML để xem nhanh.

Mục lục, đánh số chương, hình, bảng, phương trình, tham chiếu chéo và danh mục tài liệu tham khảo đều được tạo tự động. **Không chỉnh định dạng bằng tay trong Word.**

## 1. Cài đặt (một lần)

- **macOS:** Quarto 1.11.9 đã được cài sẵn ở `~/Applications/quarto/`.
  - Để gõ lệnh `quarto` ở bất kỳ đâu, thêm dòng `export PATH="$HOME/Applications/quarto/bin:$PATH"` vào file `~/.zshrc`.
  - Hoặc cài bản `.pkg` từ https://quarto.org/docs/get-started/.
- **Máy khác:** tải bản cài từ https://quarto.org/docs/get-started/.
- **Trình soạn thảo (khuyên dùng):** VS Code cài extension "Quarto". Extension này có nút **Preview** để xem kết quả trực tiếp.
- **Không cần** cài Word, LaTeX hay Pandoc riêng: Quarto đã có sẵn Pandoc và Typst.

## 2. Cấu trúc thư mục

```
report/
├── _quarto.yml              # cấu hình chung: ngôn ngữ, đánh số, định dạng xuất (ít khi phải sửa)
├── bao_cao.qmd              # file chính: tiêu đề, tác giả, tóm tắt + danh sách chương
├── chapters/
│   ├── 01_gioi_thieu.qmd         # Chương 1
│   ├── 02_co_so_ly_thuyet.qmd    # Chương 2
│   ├── 03_du_lieu_kien_truc.qmd  # Chương 3
│   ├── 04_baseline_tai_lap.qmd   # Chương 4
│   ├── 05_hsb_thuc_nghiem.qmd    # Chương 5
│   ├── 06_ket_luan.qmd           # Chương 6
│   └── 99_phu_luc.qmd            # Phụ lục
├── references.bib           # tài liệu tham khảo (BibTeX)
├── csl/ieee.csl             # chuẩn trích dẫn IEEE (có thể đổi sang APA…)
├── figures/                 # hình (sinh bằng script — task E4)
├── templates/
│   ├── reference.docx            # MẪU ĐỊNH DẠNG Word
│   ├── make_reference_docx.py    # script tạo mẫu trên
│   └── pandoc_default_reference.docx
└── _output/                 # kết quả: bao_cao.docx / .pdf / .html (tự sinh, không sửa tay)
```

## 3. Xuất báo cáo

```bash
cd report
quarto render                 # ra cả Word + PDF + HTML trong _output/
quarto render --to docx       # chỉ Word (bản nộp chính)
quarto preview                # xem trực tiếp trên trình duyệt, tự cập nhật khi lưu file
```

Khi mở file `.docx` lần đầu, Word có thể hỏi có cập nhật các trường (fields) không. Chọn **Yes** để mục lục có số trang.

## 4. Cú pháp cần nhớ

| Việc | Viết trong `.qmd` | Kết quả |
|---|---|---|
| Chương / mục | `# Tên chương {#sec-ten}` · `## Tên mục {#sec-muc}` | Tự đánh số 1, 1.1 … |
| Tham chiếu mục | `xem @sec-muc` | "xem Mục 1.2" |
| Hình | `![Chú thích](../figures/a.png){#fig-a width=80%}` | "Hình 3.1: Chú thích" |
| Tham chiếu hình | `@fig-a` | "Hình 3.1" |
| Bảng | bảng Markdown, dòng dưới cùng `: Chú thích {#tbl-b}` | "Bảng 4.2: Chú thích" |
| Phương trình | `$$ ... $$ {#eq-c}` rồi viết `@eq-c` | "Phương trình (5.1)" |
| Trích dẫn | `[@sun2018bigdata]` hoặc `[@a; @b]` | "[1]", "[2], [3]" |
| Ghi chú cho người viết (không in ra) | `<!-- ... -->` | — |

Ví dụ có sẵn:
- Bảng và tham chiếu chéo: `chapters/01_gioi_thieu.qmd` (`@tbl-baseline-v2`).
- Phương trình: `chapters/05_hsb_thuc_nghiem.qmd` (`@eq-hsb`).
- Chèn hình: phần comment trong `chapters/04_baseline_tai_lap.qmd`.

## 5. Quy tắc khi viết (người và các AI)

1. **Không gõ tay số thứ tự** của hình, bảng hay mục ("Hình 3", "Bảng 2"…). Luôn dùng `@fig-…`, `@tbl-…`, `@sec-…`.
2. **Không chỉnh định dạng trong file Word xuất ra.** Mọi chỉnh sửa định dạng đều làm qua `templates/reference.docx` (xem mục 6), rồi render lại.
3. **Số liệu chỉ lấy từ artifact trên Drive** (`reports/…`) và ghi nguồn. **Hình chỉ sinh bằng script** vào `figures/`.
4. **Mỗi chương là một file riêng.** Nhờ vậy có thể chia việc giữa Claude, ChatGPT và Gemini (xem sheet `H_Phan bo AI` của file kế hoạch). Mỗi AI chỉ nhận và trả về đúng file chương của mình, ở dạng Markdown.
5. **Tài liệu tham khảo:**
   - Chỉ thêm vào `references.bib` những nguồn kiểm chứng được. Đầu file có danh sách nguồn **cần kiểm trước khi nộp**.
   - Lấy BibTeX chuẩn từ Google Scholar (nút "Cite" → BibTeX) hoặc https://doi.org.
6. **Placeholder** `[VIẾT: …]` và `[CHÈN: …]` đánh dấu chỗ chưa viết. Trước khi nộp phải không còn placeholder nào. Kiểm tra bằng lệnh `grep -rn "\[VIẾT\|\[CHÈN" chapters`.

## 6. Đổi định dạng Word (font, lề, cỡ chữ…)

**Mẫu hiện tại:**
- Khổ A4; lề trái 3 cm, phải 2 cm, trên và dưới 2.5 cm.
- Times New Roman 13, giãn dòng 1.5, căn đều hai bên, thụt đầu dòng 1 cm.
- Chương: 16pt, in đậm, căn giữa, mỗi chương sang trang mới. Mục: 14pt.
- Chú thích hình/bảng: 12pt in nghiêng. Số trang ở giữa chân trang.

**Cách đổi (chọn một):**
- **Sửa script:** sửa các giá trị trong `templates/make_reference_docx.py`, rồi chạy `python templates/make_reference_docx.py` (cần `pip install python-docx`).
- **Dùng mẫu của khoa:** mở mẫu trong Word, sửa các *Style* tên `Normal`, `Body Text`, `First Paragraph`, `Heading 1–3`, `Title`, `Table Caption`, `Image Caption`, `Bibliography`. Lưu thành `templates/reference.docx`.

Chuẩn trích dẫn: đổi dòng `csl:` trong `_quarto.yml`. Ví dụ dùng APA: tải `apa.csl` từ https://github.com/citation-style-language/styles.

## 7. Giới hạn đã biết

- **Bản PDF (Typst):**
  - Đánh số bảng/hình liên tục (Bảng 1, 2…) thay vì theo chương.
  - Chương không tự sang trang mới.
  - Bản nộp chính nên là **Word** (đầy đủ định dạng). PDF dùng để xem nhanh, hoặc xuất PDF từ Word.
- **Danh mục hình/bảng tự động** chưa có trong bản Word. Nếu khoa yêu cầu, có thể chèn trong Word bằng References → Insert Table of Figures. Đây là thao tác duy nhất làm trong Word, chỉ làm một lần trước khi nộp.

## Render bản nộp (cập nhật 14/12/2026)

Chạy `./render.sh` trong thư mục `report/`. Script sẽ render Word/PDF/HTML bằng Quarto, chèn trang bìa mẫu UIT vào file Word (`scripts/make_cover.py`, logo ở `templates/uit_logo.png`; sửa tên, MSSV, GVHD, mã môn trong biến `COVER`), rồi sinh lại slide (`scripts/make_slides.py`). Trang bìa chỉ có trong bản Word. Khi mở file Word lần đầu, chọn **Yes** để cập nhật mục lục và danh mục hình/bảng.
