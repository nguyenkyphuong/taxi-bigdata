// ===== Trang bìa (mẫu UIT) + Lời mở đầu — vẽ TRƯỚC show-rule article() nên nằm trước Mục lục =====
// Partial này thay typst-show.typ mặc định của Quarto (khai báo ở _quarto.yml: template-partials).
#set text(font: ("Times New Roman",), lang: "vi")
#page(numbering: none, margin: (x: 2cm, y: 2cm))[
  #rect(width: 100%, height: 100%, stroke: 2.5pt + rgb("#1F2A7A"), inset: 6pt)[
  #rect(width: 100%, height: 100%, stroke: 0.8pt + rgb("#1F2A7A"), inset: 1.2cm)[
    #set align(center)
    #set par(justify: false, leading: 0.6em)
    #text(size: 14pt, weight: "bold")[ĐẠI HỌC QUỐC GIA THÀNH PHỐ HỒ CHÍ MINH \ TRƯỜNG ĐẠI HỌC CÔNG NGHỆ THÔNG TIN]
    #v(1.2cm)
    #image("templates/uit_logo.png", width: 4.6cm)
    #v(1.4cm)
    #text(size: 16pt, weight: "bold")[BÁO CÁO ĐỒ ÁN]
    #v(0.5cm)
    #text(size: 16pt, weight: "bold", fill: rgb("#1F2A7A"))[PHÂN TÍCH DỮ LIỆU LỚN VÀ PHÂN LOẠI \ DỊCH VỤ ĐÓN KHÁCH TAXI/UBER \ TẠI NEW YORK TRÊN NỀN TẢNG HADOOP – SPARK]
    #v(1.2cm)
    #text(size: 13pt, weight: "bold")[MÔN HỌC:]
    #v(0.1cm)
    #text(size: 16pt, weight: "bold", fill: rgb("#E02B20"))[CÔNG NGHỆ DỮ LIỆU LỚN – IE212.R12]
    #v(1.2cm)
    #text(size: 13pt)[Sinh viên thực hiện:]
    #v(0.1cm)
    #text(size: 14pt, weight: "bold")[Nguyễn Kỳ Phương – MSSV: 23521243]
    #v(1.2cm)
    #text(size: 13pt, weight: "bold")[Giảng viên hướng dẫn: TS. Hà Minh Tân]
    #v(1.3cm)
    #text(size: 13pt, weight: "bold")[TP. HỒ CHÍ MINH, THÁNG 12 NĂM 2026]
  ]]
]
$if(abstract)$
#page(numbering: none, margin: (x: 2cm, y: 2.5cm))[
  #set text(size: $if(fontsize)$$fontsize$$else$11pt$endif$)
  #set par(justify: true, leading: 0.65em, first-line-indent: 0pt)
  #align(center, text(size: 16pt, weight: "bold")[LỜI MỞ ĐẦU])
  #v(0.8cm)
  $abstract$
]
$endif$
#counter(page).update(1)

#show: doc => article(
$if(lang)$
  lang: "$lang$",
$endif$
$if(region)$
  region: "$region$",
$endif$
$if(mainfont)$
  font: ("$mainfont$",),
$elseif(brand.typography.base.family)$
  font: $brand.typography.base.family$,
$endif$
$if(fontsize)$
  fontsize: $fontsize$,
$elseif(brand.typography.base.size)$
  fontsize: $brand.typography.base.size$,
$endif$
$if(title)$
$if(brand.typography.headings.family)$
  heading-family: $brand.typography.headings.family$,
$elseif(mainfont)$
  heading-family: ("$mainfont$",),
$endif$
$if(brand.typography.headings.weight)$
  heading-weight: $brand.typography.headings.weight$,
$endif$
$if(brand.typography.headings.style)$
  heading-style: "$brand.typography.headings.style$",
$endif$
$if(brand.typography.headings.color)$
  heading-color: $brand.typography.headings.color$,
$endif$
$if(brand.typography.headings.line-height)$
  heading-line-height: $brand.typography.headings.line-height$,
$endif$
$endif$
$if(section-numbering)$
  sectionnumbering: "$section-numbering$",
$endif$
$if(mathfont)$
  mathfont: ($for(mathfont)$"$mathfont$",$endfor$),
$endif$
$if(codefont)$
  codefont: ($for(codefont)$"$codefont$",$endfor$),
$elseif(brand.typography.monospace.family)$
  codefont: $brand.typography.monospace.family$,
$endif$
$if(linestretch)$
  linestretch: $linestretch$,
$endif$
$if(thanks)$
  thanks: [$thanks$],
$endif$
$if(linkcolor)$
  linkcolor: [$linkcolor$],
$endif$
$if(citecolor)$
  citecolor: [$citecolor$],
$endif$
$if(filecolor)$
  filecolor: [$filecolor$],
$endif$
$if(keywords)$
  keywords: ($for(keywords)$"$keywords$",$endfor$),
$endif$
$if(toc)$
  toc: $toc$,
$endif$
$if(toc-title)$
  toc_title: [$toc-title$],
$endif$
$if(toc-indent)$
  toc_indent: $toc-indent$,
$endif$
  toc_depth: $toc-depth$,
$if(lof)$
  lof: true,
  lof-title: [$if(crossref.lof-title)$$crossref.lof-title$$else$$quarto.language.crossref-lof-title$$endif$],
$endif$
$if(lot)$
  lot: true,
  lot-title: [$if(crossref.lot-title)$$crossref.lot-title$$else$$quarto.language.crossref-lot-title$$endif$],
$endif$
  doc,
)
