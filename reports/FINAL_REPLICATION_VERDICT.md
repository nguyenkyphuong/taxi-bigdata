# FINAL REPLICATION VERDICT — Sun et al. (2018) và Baseline V2

**Ngày:** 2026-12-12.
**Vị trí chính thức:** Drive `taxi-bigdata/reports/FINAL_REPLICATION_VERDICT.md`, chuyển về đây ngày 2026-12-13; xem `CLEANUP_LOG.md`.
**Thay thế:** toàn bộ các báo cáo điều tra trước đó (v1, v2, v3, peer review response, primary source investigation, slide-vs-paper verification). Các bản này đã được lưu trữ dạng nén; xem mục 7.
**Nhật ký nghiên cứu:** `taxi-bigdata/progress.md`, giữ theo yêu cầu của CLAUDE.md.
**Ký hiệu bằng chứng:**
- **[E]** bằng chứng trực tiếp, đọc hoặc đo được.
- **[G]** bằng chứng gián tiếp.
- **[I]** suy luận.
- **[L]** giới hạn, chưa thể xác định.

## 0. Kết luận

| Câu hỏi | Kết luận | Mức chắc chắn |
|---|---|---|
| Tái lập được 85% (TB 6 tháng) và 90% (tháng 4) của paper? | **Không.** `replication = NOT_ESTABLISHED`. Nguyên nhân: paper không đặc tả đủ và có mâu thuẫn nội tại | Cao |
| Baseline V2 có lỗi giải thích được chênh lệch? | **Không.** Đã loại trừ các nguyên nhân: rounding, hyperparameter, cách đánh giá trên train, các biến thể population. Dưới protocol V2, mức 90% cho tháng 4 là bất khả về toán học | Cao |
| Slide và paper có cùng **dataset**? | Cùng nguồn dữ liệu (TLC 2014 + Uber 2014) và cùng dự án. **Phạm vi tính con số 60% không xác định** | Nguồn: cao; phạm vi: [L] |
| Slide và paper có cùng **methodology**? | Cùng họ mô hình (LR + L-BFGS, MLlib, 80/20). **Không xác định** được slide dùng grid hay per-region, và không biết metric. Không có bằng chứng paper đã cải tiến phương pháp | Trung bình |
| Con số **60%** là gì? | **Không xác định được.** Chỉ chắc chắn ở mức suy luận rằng nó **không phải** pickup accuracy trên phân phối tự nhiên của toàn bộ dữ liệu một tháng | [L], [I] |

**Quyết định:**
- Đóng giai đoạn tái lập.
- V2 là **validated baseline**.
- Giai đoạn cải tiến so sánh với V2 và regional majority **trên validation**, với metric đã đăng ký trước, không so với 85%.

## 1. Bảng đối chiếu Dataset

| Hạng mục | Slide (S) | Paper (P) | Baseline V2 |
|---|---|---|---|
| Nguồn | TLC yellow/green; Uber (slide 3), dạng Date/Time, Lat, Lon, Base [E] | TLC + Uber, công khai (p.591) [E] | TLC 2014 có lat/lon (Drive `data/raw`) + Uber 2014 [E] |
| Thời gian | Toàn dự án: taxi 2009–2015, Uber 2014–2015 (slide 3). Có mô hình theo tháng **2014-04** và **2014-08** (slide 23). **Không nêu tháng** cho con số 60% (slide 19) [E] | 6 bộ dữ liệu tháng, 4–9/2014 (p.595, §5.3). Conclusion lại ghi "2014–2015" (p.596) [E] | 4–9/2014 [E] |
| Địa lý | Không nêu cho phần classification [E] | Không nêu bộ lọc. Nói "Manhattan … 60,000 regions" (p.595) [E] | Theo pipeline task10; **không chỉ Manhattan**: tháng 4 có 41,359 train region, ≫ ~5,900 [E] |
| Quy mô | Taxi 50 GB (2011–2015), Uber 1 GB (slide 3) [E] | TB mỗi tháng năm 2014: 14M yellow, 1.2M green, 0.7M Uber (p.594) [E] | Tháng 4: 12,956,743 train + 3,236,290 test ≈ 16.2M bản ghi, **phù hợp** với quy mô của P [E] |
| Tiền xử lý | Không mô tả [E] | Chỉ có bước làm tròn tọa độ (p.595) [E] | task10, fingerprint `f6cb238a…`; grouped theo `duplicate_group_id` [E] |
| **Kết luận** | Cùng nguồn và quy mô với P và V2 [G]. Phạm vi của con số 60% là [L] | | |

## 2. Bảng đối chiếu Methodology

| Hạng mục | Slide | Paper | Baseline V2 |
|---|---|---|---|
| Region | **Không nêu kích thước hay cách làm tròn** trong cả 26 slide [E] | Làm tròn 3 chữ số thập phân, ~10,000 m² (p.595). Quy tắc làm tròn không nêu [E] | 3 chữ số, `HALF_UP` [E] |
| Đơn vị mô hình | Chữ: "Train classifiers … **for each region**" (slide 18). Hình minh họa: **một ranh giới toàn cục** chia 3 vùng (slide 18) [E] | "each region forms its own dataset … for each region" (p.595) [E] | Một LR cho mỗi region; region single-class dùng nhãn hằng [E] |
| Mô hình | "Multi-label Logistic Regression with Limited-Memory BFGS" (slide 19) [E] | LR, L-BFGS, Spark MLlib. Eq.(2) dạng **binary** (p.595) [E] | Multinomial softmax, L-BFGS-B, L2 = 0.01, intercept, standardization [E] |
| Split | 80/20 (slide 19) [E] | 80/20 ngẫu nhiên trong từng tháng (p.595) [E] | 80/20 theo tháng, grouped theo duplicate, seed 2026 [E] |
| Dự đoán một điểm | Lấy các điểm ngẫu nhiên quanh điểm đó rồi lấy kết quả chiếm đa số (slide 20) [E] | Giống slide (p.596, §6.1) [E] | Tra region; không có train → `UNKNOWN` [E] |
| Đánh giá | **"Accuracy: 60%"**, không có định nghĩa (slide 19) [E] | Accuracy theo region → trung bình theo tháng → TB 85%, tháng 4 90% (p.595) [E] | Mean region accuracy trên mọi test region, `UNKNOWN` tính sai: 59.64%, tháng 4 63.76% [E] |
| Kết quả 3M random points | 2014-04: 599,895 → **2014-08**: 798,479 Uber (slide 23) [E] | "around 600,000" → **2014-09**: "around 800,000" (p.595) [E] | Không so sánh được: miền lấy mẫu không được nêu [L] |

**Kết luận về methodology:**
- **Cùng dự án và cùng hệ thống [E].** Paper dùng lại các hình 2, 3, 4, 6, 7, vốn có ở slide 6, 15, 16–17, 24, 21.
- **Không có bằng chứng paper đã cải tiến phương pháp [G]:**
  - Paper vẫn chỉ dùng LR, không có classifier hay feature mới. Slide 25 ghi "Improve accuracy / try different classifiers" là future work.
  - Kết quả 3M điểm gần như không đổi.
  - Paper ghi tháng 9 trong khi slide ghi tháng 8, gợi ý văn bản được viết lại từ kết quả cũ [I].
- **Không thể kết luận "cùng phương pháp" chỉ dựa trên LR + L-BFGS + 80/20.** Slide thiếu grid và metric, và hình minh họa dạng global mâu thuẫn với phần chữ [L].

## 3. Con số 60% là gì?

**Bằng chứng trực tiếp duy nhất [E]:** slide 19 liệt kê LR + L-BFGS, dataset là "Pickup coordinates of Yellow/Green/Uber", split 80/20, "Accuracy: 60%". Slide không nêu tháng, population, metric, đơn vị mô hình hay grid.

**Những gì loại trừ được (suy luận mạnh) [I]:**
- 60% **không phải** pickup accuracy trên phân phối tự nhiên của dữ liệu đầy đủ một tháng.
- Lý do: yellow chiếm ~89% số chuyến (p.594).
  - Global LR không trọng số đạt **88.93%** (Exp I).
  - Per-region LR đạt **91–93%** (Exp A, H).
- **Giới hạn:** nếu tác giả tính trên một tập con cân bằng lớp, pickup accuracy có thể thấp như vậy.

**Các cách tính tương thích với 60% trên dữ liệu thật (chỉ là ứng viên, không phải kết luận):**

| Ứng viên | Giá trị đo được | Nguồn |
|---|---|---|
| Per-region, mean region, mọi test region (V2) | 59.64 (TB 6 tháng) / 63.76 (tháng 4) | Exp A |
| Per-region, nhãn trội của test, mean region | 61.23 / 65.07 | Exp D (D3) |
| Per-region, độ khớp ở mức region | 63.54 / 67.18 | Exp D (D1) |
| Global LR cân bằng lớp, pickup accuracy hoặc balanced accuracy | 55.82 / 55.59 (tháng 4) | Exp I |
| Global LR, mean region | 47.7–50.7 (tháng 4) | Exp I |

**Kết luận:**
- Con số 60% **không xác định được duy nhất** [L]. Nhiều cách tính khác nhau đều cho 55–65%.
- Gần nhất là các metric trung bình theo region của mô hình per-region, nhưng đây chỉ là **tương thích về độ lớn**, không phải đồng nhất [I].
- **Không** được coi 59.64% (V2) tương đương 60%. Nếu slide chỉ tính tháng 4, con số tương ứng của V2 là 63.76%.

**Chênh lệch 25 pp giữa slide và paper:**
- Ứng viên duy nhất đủ độ lớn là **định nghĩa metric hoặc population**. Trên cùng một bộ predictions V2, tháng 4 dao động 63.76 → 72.24 → 81.68 → 88.55 → 92.80 tùy population. Accuracy in-sample đạt 91.6 (Exp H).
- Các yếu tố đã loại trừ:
  - Rounding: ≤ 0.26 pp (Exp G).
  - Hyperparameter: ≤ 0.5 pp (Exp H).
  - Khác biệt giữa các tháng: ≤ 4–5 pp.
- **Chưa cách nào tái tạo được** khoảng chênh tháng 4 − trung bình = 3.5–6 pp của paper: 77 protocol, 0 khớp (Exp D/F/H).

## 4. Bằng chứng độc lập bảo vệ V2 (không phụ thuộc slide)

1. **Cận toán học.** Dưới V0, mọi per-region classifier có accuracy ≤ f, với f là tỉ lệ test region có train. Tháng 4: f = **88.26%** < 90% [E].
2. **Đã thử 77 protocol** (60 ở Exp D, 5 ở Exp F, 12 ở Exp H), không protocol nào khớp đồng thời mức accuracy và khoảng chênh giữa các tháng. Tiêu chí khớp của F và H được đăng ký trước [E].
3. **Implementation:**
   - Rounding ≤ 0.26 pp (Exp G).
   - reg 0 so với 0.01 ≤ 0.5 pp (Exp H).
   - (lat, lon) chỉ thêm rất ít thông tin so với regional majority: majority 69.33, kNN 69.59, HGB 68.49 trên validation (Exp E) [E].
4. **Paper có mâu thuẫn nội tại [E]:**
   - "60,000 regions" so với ~5,900 (Manhattan 59.1M m² ÷ 10⁴ m²).
   - Eq.(2) binary cho bài toán 3 lớp.
   - P3 (40.05, −69.05) nằm ngoài biển nhưng vẫn được phân loại.
   - Tháng 9 so với tháng 8.
   - "2014" so với "2014–2015".

## 5. Giá trị khoa học của slide và cách sử dụng

- **Tư cách:**
  - Là tài liệu xám (grey literature) do chính tác giả soạn, công bố trên trang cá nhân của đồng tác giả.
  - Nguồn gốc được xác minh qua nhiều thành phần trùng với paper.
  - Không qua phản biện, không có ngày: metadata PDF chỉ có ModDate 2020-10-27; nội dung dùng dữ liệu đến giữa 2015.
  - Metric không được định nghĩa.
- **Đánh giá:** **đủ để làm bằng chứng bổ trợ, không đủ làm căn cứ chính.**
- **Nên nói:**
  - "Trong một bài trình bày trước đó của cùng dự án, chính tác giả báo cáo accuracy 60% cho LR. Vì vậy con số 85% không phải kết quả duy nhất và nhất quán của tác giả."
  - "Paper không mô tả cải tiến phương pháp nào so với bài trình bày."
- **Không nên nói:**
  - "V2 tái lập đúng slide."
  - "59.64 = 60."
  - "Con số 85% là sai."
  - "Slide dùng per-region."
  - "Paper đã sửa cách đánh giá."
- **Căn cứ chính khi bảo vệ** là mục 4. Slide chỉ đặt sau, kèm các giới hạn ở mục 3.

## 6. Nguồn tham chiếu

**Paper:**
- Sun, Hu, McIntosh, Cao, *Big Data Trip Classification on the New York City Taxi and Uber Sensor Network*, J. Internet Technology 19(2):591–598, 2018.
- DOI 10.3966/160792642018031902027. Bản local: `papers/01_original_2018.pdf`.
- Vị trí các nội dung đã trích: tóm tắt và tuyên bố 85% (p.591); tỉ lệ dịch vụ (p.594, §4.2); grid và "60,000 regions" (p.595, §5.1); Eq.(2) (p.595, §5.2); protocol, 85/90%, P1–P3, 3M điểm (p.595, §5.3); suy luận một điểm (p.596, §6.1); Conclusion "2014–2015" (p.596).

**Slide:**
- Sun & Hu, "Big Data Web Services for Uber and Taxi Riders and Drivers", 26 slide: https://kelvinuknowhu.github.io/documents/Travel_Planning_for_NYC_Taxi_Pickups.pdf
- Các slide được dùng: 3 (dữ liệu), 6 (kiến trúc), 15–17 và 24 (các hình trùng paper), 18 (region và hình global), **19 (60%)**, 20 (P1), 21 (UI), 22 (recommendation), 23 (3M điểm), 25 (future work).
- Trang của đồng tác giả: https://kelvinuknowhu.github.io/

**Tài liệu [22]:** Sun & McIntosh, IEEE MS 2016, trang 57–64. Chỉ đọc được abstract (taxi, MapReduce/Hive). Không có full text miễn phí; không mua.

**Lần tra cứu cuối (2026-12-12):**
- Không tìm thấy code, báo cáo môn học hay video nào của dự án.
- Một kết quả tìm kiếm trên core.ac.uk (`download/249327864.pdf`) trả về 403 và trang kiểm tra bot. **Không vượt qua kiểm tra bot**; nội dung chưa xác định [L].

**Code V2:** `reference/regional_lr_core.py` v0.2.0 (SHA `3d78c1ba…`), `reference/lr_baseline_v2_config.json`.

**Artifact thực nghiệm:**
- Local: `investigation_artifacts/`. Drive: `taxi-bigdata/experiments/root_cause_investigation_20261212/`.
- Thứ tự chạy các script: `scripts/README.md`.

| Exp | Nội dung | Artifact |
|---|---|---|
| A, A2 | Độ nhạy theo population (không retrain) | `expA_summary_2014-04.json`, `expA2_six_month_variants.csv`, Drive `expA_region_table_<month>.parquet` |
| B, B2 | Global LR và P1–P3; 3M điểm (chỉ thăm dò) | `expB_global_lr.json`, `expB2_random_points_regional.json` |
| C | Oracle hằng số (chỉ dùng để audit) | `expC_oracle_ceiling.csv` |
| D | Lưới 60 protocol | `expD_identifiability_grid.csv` |
| E | fit → validation | `expE_information_ceiling_apr_val.json` |
| F, G | Thủ tục đánh giá (proxy); rounding | Drive `expF_eval_procedure_monthly.csv`, `expF_eval_procedure_summary.json`, `expG_rounding_rule_apr.json` (bản local sao từ Drive) |
| H | LR thật, in-sample, 6 tháng | `expH_all_months.jsonl`, `expH_summary.csv`, Drive `expH_lr_train_acc_<month>.json` |
| I | Global LR, accuracy | `expI_global_lr_2014-04.json` |

**Các đính chính đã thực hiện (từ peer review):**
- Constant oracle chỉ là cận cho predictor hằng số, không phải cận cho LR.
- Rút lại khẳng định "root cause = protocol".
- Đổi "leakage" thành "shortcut độ chính xác tọa độ": Uber 2014 có ≤ 4 chữ số thập phân.
- 91.45% là trung bình không trọng số của 6 tháng; pickup accuracy gộp là ≈ 91.475 (số chính thức 91.4734).
- Số region tháng 4 có train là 23,122, không phải 23,123.

**Liên hệ bên ngoài:**
- 2026-12-12: gửi email từ tài khoản được ủy quyền tới H. Sun (hs2879@nyu.edu), cc S. Hu (kelvin.hu.siyuan@gmail.com), hỏi về protocol đánh giá và code.
- Đến thời điểm báo cáo: chưa có trả lời, chưa có bounce.
- Không chờ phản hồi để đóng giai đoạn. Nếu tác giả cung cấp protocol, chạy lại đúng protocol đó, trước tiên trên tháng 4.

## 7. Nhật ký dọn dẹp (2026-12-12)

**Đã xóa.** Đây là 7 file `.md` do quá trình điều tra tạo ra, nay đã được hợp nhất vào báo cáo này. Mỗi file bị xóa ở cả local (`~/Projects/taxi-research/`) và Drive (`experiments/root_cause_investigation_20261212/docs/`):

| File | Nội dung cũ |
|---|---|
| `final_investigation_report.md` | Báo cáo v1 |
| `final_investigation_report_v2.md` | Báo cáo v2 (sau peer review) |
| `final_investigation_report_v3.md` | Báo cáo v3 |
| `peer_review_response.md` | Phản hồi 8 điểm của peer review |
| `primary_source_investigation.md` | Điều tra nguồn sơ cấp (S1–S9) |
| `slide_vs_paper_verification.md` | Kiểm chứng slide và paper |
| `author_email_draft.md` | Bản nháp và ghi chép email đã gửi |

**Sao lưu trước khi xóa** (theo quy định backup trong CLAUDE.md):
- `investigation_artifacts/archive/investigation_reports_20261212.tar.gz`, kèm file `archived_reports_SHA256.txt`.
- Có ở cả local và Drive (`archive/`).
- Đã giải nén thử ở cả hai nơi; SHA-256 của 7/7 file đều khớp **trước khi** xóa.

**Giữ nguyên, không đụng tới:**
- `papers/`, `reference/`, `CLAUDE.md`, `CLAUDE.md.backup.*`.
- `progress.md`: nhật ký bắt buộc theo CLAUDE.md, đã cập nhật.
- Toàn bộ `investigation_artifacts/`: kết quả và scripts, kể cả `scripts/README.md`.
- Toàn bộ artifact Exp A–I trên Drive.
- Không xóa bất kỳ thứ gì ngoài thư mục nghiên cứu.

**Bổ sung bản local** cho 3 artifact trước đây chỉ có trên Drive: `expF_eval_procedure_monthly.csv`, `expF_eval_procedure_summary.json`, `expG_rounding_rule_apr.json`.

**Kiểm tra toàn vẹn sau khi đồng bộ:** xem bảng SHA-256 ở cuối file `progress.md` (mục "SYNC CHECK").

## 8. Bổ sung 2026-12-13: khép các lỗ hổng đối chiếu (Exp J)

**Phạm vi chạy:**
- Không huấn luyện, không chạm test.
- Dùng mô hình V2 đã đóng băng; SHA của core và geography khớp Task 12b.
- Script: `experiments/root_cause_investigation_20261212/scripts/expJ_paper_examples_and_counts.py`.
- Kết quả: `expJ_paper_examples_and_counts.json`.

**J1. Ba điểm ví dụ của §5.3 chạy qua V2.** Chạy đủ 6 tháng, theo hai cách:
- (a) tra trực tiếp region của điểm;
- (b) cơ chế §6.1 của Task 12b: 32 điểm ngẫu nhiên trong bán kính 100 m, lấy plurality vote.

| Điểm | Paper | V2, tra region | V2, vote §6.1 (12b) | Vote không lọc ranh giới NYC, r = 100 / 250 / 500 m |
|---|---|---|---|---|
| P1 (40.7600, −74.0100) | Uber | Tháng 4–5: yellow (region chỉ có 1 pickup yellow); tháng 6–9: `UNKNOWN` | Từ chối: điểm nằm ngoài ranh giới NYC (trên sông Hudson) | **yellow ở mọi tháng và mọi bán kính.** Phiếu Uber ≤ 3/32 |
| P2 (40.7700, −73.9700) | yellow | **yellow, 6/6 tháng** | **yellow, 6/6 tháng** | yellow |
| P3 (40.0500, −69.0500) | green | `UNKNOWN` (không có dữ liệu) | Từ chối (ngoài NYC) | `UNKNOWN`: 0 phiếu hợp lệ (điểm ở Đại Tây Dương) |

**Kết luận [E]:**
- Chỉ P2 khớp với paper.
- P1 = Uber và P3 = green **không tái lập được** dưới V2, kể cả khi dùng đúng cơ chế bỏ phiếu lân cận của §6.1.
- Điều này nhất quán với §4: các ví dụ trong paper không thể sinh ra từ việc tra cứu theo vùng.
- Bán kính của §6.1 không được paper công bố. Các mức 100/250/500 m đã được khai báo trước khi xem kết quả.

**J2. Số liệu §4.2 của paper cho năm 2014, so với corpus của dự án:**

| | Yellow | Green | Uber |
|---|---|---|---|
| Paper: pickup trung bình mỗi tháng | 14 triệu | 1.2 triệu | 0.7 triệu |
| Dự án, accepted (`research_findings.json`) | 13.40 triệu | 1.34 triệu | 0.76 triệu |
| Dự án, raw (T1–T3) | 13.73 triệu | 1.34 triệu | 0.76 triệu |
| Paper: thị phần năm 2014 | ~89% | 8% | 3% |
| Dự án: thị phần (accepted) | 86.48% | 8.64% | 4.88% |

**Kết luận [E]:**
- Corpus **khớp về bậc độ lớn** với paper.
- Thị phần Uber của dự án cao hơn khoảng 1.9 pp. Có thể do làm tròn, hoặc do phạm vi thời gian và địa lý mà paper không nêu [L].
- Kết quả này **không** giải thích được khoảng chênh accuracy.

**Các mục khác đã kiểm tra:**
- **Heatmap Fig 5–6 (T9a):** vẽ 1 ngày cho mỗi tháng, giống cách của paper: 15/04 và 16/09/2014, đều là thứ Ba.
  - Paper không nêu ngày cụ thể, nên việc chọn ngày là deviation đã được công bố.
  - Extent và scale dùng chung cho cả hai ngày.
- **§6.1:** cơ chế đã được tái lập ở Task 12b (32 điểm / 100 m / plurality vote).
  - Deviation: điểm ngoài ranh giới NYC bị từ chối; paper không có bước lọc này.
  - Demo HSB (E2) sẽ có chế độ tùy chọn "Paper §6.1".
- **§4.1 / Fig 3–4 (Uber 2015) và phần so sánh 2014/2015 của §4.2:** **không tái lập — nằm ngoài phạm vi.**
  - Lý do: chưa thu thập dữ liệu 2015.
  - Chỉ làm nếu thực hiện task C6 (P2).
  - Ma trận đối chiếu trong file kế hoạch (sheet I) đã ghi rõ trạng thái này.
