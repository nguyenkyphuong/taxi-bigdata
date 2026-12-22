# HSB Pre-registration Protocol — v1.1

**Ngày:** 2026-12-13. **Task:** B1 (Roadmap R3.2, sheet B).
**Vị trí chính thức:** Drive `taxi-bigdata/docs/hsb_protocol.md`. SHA-256 của từng version được ghi vào `progress.md`.
**Nguồn:** `reports/IMPROVEMENT_RESEARCH.md` §3–§4 (Chặng 2). File này **chuyển §4 thành quy tắc thực thi**: khi hai file khác nhau, file này được ưu tiên. Mọi thay đổi sau v1.0 phải tăng version và ghi lý do ở §12.
**Trạng thái:** v1.0 viết **trước** khi có kết quả HSB trên toàn bộ 6 tháng (chỉ có Exp P0). **v1.1 là amendment sau Dev (B2–B5) và trước mọi đánh giá T1/T2**, dựa trên review độc lập (`reports/hsb/protocol_review_v1.0.md`). v1.1 không đổi thuật toán, primary metric, SESOI hay cấu hình đã chọn; thay đổi được liệt kê ở §12. Bản v1.0 lưu tại `docs/archive/hsb_protocol_v1.0.md`.

Ký hiệu: **PHẢI** = bắt buộc; **NÊN** = mặc định, sai khác phải ghi deviation.

---

## 1. Câu hỏi nghiên cứu và giả thuyết

| ID | Giả thuyết | Kiểm định ở |
|---|---|---|
| **H1 (chính)** | HSB (A3) có Mean Region Accuracy cao hơn Baseline V2 trên cùng population đánh giá | T1 và T2 (§6) |
| H2 | Phần lớn lợi ích của HSB đến từ các region có support thấp (n_count ∈ {0, 1–4, 5–49}) | Dev, T1, T2: phân rã theo support bin (§5.3) |
| H3 | Thêm khung giờ (A4) **không** cải thiện primary metric so với A3 nhưng cải thiện log loss | Dev; secondary trên T1/T2 |
| H4 | Comparator ML mạnh (A8) không vượt A3 trên primary metric | Dev; secondary trên T1/T2 |

Chỉ **H1** là confirmatory. H2–H4 là secondary/exploratory và phải được báo cáo như vậy. Câu chữ H2–H4 giữ nguyên như v1.0 (không viết lại sau khi thấy Dev). Ghi chú diễn giải (v1.1):
- **H1** là intersection–union test: chỉ được ủng hộ khi **cả** T1 và T2 dương (§6.2); vì vậy không hiệu chỉnh bội giữa T1 và T2.
- **H2** được ủng hộ (mô tả) khi Δ > 0 và `C_low = C_0 + C_1–4 + C_5–49 > 0.5·Δ` (§5.3); luôn báo cáo đóng góp tuyệt đối theo pp.
- **H3, H4:** "không vượt" chỉ được đánh giá bằng CI (CI của Δ chứa 0 **không** chứng minh tương đương). A8 dùng feature OOF từ chính chuỗi HSB nên là mô hình **lai HSB + GBM**, không phải comparator độc lập; nếu A8 > A3, diễn giải là "learner mạnh khai thác thêm được từ feature HSB và giờ/tọa độ", kèm chi phí tính toán.

### 1.1 Định nghĩa cấu hình (A1–A9)

| ID | Mô tả | Chạy ở |
|---|---|---|
| A1 | Regional majority trên nguồn count (proxy V2) | Dev |
| A2 | Làm mượt phẳng: region → global prior (K = 0) | Dev |
| **A3** | **HSB quadtree (§3.1), α = 8, K = 6** | Dev, **T1, T2 (chính)** |
| A4 | HSB + khung giờ, α = 8, K = 6, tb10 (5×2), time-first | Dev, T1, T2 (phụ) |
| A5 | Khung giờ không phân cấp | Dev |
| A6 | Cây cha H3 (r9→r5) thay quadtree | Dev |
| A7 | Gộp các tháng trước (decay ∈ {1, 0.5}) | Dev |
| A8 | LightGBM trên (lat4, lon4, hour, dow) + feature HSB OOF, num_leaves 127 (§8) | Dev, T1, T2 (phụ, exploratory) |
| A9 | Độ nhạy theo lưới α × K của A3 | Dev |
| R1 | Spatial block hold-out (khối mức 4, 5 fold) | Dev |

---

## 2. Dữ liệu cố định

| Mục | Giá trị |
|---|---|
| Nguồn | `data/features/task10`, fingerprint `f6cb238aec3574cfc806a427e00bd787a42b9c17ca89d6a0934a1a28092871af`, 92,982,150 dòng, 4–9/2014, **không lấy mẫu** |
| Timestamp | `processed/task6.pickup_datetime`, join 1:1 theo `record_id`. Cột này là INT96 **instant** (giờ NYC đã quy về UTC); `hour`/`dow` PHẢI tính với timezone **America/New_York** (4–9/2014 đều là EDT). B2 PHẢI xác nhận: 0 dòng thiếu; `hour` = giờ trong `pickup_datetime_raw` cho 100% dòng; `argmin` của histogram theo giờ ∈ {3, 4, 5} |
| Nhãn | `label` ∈ {0 yellow, 1 green, 2 uber} (V2 `label_mapping`) |
| Region | `region_id` của V2 (lưới 3 chữ số thập phân, HALF_UP) |
| Split | Giữ nguyên split V2: `split ∈ {train, test}` (80/20 theo tháng, group theo `duplicate_group_id`, seed 2026) và `train_subset ∈ {fit, validation}`. **Không** tạo split mới, trừ val-A/val-B (§4.2) |
| Dataset HSB | `data/features/hsb_v1` (B2): task10 + `pickup_datetime`, `hour`, `dow`, `timeband`, `gi`, `gj`. Có manifest và fingerprint riêng |

**Ô quadtree.** `gi = HALF_UP(lat·1000)`, `gj = HALF_UP(lon·1000)` (số nguyên, HALF_UP trên trị tuyệt đối, giữ dấu). Ô mức k: `(gi >> k, gj >> k)`, k = 0…6, nghĩa là **FLOOR**(gi / 2^k) (ô ~100 m … ~6.4 km). Vì `gj` âm, cấm dùng chia nguyên cắt về 0 (ví dụ `CAST(gj/8 AS INT)`). B2 PHẢI kiểm tra tự động rằng `(gi, gj)` ↔ `region_id` là song ánh trên toàn bộ 92,982,150 dòng. Nếu không đạt, dừng và ghi deviation trước khi đi tiếp.

**Khung giờ (chỉ cho A4/A5).** `timeband = band(hour) + 5·[dow ∈ {Sat, Sun}]`, với band: 0–5 h → 0, 6–9 → 1, 10–15 → 2, 16–19 → 3, 20–23 → 4 (5 × 2 = 10 band, như P0). Lược đồ thay thế: 24 × 2 (giờ × weekend).

---

## 3. Mô hình HSB

### 3.1 Công thức (cố định)

Với nguồn count S (§4.1), K ∈ {4, 6}, α > 0:

```
n_c(g_k) = số pickup nhãn c trong S thuộc ô mức k chứa điểm truy vấn
p_{K+1}(c) = (N_c + 1) / (N + 3)                         # global prior, Laplace, trên S
p_k(c)    = (n_c(g_k) + α·p_{k+1}(c)) / (n(g_k) + α),    k = K, K−1, …, 0
ŷ         = argmax_c p_0(c)
```

- **TIE:** nếu giá trị lớn nhất của `p_0` đạt ở ≥ 2 lớp (so sánh chính xác trên float64 sau khi tính cùng một thứ tự phép toán), dự đoán = `TIE` (−2), tính là **sai** (như V2). HSB không bao giờ trả `UNKNOWN`.
- **Đầu ra phụ:** `p_0(·)`, `n(g_0)` (support), và mức back-off chi phối = k nhỏ nhất có `n(g_k) ≥ α`. Mức back-off chỉ dùng để diễn giải và phân tích lỗi.
- **A4 (+ khung giờ):** mỗi mức dùng khóa `(g_k, τ)`. Thứ tự back-off được chọn trên val-A trong hai lựa chọn. Cùng một α cho mọi bước:
  - *space-first:* `q_{K+1}(c) = (N_c(τ) + 1) / (N(τ) + 3)`; `q_k(c) = (n_c(g_k,τ) + α·q_{k+1}(c)) / (n(g_k,τ) + α)`, k = K…0; `ŷ = argmax q_0`.
  - *time-first* (**được chọn**): tính chuỗi không gian A3 `p_0(c)` (§3.1); sau đó `q(c) = (n_c(g_0,τ) + α·p_0(c)) / (n(g_0,τ) + α)`; `ŷ = argmax q`.
- Đối chiếu Spark ↔ NumPy (§9.2) phải trùng dự đoán 100%; nếu có ca lệch, mọi ca lệch phải có |p_top1 − p_top2| < 1e-12 (ghi deviation).

### 3.2 Cài đặt

- Huấn luyện = `groupBy(level, cell[, τ], label).count()` bằng Spark trên YARN, ghi Parquet và Hive (`hsb_counts`). Suy luận = join theo khóa ô từ mức thô đến mịn.
- Có **bản tham chiếu pandas/NumPy** (logic giống P0) để đối chiếu đúng/sai (§9).
- Không có thành phần ngẫu nhiên trong HSB. Seed 2026 chỉ dùng cho val-A/val-B và bootstrap.

---

## 4. Tầng dữ liệu và nguồn count

### 4.1 Nguồn count theo tầng

| Tầng | Nguồn count S | Tập chấm | Comparator V2 |
|---|---|---|---|
| **Dev** | `train ∧ fit` của tháng m | `train ∧ validation` của tháng m (val-A/val-B) | Regional majority trên `fit` (proxy V2, Exp E: lệch ≤ 0.26 pp; xem `progress.md` mục Exp E) |
| **T1 Comparability** | `train` (fit ∪ validation) của **cùng tháng m**, đúng population huấn luyện `FULL_TRAIN` của V2 | `test` của tháng m, 6 tháng | **Dự đoán V2 có sẵn** `data/features/task11_v2_32f6340a068f_predictions` (fingerprint `167996d0…`), **không** huấn luyện lại |
| **T2 Temporal-forward (chính, v1.1)** | `train` **chỉ tháng 8** (cùng lượng lịch sử với V2) | `train ∧ fit` của tháng 9 | Mô hình V2 tháng 8 (`models/task11_v2_32f6340a068f_2014_08`) áp sang các pickup tháng 9 bằng hàm predict của `regional_lr_core` 0.2.0, giữ nguyên fallback V2 (region không có trong mô hình → `UNKNOWN`) |

- **Amendment tháng 9 (v1.1).** Dev đã dùng `fit` tháng 9 làm nguồn count và val-A tháng 9 góp vào trung bình 6 tháng khi chọn cấu hình (B4). Kiểm tra độ nhạy: chọn chỉ trên val-A tháng 4–8 cho **đúng cùng cấu hình** A3 và A4 (`reports/hsb/dev_selection_sensitivity.json`). Vì vậy: (i) cấu hình chính thức được xác định bằng val-A tháng 4–8; (ii) tập chấm T2 chính là `fit` tháng 9, vốn chưa từng là tập chấm ở Dev; (iii) T2 được gọi là **"locked retrospective temporal-transfer evaluation"**, không gọi là dữ liệu chưa chạm.
- **T2 phụ (bắt buộc báo cáo):** (a) HSB với S = `train` tháng 4–8 gộp (đây là T2 chính của v1.0), so với cùng V2 tháng 8 — đo lợi ích của việc gộp lịch sử; nếu chỉ bản gộp vượt V2, kết luận là lợi ích đến từ dữ liệu lịch sử, không quy cho back-off; (b) sensitivity: chấm cả (chính) và (a) trên toàn bộ `train` tháng 9 (fit ∪ validation, 12,397,980 dòng). Hai kết quả fit và full không độc lập (full chứa fit).
- **T1** được gọi là **"locked retrospective benchmark comparison"** (test đã được dùng để đánh giá V2 và gợi ý thiết kế).
- Không dùng dữ liệu `test` của bất kỳ tháng nào làm nguồn count, ở bất kỳ tầng nào.
- Không dùng dữ liệu tháng 9 làm nguồn count ở T2 (mọi biến thể).

### 4.2 Val-A / Val-B (Dev)

- Mỗi dòng validation thuộc **val-A** nếu `pmod(xxhash64(concat(record_id, '#2026')), 2) = 0` (Spark SQL `xxhash64`, seed mặc định 42), ngược lại thuộc **val-B**. Quy tắc này tất định và không phụ thuộc thứ tự dòng. Kết quả được lưu thành cột `val_half` ∈ {A, B} trong `hsb_v1`; mọi cài đặt (Spark, pandas) PHẢI đọc cột này, không tính lại.
- **Deviation so với P0:** P0 chia bằng `numpy.default_rng(2026)` theo thứ tự dòng. Vì vậy số val-B của B4 không trùng tuyệt đối với P0. Kiểm tra cài đặt dùng §9.2.
- Val-A: **mọi** lựa chọn. Val-B: chỉ báo cáo.
- `val_half` hash theo `record_id`, không theo `duplicate_group_id`: trước lock PHẢI đếm số `duplicate_group_id` (và số dòng) nằm ở cả val-A lẫn val-B; công bố con số. Không đổi split (Dev đã xong); nếu khác 0 thì ghi là hạn chế của số liệu Dev, không ảnh hưởng T1/T2.

---

## 5. Metrics

### 5.1 Primary

**Mean Region Accuracy (định nghĩa V2):**
1. Với mỗi tháng m: accuracy của từng region có ít nhất 1 pickup trong tập chấm; `UNKNOWN`/`TIE` = sai.
2. Lấy trung bình **không trọng số** theo region → `MRA_m`.
3. T1: trung bình không trọng số của 6 tháng. T2: `MRA_09`. Dev: trung bình 6 tháng trên val-B (val-A khi chọn).

Hiệu ứng: **Δ = MRA(HSB) − MRA(V2)**, tính bằng điểm phần trăm (pp).

Diễn giải bắt buộc: MRA đo hiệu năng **cân bằng theo không gian** (mỗi region có pickup trong tập chấm nặng như nhau, mỗi tháng nặng như nhau); không phải accuracy của một pickup ngẫu nhiên. Báo cáo kèm phân rã Δ theo nguồn: (i) region V2 trả `UNKNOWN`, (ii) `TIE`, (iii) region cả hai đều có nhãn hợp lệ — cùng trọng số như MRA.

### 5.2 Secondary (chốt trước, danh sách đóng)

Tổng hợp (đúng như `src/evaluation/evaluate_baseline_v2.py`): metric 1–4 tính từ **ma trận nhầm lẫn gộp** các tháng của tầng (T1: 6 tháng; T2: tháng 9); metric 7 = tổng số region đúng dominant / tổng số region có dominant duy nhất, gộp các tháng; metric 8 = trung bình các tháng của MRA tháng trên region V2 có dự đoán; metric 5–6 = trung bình các tháng. `UNKNOWN`/`TIE` luôn nằm trong mẫu số (tính là sai / false negative). §9.2 xác nhận cách gộp này tái tạo đúng 91.4734% của V2.

1. Pickup accuracy.
2. Balanced accuracy (trung bình recall ba lớp).
3. Macro-F1.
4. Recall green, recall Uber.
5. Log loss (clip 1e-12), Brier đa lớp, ECE (15 bin đều trên max-prob). V2 chỉ có nhãn nên chỉ HSB/A4/A8 được chấm các metric xác suất.
6. Coverage: tỷ lệ region và pickup có dự đoán ∉ {UNKNOWN}; thêm `valid_coverage` = dự đoán ∈ {0, 1, 2}.
7. Dominant-region agreement (định nghĩa V2).
8. Mean Region Accuracy trên các region **V2 có dự đoán** (covered regions).

**Hiệu chỉnh bội:** họ = 7 so sánh **A3 vs V2** mỗi tầng (pickup acc, balanced acc, macro-F1, recall green, recall Uber, dominant-region agreement, MRA trên covered regions). p hai phía từ cùng block bootstrap của §6.1 (dạng centered: `p = (1 + #{|Δ*−Δ̂| ≥ |Δ̂|}) / (B + 1)`); metric phi tuyến (macro-F1, balanced acc) tính lại từ ma trận nhầm lẫn của mẫu resample. Holm–Bonferroni α = 0.05 **trong từng tầng** (không phải FWER toàn nghiên cứu). Báo cáo cả p thô và p đã hiệu chỉnh. So sánh A4/A8 và phân tầng: exploratory, không hiệu chỉnh. Metric 5–6 chỉ mô tả.

### 5.3 Phân tầng bắt buộc

- Theo **support** `n_S(region)` của nguồn count: bins {0, 1–4, 5–49, 50–499, ≥ 500}. Báo cáo số region, MRA của từng mô hình, và đóng góp vào Δ (`(MRA_bin,HSB − MRA_bin,V2) × n_bin / N_region`). Ở T1 tính **từng tháng** rồi lấy trung bình 6 tháng (tổng đóng góp = Δ). Ở T2 support theo nguồn count tháng 8 (chung cho HSB chính và V2); bản gộp 4–8 báo cáo thêm support tích lũy.
- Theo tháng (T1).
- Theo borough (dùng geography của V2 `borough_boundaries.geojson`, SHA `be770a44…`) và theo mức back-off chi phối: mô tả.

---

## 6. Suy luận thống kê và tiêu chí quyết định

### 6.1 Khoảng tin cậy

- **Chính (v1.1): paired spatial block bootstrap**, B = 10,000, seed 2026, percentile 95% CI hai phía.
  - Khối = ô quadtree **mức 4** `(gi >> 4, gj >> 4)` (~1.6 km; cùng khối với R1). Mức khối được **định trước**, không chọn theo dữ liệu.
  - Mỗi lần lặp rút có hoàn lại các khối từ tập khối xuất hiện trong tập chấm; trọng số `w_b` (số lần được rút) **dùng chung cho cả 6 tháng** ở T1 (giữ tương quan giữa các tháng). `MRA*_m = Σ_r w_{b(r)}·a_{m,r} / Σ_r w_{b(r)}` trên region của tháng m, cho cả hai mô hình; Δ* theo §5.1. Mô hình và dự đoán cố định.
  - Diễn giải: CI đo bất định do thành phần không gian của tập region, **không** đo biến thiên do dữ liệu huấn luyện hay do các tháng tương lai.
- **Sensitivity (báo cáo, không dùng để quyết định):** khối mức 5; và bootstrap theo region trong từng tháng như v1.0 (B = 1000).
- McNemar ở mức pickup: chỉ mô tả (pickup không độc lập).
- Dev (B4/B5) đã dùng bootstrap theo region của v1.0; các CI Dev sẽ được tính lại bằng phương pháp chính để báo cáo nhất quán.

### 6.2 Quy tắc quyết định cho H1 (cố định)

Trạng thái từng tầng (T1; T2 chính): **POS** nếu cận dưới 95% CI > 0; **NEG** nếu cận trên < 0; **UNC** nếu CI chứa 0.

| T1 \ T2 | POS | UNC | NEG |
|---|---|---|---|
| **POS** | **CONFIRMED** | NOT CONFIRMED | NEGATIVE (T2) |
| **UNC** | PARTIAL | INCONCLUSIVE | NEGATIVE (T2) |
| **NEG** | NEGATIVE (T1) | NEGATIVE (T1) | NEGATIVE |

- NEGATIVE được ưu tiên; kết quả dương ở tầng còn lại vẫn báo cáo đầy đủ. NOT CONFIRMED = cải thiện trên benchmark nhưng chưa ủng hộ chuyển giao thời gian; PARTIAL = chuyển giao thời gian được ủng hộ nhưng chưa chứng minh vượt trên benchmark chính thức.
- CONFIRMED nghĩa là "được ủng hộ trên cả hai đánh giá hồi cứu đã khóa", không phải xác nhận trên dữ liệu chưa chạm.
- **Ý nghĩa thực tiễn (SESOI +1.0 pp), báo cáo bổ sung:** *đã chứng minh* nếu cận dưới CI > +1.0 pp ở tầng đó; *chỉ đạt theo ước lượng điểm* nếu Δ ≥ 1.0 nhưng CI chứa 1.0; *dưới SESOI* nếu cận trên < 1.0.

- Kỳ vọng từ P0 (+5…+7 pp) **không** phải mục tiêu. Không đổi protocol để đạt.
- Báo cáo bắt buộc câu: nếu lợi ích nằm ở support thấp (H2), HSB là cải tiến về **xử lý thiếu dữ liệu/cold-start**, không phải classifier tốt hơn ở ô dày.

---

## 7. Chọn cấu hình (chỉ trên Dev)

### 7.1 Không gian tìm kiếm (đóng)

| Mô hình | Tham số |
|---|---|
| A3 HSB | α ∈ {0.5, 2, 8, 32}; K ∈ {4, 6} → 8 cấu hình |
| A4 HSB + τ | α ∈ {0.5, 2, 8, 32}; K ∈ {4, 6}; thứ tự ∈ {space-first, time-first}; lược đồ τ ∈ {5×2, 24×2} → 32 cấu hình |
| A8 comparator | §8, lưới cố định ở đó |

### 7.2 Quy tắc chọn

- Tiêu chí: **mean over 6 months của MRA trên val-A** (count source = fit của cùng tháng). **v1.1:** cấu hình chính thức = argmax trên val-A **tháng 4–8**; trùng với argmax 6 tháng (`dev_selection_sensitivity.json`), nên không đổi kết quả B4.
- Một bộ siêu tham số chung cho cả 6 tháng (không chọn riêng từng tháng).
- Hòa: tập hòa = mọi cấu hình có MRA ≥ max − 0.01 pp (so với giá trị lớn nhất, không so từng cặp). Trong tập hòa chọn: K nhỏ hơn → |log2(α/8)| nhỏ hơn (bằng nhau thì α nhỏ hơn) → space-first → 5×2. (Ở B4 không có hòa.)
- **Mọi** cấu hình đã chạy đều được lưu vào `reports/hsb/dev_selection.csv`, không chỉ cấu hình thắng.
- Bộ tham số được chọn dùng nguyên cho T1 và T2 (kể cả khi count source của T1/T2 lớn hơn fit).

---

## 8. Comparator A8 (D7)

- Mô hình: **LightGBM 4.6.0** (đã khóa; Spark GBTClassifier không hỗ trợ multiclass nên bị loại), multiclass, trên **(lat4, lon4, hour, dow)** + count features phân cấp **out-of-fold**.
  - `lat4`, `lon4` = tọa độ làm tròn 4 chữ số (chống lối tắt độ chính xác tọa độ, B5 trong IMPROVEMENT_RESEARCH).
  - Count features: với mỗi k ∈ {0, 2, 4, 6}, tỷ lệ smoothed `p_k(c)` (α = 8) và `log1p n(g_k)`, tính 5-fold OOF theo `duplicate_group_id` trên nguồn count; **mọi** count của một fold, kể cả global prior, chỉ lấy từ các fold còn lại (đã kiểm tra trong `hsb_b5_a8.py::chain_feats`); khi chấm dùng count của toàn nguồn.
- Lưới cố định: num_leaves ∈ {31, 127}, learning_rate 0.1, n_estimators ≤ 500 với early stopping trên val-A, min_data_in_leaf 100. Chọn trên val-A.
- Huấn luyện trên **mẫu ngẫu nhiên** tối đa 5,000,000 dòng/tháng nếu bộ nhớ không đủ (seed 2026), ghi rõ. Chấm trên toàn bộ tập chấm.
- Kiểm tra jitter: thêm nhiễu đều |ε| < 5e-5° vào tọa độ của tập chấm val-B; MRA không được đổi > 0.1 pp. Nếu đổi, ghi rõ.
- **Đánh giá T1/T2 (v1.1):** A8 dùng **đúng thủ tục Dev** — huấn luyện trên mẫu 5M dòng của `fit` (seed 2026), feature OOF từ `fit`, early stopping trên val-A, num_leaves 127 — không huấn luyện lại trên toàn `train`. T1: mô hình tháng m chấm `test` tháng m (feature từ count `fit` tháng m). T2: mô hình tháng 8 chấm tháng 9. Kiểm tra tái lập: val-A MRA từng tháng khớp Dev trong 0.05 pp. Hạn chế công bố: num_leaves được chọn trên val-A 6 tháng (có tháng 9); A8 dùng ít dữ liệu hơn A3 ở T1; loss theo pickup, không tối ưu cho MRA.

---

## 9. Kiểm soát leakage và kiểm tra đúng đắn (tự động, PHẢI PASS)

### 9.1 Leakage

| Kiểm tra | Điều kiện PASS |
|---|---|
| Giao `record_id` giữa nguồn count và tập chấm | = 0 cho mọi (tầng, tháng) |
| Giao `duplicate_group_id` giữa nguồn count và tập chấm (cùng tháng) | = 0 cho T1 và Dev; với T2 ghi số lượng (nhóm trùng không vượt tháng theo thiết kế V2) |
| Tháng trong nguồn count T2 | ⊆ {04, 05, 06, 07, 08} |
| `record_id` train/test của hsb_v1 | trùng khớp hoàn toàn với task10 |
| Feature suy ra từ nhãn | chỉ được tạo từ bản ghi hợp lệ của nguồn S; với OOF, fold giữ lại (và duplicate group của nó) bị loại khỏi mọi count, kể cả global prior |
| Giao `duplicate_group_id` val-A ∩ val-B | đếm và công bố (§4.2) |
| Tháng 9 trong nguồn count / early stopping của mọi mô hình T2 | = 0 |
| Join prediction ↔ tập chấm | 1:1, không mất, không nhân bản dòng |

### 9.2 Đúng đắn cài đặt

- Σ count ở mỗi level = số dòng của nguồn S.
- Spark count cube = Hive SQL trên ≥ 1000 khóa lấy mẫu (khớp tuyệt đối).
- Chạy lại cho output giống hệt (cùng checksum sau khi sắp xếp).
- **Spark ↔ pandas reference** trên toàn bộ validation tháng 4 (fit → validation, α = 8, K = 6): dự đoán trùng 100%, MRA lệch < 0.01 pp.
- **Đối chiếu P0:** chạy lại logic P0 trên val-B mới, MRA lệch so với P0 (72.197) ≤ 0.5 pp. Đây là sanity check, không phải tiêu chí khoa học (split val-B đã khác, §4.2).
- Tái tính V2 trên test từ prediction artifact phải cho **MRA = 59.6361%** và **pickup accuracy = 91.4734%** (±0.0001 pp) trước khi chấm T1.

---

## 10. Khóa protocol và truy cập tập đánh giá

1. **B6** sinh `configs/hsb_protocol_lock.json` gồm: SHA-256 của file này, của code HSB/evaluation **và script runner T1/T2**, của config; SHA/fingerprint của artifact V2 (prediction T1, model tháng 8, `regional_lr_core` 0.2.0); α, K (và thứ tự, lược đồ τ cho A4; tham số A8); fingerprint `hsb_v1` và count cube; tham số suy luận (khối mức 4, B, seed); và **experiment manifest** đóng:

| ID | Mô hình | Nguồn count / huấn luyện | Tập chấm | Vai trò |
|---|---|---|---|---|
| T1_A3 | A3 vs V2 | train tháng m | test tháng m | **Primary T1** |
| T1_A4, T1_A8 | A4, A8 vs V2 và vs A3 | như §4.1 / §8 | test tháng m | Exploratory |
| T2_A3_AUG_FIT | A3 vs V2-Aug | train tháng 8 | fit tháng 9 | **Primary T2** |
| T2_A3_POOL_FIT | A3 vs V2-Aug | train tháng 4–8 | fit tháng 9 | Secondary (lịch sử) |
| T2_*_FULL | hai dòng trên | như trên | train tháng 9 | Sensitivity |
| T2_A4_AUG_FIT, T2_A8_AUG_FIT | A4, A8 vs V2 và vs A3 | tháng 8 | fit tháng 9 | Exploratory |
2. Owner xác nhận lock (ghi vào `progress.md`).
3. Script T1/T2 PHẢI kiểm tra SHA trong lock trước khi chạy, và từ chối chạy nếu lệch.
4. **Hai giai đoạn.** (a) *Inference:* sinh bảng dự đoán Parquet cho mọi dòng của manifest, **không đọc nhãn tập chấm**; được chạy lại tự do nếu lỗi. (b) *Evaluation:* trước khi đọc nhãn, ghi `reports/hsb/t1_access.json` / `t2_access.json` trạng thái `RUNNING` (thời gian, SHA lock, SHA bảng dự đoán); stdout/stderr vào file log; chỉ ghi metric vào file kết quả rồi đặt `COMPLETED`. Script từ chối chạy evaluation nếu trạng thái đã là `RUNNING`/`COMPLETED`.
5. **Chấm đúng 1 lần.** Nếu evaluation lỗi kỹ thuật (crash, OOM, mất kết nối), đặt `FAILED`; chỉ chạy lại với cùng code, config và fingerprint, và ghi deviation, kèm việc kết quả đã bị nhìn thấy hay chưa. Sửa code sau khi đã thấy kết quả = deviation lớn; kết quả tầng đó hạ xuống exploratory.
5b. T1 và T2 chạy trong **cùng một lock**; không đổi quy tắc thống kê nào sau khi thấy kết quả tầng đầu tiên.
6. Sau lock: không đổi cấu hình. Ablation khác (A1, A2, A5, A6, A7, A9, R1) **chỉ** chạy trên Dev.
7. **Deviation:** mọi sai khác ghi vào `reports/hsb/deviations.md` (thời gian, mục §, mô tả, lý do, đã thấy kết quả chưa). *Nhỏ* = kỹ thuật, không đổi suy luận (ví dụ số partition); *lớn* = đổi dữ liệu, mô hình, metric hoặc quy tắc → kết quả liên quan thành exploratory.
8. **Thứ tự báo cáo:** H1 (T1, T2 chính) → T2 phụ/sensitivity → H2–H4 → ablation Dev → benchmark hệ thống. Artifact bắt buộc: `t1_metrics.json`, `t2_metrics.json`, `t1_support_bins.csv`, `t2_support_bins.csv`, bảng dự đoán Parquet + SHA.

---

## 11. Benchmark hệ thống (D) — điều kiện cố định

- Colab **High-RAM CPU**, 8 vCPU, ~51 GiB RAM (ghi trong `reports/hsb/env_manifest.json`); cấu hình Spark/YARN như V2 (2 executor × 2 core × 5 GiB).
- 3 lần lặp/mức, báo cáo median và IQR, bỏ lần warm-up; ép action để đo đúng stage.
- Đây là pseudo-distributed trên một VM: **không** suy rộng sang cluster nhiều node.

---

## 12. Lịch sử version

| Version | Ngày | Thay đổi | Lý do |
|---|---|---|---|
| 1.0 | 2026-12-13 | Bản đầu, từ IMPROVEMENT_RESEARCH §4 | B1. Bổ sung so với §4: quy tắc val-A/B tất định (§4.2), comparator V2 cụ thể cho T1/T2 (§4.1), bảng quyết định đầy đủ (§6.2), quy tắc hòa khi chọn (§7.2), lưới A8 (§8), guard truy cập một lần (§10) |
| 1.1 | 2026-12-13 | Amendment sau Dev, trước T1/T2: T2 chính = HSB tháng 8 vs V2 tháng 8 trên fit tháng 9, bản gộp 4–8 thành phụ, full train tháng 9 thành sensitivity (§4.1); chọn cấu hình trên val-A 4–8 (§7.2); spatial block bootstrap mức 4 đồng bộ qua tháng, B = 10,000 (§6.1); ma trận quyết định 3×3 và quy tắc SESOI (§6.2); họ Holm 7 so sánh + cách tính p (§5.2); tổng hợp secondary metric theo đúng evaluator V2 (gộp ma trận nhầm lẫn), valid_coverage, phân rã Δ (§5.1–5.2); quy tắc H2 (§1); bảng A1–A9 (§1.1); công thức A4 (§3.1); A8 khóa LightGBM và thủ tục T1/T2 (§8); kiểm tra leakage bổ sung (§9.1); manifest, hai giai đoạn, trạng thái truy cập, deviation, thứ tự báo cáo (§10); FLOOR, assert giờ, tên metric V2 | Review độc lập ChatGPT (thống kê: major revision, khắc phục được) và Gemini (nhất quán: sửa nhỏ), `reports/hsb/protocol_review_v1.0.md`. Phát hiện chính: tháng 9 đã tham gia Dev và comparator T2 không cân bằng lịch sử. Không đổi thuật toán, MRA, SESOI, cấu hình A3/A4/A8, câu chữ H1–H4 |

**Review độc lập:** thống kê → ChatGPT; nhất quán → Gemini — đã xong cho v1.0 (2026-12-13), kết quả ở `reports/hsb/protocol_review_v1.0.md`. Owner giao agent quyết định các điểm sửa (2026-12-13).
