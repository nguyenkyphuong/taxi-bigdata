# HSB Pre-registration Protocol — v1.0

**Ngày:** 2026-12-13. **Task:** B1 (Roadmap R3.2, sheet B).
**Vị trí chính thức:** Drive `taxi-bigdata/docs/hsb_protocol.md`. SHA-256 của từng version được ghi vào `progress.md`.
**Nguồn:** `reports/IMPROVEMENT_RESEARCH.md` §3–§4 (Chặng 2). File này **chuyển §4 thành quy tắc thực thi**: khi hai file khác nhau, file này được ưu tiên. Mọi thay đổi sau v1.0 phải tăng version và ghi lý do ở §12.
**Trạng thái:** viết **trước** khi có bất kỳ kết quả HSB nào trên toàn bộ 6 tháng. Chỉ có Exp P0 (tháng 4, validation) đã chạy.

Ký hiệu: **PHẢI** = bắt buộc; **NÊN** = mặc định, sai khác phải ghi deviation.

---

## 1. Câu hỏi nghiên cứu và giả thuyết

| ID | Giả thuyết | Kiểm định ở |
|---|---|---|
| **H1 (chính)** | HSB (A3) có Mean Region Accuracy cao hơn Baseline V2 trên cùng population đánh giá | T1 và T2 (§6) |
| H2 | Phần lớn lợi ích của HSB đến từ các region có support thấp (n_count ∈ {0, 1–4, 5–49}) | Dev, T1, T2: phân rã theo support bin (§5.3) |
| H3 | Thêm khung giờ (A4) **không** cải thiện primary metric so với A3 nhưng cải thiện log loss | Dev; secondary trên T1/T2 |
| H4 | Comparator ML mạnh (A8) không vượt A3 trên primary metric | Dev; secondary trên T1/T2 |

Chỉ **H1** là confirmatory. H2–H4 là secondary/exploratory và phải được báo cáo như vậy.

---

## 2. Dữ liệu cố định

| Mục | Giá trị |
|---|---|
| Nguồn | `data/features/task10`, fingerprint `f6cb238aec3574cfc806a427e00bd787a42b9c17ca89d6a0934a1a28092871af`, 92,982,150 dòng, 4–9/2014, **không lấy mẫu** |
| Timestamp | `processed/task6.pickup_datetime`, join 1:1 theo `record_id`. Cột này là INT96 **instant** (giờ NYC đã quy về UTC); `hour`/`dow` PHẢI tính với timezone **America/New_York** (4–9/2014 đều là EDT). B2 PHẢI xác nhận: 0 dòng thiếu; `hour` = giờ trong `pickup_datetime_raw` cho 100% dòng; histogram theo giờ có đáy vào 3–6 h sáng |
| Nhãn | `label` ∈ {0 yellow, 1 green, 2 uber} (V2 `label_mapping`) |
| Region | `region_id` của V2 (lưới 3 chữ số thập phân, HALF_UP) |
| Split | Giữ nguyên split V2: `split ∈ {train, test}` (80/20 theo tháng, group theo `duplicate_group_id`, seed 2026) và `train_subset ∈ {fit, validation}`. **Không** tạo split mới, trừ val-A/val-B (§4.2) |
| Dataset HSB | `data/features/hsb_v1` (B2): task10 + `pickup_datetime`, `hour`, `dow`, `timeband`, `gi`, `gj`. Có manifest và fingerprint riêng |

**Ô quadtree.** `gi = HALF_UP(lat·1000)`, `gj = HALF_UP(lon·1000)` (số nguyên, HALF_UP trên trị tuyệt đối, giữ dấu). Ô mức k: `(gi >> k, gj >> k)`, k = 0…6, nghĩa là floor-division cho 2^k (ô ~100 m … ~6.4 km). B2 PHẢI kiểm tra tự động rằng `(gi, gj)` ↔ `region_id` là song ánh trên toàn bộ 92,982,150 dòng. Nếu không đạt, dừng và ghi deviation trước khi đi tiếp.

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
- **A4 (+ khung giờ):** mỗi mức dùng khóa `(g_k, τ)`. Thứ tự back-off được chọn trên val-A trong hai lựa chọn: (i) *space-first*: `(g_0,τ) → (g_1,τ) → … → (g_K,τ) → p(c | τ) toàn cục`; (ii) *time-first*: `(g_0,τ) → (g_0) → (g_1) → … → (g_K) → global`.

### 3.2 Cài đặt

- Huấn luyện = `groupBy(level, cell[, τ], label).count()` bằng Spark trên YARN, ghi Parquet và Hive (`hsb_counts`). Suy luận = join theo khóa ô từ mức thô đến mịn.
- Có **bản tham chiếu pandas/NumPy** (logic giống P0) để đối chiếu đúng/sai (§9).
- Không có thành phần ngẫu nhiên trong HSB. Seed 2026 chỉ dùng cho val-A/val-B và bootstrap.

---

## 4. Tầng dữ liệu và nguồn count

### 4.1 Nguồn count theo tầng

| Tầng | Nguồn count S | Tập chấm | Comparator V2 |
|---|---|---|---|
| **Dev** | `train ∧ fit` của tháng m | `train ∧ validation` của tháng m (val-A/val-B) | Regional majority trên `fit` (proxy V2, Exp E: lệch ≤ 0.26 pp) |
| **T1 Comparability** | `train` (fit ∪ validation) của **cùng tháng m**, đúng population huấn luyện `FULL_TRAIN` của V2 | `test` của tháng m, 6 tháng | **Dự đoán V2 có sẵn** `data/features/task11_v2_32f6340a068f_predictions` (fingerprint `167996d0…`), **không** huấn luyện lại |
| **T2 Temporal-forward** | `train` của tháng 4–8 gộp (cộng count) | `train` của tháng 9 (fit ∪ validation, 12,397,980 dòng) | Mô hình V2 tháng 8 (`models/task11_v2_32f6340a068f_2014_08`) áp sang các pickup tháng 9 bằng hàm predict của `regional_lr_core` 0.2.0, giữ nguyên fallback V2 (region không có trong mô hình → `UNKNOWN`) |

- **T2 biến thể bắt buộc (secondary):** HSB với S = `train` **chỉ tháng 8**, để cân bằng lượng dữ liệu với V2. Báo cáo cạnh kết quả chính. Nếu lợi ích chỉ còn ở bản gộp, phải nói rõ lợi ích đến từ dữ liệu lịch sử.
- Không dùng dữ liệu `test` của bất kỳ tháng nào làm nguồn count, ở bất kỳ tầng nào.
- Không dùng dữ liệu tháng 9 làm nguồn count ở T2.

### 4.2 Val-A / Val-B (Dev)

- Mỗi dòng validation thuộc **val-A** nếu `pmod(xxhash64(concat(record_id, '#2026')), 2) = 0` (Spark SQL `xxhash64`, seed mặc định 42), ngược lại thuộc **val-B**. Quy tắc này tất định và không phụ thuộc thứ tự dòng. Kết quả được lưu thành cột `val_half` ∈ {A, B} trong `hsb_v1`; mọi cài đặt (Spark, pandas) PHẢI đọc cột này, không tính lại.
- **Deviation so với P0:** P0 chia bằng `numpy.default_rng(2026)` theo thứ tự dòng. Vì vậy số val-B của B4 không trùng tuyệt đối với P0. Kiểm tra cài đặt dùng §9.2.
- Val-A: **mọi** lựa chọn. Val-B: chỉ báo cáo.

---

## 5. Metrics

### 5.1 Primary

**Mean Region Accuracy (định nghĩa V2):**
1. Với mỗi tháng m: accuracy của từng region có ít nhất 1 pickup trong tập chấm; `UNKNOWN`/`TIE` = sai.
2. Lấy trung bình **không trọng số** theo region → `MRA_m`.
3. T1: trung bình không trọng số của 6 tháng. T2: `MRA_09`. Dev: trung bình 6 tháng trên val-B (val-A khi chọn).

Hiệu ứng: **Δ = MRA(HSB) − MRA(V2)**, tính bằng điểm phần trăm (pp).

### 5.2 Secondary (chốt trước, danh sách đóng)

1. Pickup accuracy.
2. Balanced accuracy (trung bình recall ba lớp).
3. Macro-F1.
4. Recall green, recall Uber.
5. Log loss (clip 1e-12), Brier đa lớp, ECE (15 bin đều trên max-prob). V2 chỉ có nhãn nên chỉ HSB/A4/A8 được chấm các metric xác suất.
6. Coverage: tỷ lệ region và pickup có dự đoán ∉ {UNKNOWN}.
7. Dominant-region agreement (định nghĩa V2).
8. Mean Region Accuracy trên các region **V2 có dự đoán** (covered regions).

**Hiệu chỉnh bội:** Holm–Bonferroni trên họ {Δ của 1–4 và 7–8} cho mỗi tầng T1, T2, α_FWER = 0.05. Metric 5–6 chỉ mô tả.

### 5.3 Phân tầng bắt buộc

- Theo **support** `n_S(region)` của nguồn count: bins {0, 1–4, 5–49, 50–499, ≥ 500}. Báo cáo số region, MRA của từng mô hình, và đóng góp vào Δ (`(MRA_bin,HSB − MRA_bin,V2) × n_bin / N_region`).
- Theo tháng (T1).
- Theo borough (dùng geography của V2 `borough_boundaries.geojson`, SHA `be770a44…`) và theo mức back-off chi phối: mô tả.

---

## 6. Suy luận thống kê và tiêu chí quyết định

### 6.1 Khoảng tin cậy

- **Paired cluster bootstrap theo region**, B = 1000, seed 2026, percentile 95% CI.
- Mỗi lần lặp: lấy mẫu có hoàn lại các region **trong từng tháng** (stratified theo tháng), tính `MRA_m` cho cả hai mô hình trên cùng mẫu, rồi tính Δ theo §5.1.
- Đơn vị resample là region (vì primary là trung bình theo region). Pickup trong region giữ nguyên.
- McNemar ở mức pickup: chỉ tham khảo.

### 6.2 Quy tắc quyết định cho H1 (cố định)

| Kết quả | Kết luận |
|---|---|
| T1 và T2 đều có Δ > 0 và cận dưới 95% CI > 0 | **CONFIRMED** |
| Như trên và Δ ≥ +1.0 pp (SESOI) ở cả hai tầng | CONFIRMED **và có ý nghĩa thực tiễn** |
| CI cận dưới > 0 chỉ ở T1 | **NOT CONFIRMED** (chỉ comparability; T1 là test đã dùng lại) |
| CI cận dưới > 0 chỉ ở T2 | **PARTIAL**: tổng quát hóa thời gian được ủng hộ, không có so sánh trên test chính thức |
| Cận trên 95% CI < 0 ở bất kỳ tầng nào | **NEGATIVE** ở tầng đó, báo cáo đầy đủ |
| Còn lại | **INCONCLUSIVE** |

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

- Tiêu chí: **mean over 6 months của MRA trên val-A** (count source = fit của cùng tháng).
- Một bộ siêu tham số chung cho cả 6 tháng (không chọn riêng từng tháng).
- Hòa (chênh < 0.01 pp): chọn K nhỏ hơn, rồi α gần 8 hơn (giá trị P0), rồi space-first, rồi 5×2.
- **Mọi** cấu hình đã chạy đều được lưu vào `reports/hsb/dev_selection.csv`, không chỉ cấu hình thắng.
- Bộ tham số được chọn dùng nguyên cho T1 và T2 (kể cả khi count source của T1/T2 lớn hơn fit).

---

## 8. Comparator A8 (D7)

- Mô hình: LightGBM (nếu cài được) hoặc Spark GBT, multiclass, trên **(lat4, lon4, hour, dow)** + count features phân cấp **out-of-fold**.
  - `lat4`, `lon4` = tọa độ làm tròn 4 chữ số (chống lối tắt độ chính xác tọa độ, B5 trong IMPROVEMENT_RESEARCH).
  - Count features: với mỗi k ∈ {0, 2, 4, 6}, tỷ lệ smoothed `p_k(c)` (α = 8) và `log1p n(g_k)`, tính 5-fold OOF theo `duplicate_group_id` trên nguồn count; khi chấm dùng count của toàn nguồn.
- Lưới cố định: num_leaves ∈ {31, 127}, learning_rate 0.1, n_estimators ≤ 500 với early stopping trên val-A, min_data_in_leaf 100. Chọn trên val-A.
- Huấn luyện trên **mẫu ngẫu nhiên** tối đa 5,000,000 dòng/tháng nếu bộ nhớ không đủ (seed 2026), ghi rõ. Chấm trên toàn bộ tập chấm.
- Kiểm tra jitter: thêm nhiễu đều |ε| < 5e-5° vào tọa độ của tập chấm val-B; MRA không được đổi > 0.1 pp. Nếu đổi, ghi rõ.

---

## 9. Kiểm soát leakage và kiểm tra đúng đắn (tự động, PHẢI PASS)

### 9.1 Leakage

| Kiểm tra | Điều kiện PASS |
|---|---|
| Giao `record_id` giữa nguồn count và tập chấm | = 0 cho mọi (tầng, tháng) |
| Giao `duplicate_group_id` giữa nguồn count và tập chấm (cùng tháng) | = 0 cho T1 và Dev; với T2 ghi số lượng (nhóm trùng không vượt tháng theo thiết kế V2) |
| Tháng trong nguồn count T2 | ⊆ {04, 05, 06, 07, 08} |
| `record_id` train/test của hsb_v1 | trùng khớp hoàn toàn với task10 |
| Feature suy ra từ nhãn | không có (chỉ count từ nguồn S) |

### 9.2 Đúng đắn cài đặt

- Σ count ở mỗi level = số dòng của nguồn S.
- Spark count cube = Hive SQL trên ≥ 1000 khóa lấy mẫu (khớp tuyệt đối).
- Chạy lại cho output giống hệt (cùng checksum sau khi sắp xếp).
- **Spark ↔ pandas reference** trên toàn bộ validation tháng 4 (fit → validation, α = 8, K = 6): dự đoán trùng 100%, MRA lệch < 0.01 pp.
- **Đối chiếu P0:** chạy lại logic P0 trên val-B mới, MRA lệch so với P0 (72.197) ≤ 0.5 pp. Đây là sanity check, không phải tiêu chí khoa học (split val-B đã khác, §4.2).
- Tái tính V2 trên test từ prediction artifact phải cho **59.6361% / 91.4734%** (±0.0001 pp) trước khi chấm T1.

---

## 10. Khóa protocol và truy cập tập đánh giá

1. **B6** sinh `configs/hsb_protocol_lock.json` gồm: SHA-256 của file này, của code HSB/evaluation, của config; α, K (và thứ tự, lược đồ τ cho A4; tham số A8); fingerprint `hsb_v1` và count cube; **danh sách đúng 3 cấu hình được chấm**: A3 (chính), A4, A8.
2. Owner xác nhận lock (ghi vào `progress.md`).
3. Script T1/T2 PHẢI kiểm tra SHA trong lock trước khi chạy, và từ chối chạy nếu lệch.
4. **T1: chấm đúng 1 lần.** Script ghi `reports/hsb/t1_access.json` (thời gian, SHA lock) và từ chối chạy lần hai nếu file đã tồn tại. Chạy lại vì lỗi kỹ thuật (crash, I/O) được phép nếu chưa có metric nào được in/ghi, và phải ghi deviation.
5. T2 theo cùng quy tắc với `t2_access.json`.
6. Sau lock: không đổi cấu hình. Ablation khác (A1, A2, A5, A6, A7, A9) **chỉ** chạy trên Dev.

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

**Review độc lập (owner điều phối):** thống kê → ChatGPT; nhất quán → Gemini. Sửa đổi sau review → v1.1 với lý do ở bảng trên. Review phải xong **trước B6**.
