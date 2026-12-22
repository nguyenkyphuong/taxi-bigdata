# IMPROVEMENT_RESEARCH — Chặng 2/3: Hướng cải tiến & Evaluation Protocol

**Ngày:** 2026-12-13.
**Vị trí chính thức:** Drive `taxi-bigdata/reports/IMPROVEMENT_RESEARCH.md`.
**Phạm vi:** chỉ nghiên cứu, so sánh và chốt hướng. Chưa triển khai toàn hệ thống. Không sửa file kế hoạch `.xlsm`.
**Mốc so sánh:** Baseline V2 (`configs/lr_baseline_v2_config.json`, `regional_lr_core` v0.2.0):
- Mean Region Accuracy **59.6361%**.
- Pickup Accuracy **91.4734%**.
- Paper replication: `NOT_ESTABLISHED`. Báo cáo này **không** điều tra lại khoảng chênh với 85%.

**Ký hiệu bằng chứng** (giống `FINAL_REPLICATION_VERDICT.md`):
- **[E]** bằng chứng trực tiếp, đo được trên dữ liệu dự án.
- **[G]** bằng chứng gián tiếp từ tài liệu.
- **[I]** suy luận.
- **[H]** giả thuyết cần kiểm định.

---

## 0. Kết luận

| Hạng mục | Quyết định |
|---|---|
| **Hướng chính** | **HSB: Hierarchical Spatial Back-off** (Bayesian shrinkage đa phân giải).<br>• Ước lượng phân phối dịch vụ `p(service \| ô)` từ count cube quadtree 100 m → 6.4 km. Cube tính bằng Spark trên toàn bộ dữ liệu, lưu ở Hive.<br>• Làm trơn Dirichlet từ ô thô tới ô mịn.<br>• Thay cho cách của V2: "mỗi ô 100 m một LR (lat, lon) độc lập, ô chưa thấy thì `UNKNOWN`" |
| **Bằng chứng chọn hướng** | Exp P0 (tháng 4, chỉ dùng fit → validation, test không bị chạm). Mean region accuracy:<br>• Regional majority (proxy của V2): **65.36**.<br>• HSB: **72.20**, tức **+6.84 pp**.<br>Phân rã phần tăng:<br>• 4.63 pp đến từ các ô **chưa có dữ liệu train** (11.8% số region).<br>• 2.15 pp đến từ các ô thưa (1–49 pickup).<br>• ≈ 0 ở các ô dày.<br>Kết quả khớp với cơ chế giả thuyết (§6) |
| **Thành phần đã kiểm và hạ cấp** | **Khung giờ** (5 day-part × weekday/weekend):<br>• Không cải thiện primary metric: 71.99 so với 72.20.<br>• Chỉ cải thiện nhẹ chất lượng xác suất: log loss 0.2074 → 0.2049, Brier 0.1103 → 0.1081, Uber recall 3.7 → 4.4%.<br>• Giữ làm **ablation / tùy chọn cho demo**, không phải đóng góp chính |
| **Bổ trợ (1, cần thiết)** | **Serving & incremental-update layer.**<br>• Count cube là *mergeable sufficient statistics*: cập nhật tăng dần bằng Spark Structured Streaming.<br>• Kết quả lưu ở bảng Hive/Parquet, phục vụ qua một lookup API độ trễ thấp.<br>• Lớp này phục vụ demo, việc đo latency, throughput, freshness, và benchmark MapReduce vs Spark trên **chính job huấn luyện** |
| **Không chọn làm hướng chính** | • (a) Đổi LR sang RF/XGBoost: không có dư địa trên (lat, lon) (§1, Exp E). Thêm feature thời gian cũng gần như không có (P0).<br>• (b) Deep spatio-temporal forecasting: là bài toán khác, không so được với V2.<br>• (c) Chỉ đổi lưới sang H3: làm đổi đơn vị đánh giá.<br>(a) và (c) giữ làm comparator/ablation |
| **Evaluation Protocol** | Ba tầng (§4.2):<br>• **Dev:** fit/validation.<br>• **T1 Comparability:** official test, đã bị quan sát nhiều lần. Chỉ chấm 1 lần sau khi khóa protocol.<br>• **T2 Temporal-forward confirmatory:** fit trên train 4–8, chấm trên train-split tháng 9.<br>Primary metric là metric của V2. Cải tiến chỉ được công nhận khi **cả T1 và T2** có Δ > 0 với cận dưới 95% CI > 0. SESOI = +1.0 pp |

---

## 1. Rà soát bài toán gốc và điểm nghẽn

### 1.1 Bản chất bài toán

Bài toán của paper (Sun et al., JIT 2018):
- Đầu vào: một vị trí đón khách ở NYC.
- Mục tiêu: dự đoán dịch vụ (yellow / green / Uber) chiếm ưu thế ở đó.
- Cách làm: chia lưới 3 chữ số thập phân (ô ~100 m); mỗi ô một LR trên (lat, lon); đánh giá bằng trung bình accuracy theo region.

Về bản chất, đây là bài toán **ước lượng phân phối có điều kiện `p(c | ô)` trên một không gian rất thưa**:
- Tháng 4 có 41,359 train region; ~50% trong số đó có n = 1 hoặc chỉ một lớp.
- Đây không phải bài toán cần ranh giới quyết định phức tạp bên trong một ô.

### 1.2 Điểm nghẽn có bằng chứng

Nguồn: `experiments/root_cause_investigation_20261212/` và Exp P0.

| # | Điểm nghẽn | Bằng chứng | Hệ quả |
|---|---|---|---|
| B1 | **Thông tin trong ô đã bão hòa** | Exp E [E], tháng 4, fit → validation, mean region accuracy:<br>• Regional majority 69.33<br>• Global kNN-15 69.59<br>• Global HGB 68.49<br>V2 vượt oracle hằng ≤ 0.26 pp | Đổi LR sang RF/XGBoost/kNN trên cùng (lat, lon) **không** có dư địa |
| B2 | **Cold-start và sparsity** | • Chứng minh: dưới V0, mọi mô hình per-region có V0 ≤ f, với f = tỷ lệ test region có dữ liệu train (trung bình 86.65%) [E].<br>• P0: 11.81% validation region không có fit data; 33.2% có < 5 pickup fit [E] | Primary metric (trung bình đều theo region) **bị chi phối bởi các ô thưa hoặc chưa thấy**. Một ô thưa cần vay thông tin từ lân cận thay vì trả `UNKNOWN` |
| B3 | **Bỏ qua thời gian** | • V2 chỉ dùng (lat, lon) [E].<br>• Tài liệu cho thấy cơ cấu dịch vụ biến thiên theo thời gian [G] (Poulsen et al. 2016; Toman et al. 2020; Correa & Moyano 2023).<br>• P0 [E]: tỷ phần Uber theo giờ dao động 1.5–6.2%, green 4.8–12.5%. Nhưng H(label \| region) chỉ giảm 0.2845 → 0.2673 bit (−6%) khi thêm khung giờ | Thời gian **có** thông tin, nhưng hiếm khi đổi lớp chiếm đa số. Giá trị nằm ở xác suất, không ở accuracy |
| B4 | **Metric nhạy với population** | Cùng một bộ dự đoán cho 63.76 / 72.24 / 88.55 tùy population (Exp A) [E] | Bắt buộc báo cáo phân tầng theo support |
| B5 | **Lối tắt về độ chính xác tọa độ** | 100% bản ghi Uber có ≤ 4 chữ số thập phân, so với 1.5% ở yellow (Exp E) [E] | Mô hình nào dùng tọa độ thô dạng số đều có thể học nguồn dữ liệu thay vì vị trí. Phải kiểm soát (§4.5) |
| B6 | **Hiệu năng hệ thống** | • V2 huấn luyện ~134k mô hình LR (Spark grouped-pandas/YARN, ngân sách 4 h) [E].<br>• Không có đường cập nhật tăng dần | Chi phí tỷ lệ với số mô hình, không với lượng thông tin. Khó phục vụ demo thời gian thực |
| B7 | **Mất cân bằng lớp nghiêm trọng** | P0, regional majority: recall Uber 3.3%, green 78.1%, yellow 97.4%; balanced accuracy 59.6 [E] | Accuracy che khuất lớp thiểu số. Phải có metric cân bằng (§4.3) |

**Kết luận [I, mạnh; P0 xác nhận ở mức validation tháng 4]:**
- Dư địa cải tiến **không** nằm ở classifier trong ô (B1), và cũng không chủ yếu ở thời gian (B3).
- Dư địa nằm ở **chia sẻ thông tin giữa các ô** (B2) và ở **kiến trúc tính/phục vụ thống kê** (B6).

---

## 2. Các hướng ứng viên và so sánh theo 5 trục

**Các hướng ứng viên:**
- **D1. Đổi thuật toán:** RF / XGBoost / Spark GBT toàn cục trên (lat, lon), có thể thêm giờ. Đây là đề xuất cũ trong `paper_review` §8.2 (A2/A3).
- **D2. HSB:** count cube quadtree đa phân giải + Dirichlet back-off (§3).
- **D3. Demand forecasting:** đổi sang bài toán dự báo số chuyến của từng dịch vụ theo (ô, giờ) bằng ST-ResNet (Zhang et al. 2017) hoặc DCRNN/GNN.
- **D4. Đổi biểu diễn không gian sang H3** (Uber H3, 2018).
- **D5. Chỉ cải tiến kiến trúc:** streaming, serving, tối ưu Spark.
- **D6. Feature từ dữ liệu ngoài:** thời tiết NOAA, POI/OSM, sự kiện.
- **D7. Global ML có feature phân cấp:** LightGBM/Spark GBT với target encoding phân cấp (Micci-Barreca 2001) và (hour, dow).
- **D8. Thêm ngữ cảnh thời gian vào D2:** khung giờ × back-off.

### 2.1 Đánh giá theo 5 trục (+ mạnh, ○ trung bình, − yếu)

| Hướng | (1) Vấn đề & bằng chứng | (2) Đóng góp so với paper | (3) Big Data & khả thi | (4) Đánh giá được | (5) Thực tiễn & Demo |
|---|---|---|---|---|---|
| D1 | **−** Exp E: HGB/kNN ≈ majority. P0: thời gian không đổi lớp đa số | ○ "Thử classifier khác" vốn là future work của chính slide 25 | ○ Spark RF/GBT trên ~93M dòng nặng, thường phải lấy mẫu | + | ○ |
| **D2** | **+** Đánh đúng B2. **P0: +6.84 pp** trên validation, phân rã khớp cơ chế | **+** Shrinkage phân cấp, không còn `UNKNOWN`, đầu ra xác suất có calibration | **+** Thuần aggregation (`groupBy` + `count`), tuyến tính theo N, lưu được ở Hive. P0 toàn bộ tháng 4 trên một VM Standard chỉ mất **168 s** | **+** Dự đoán trên đúng `region_id` của V2, nên so trực tiếp được | **+** Tra cứu O(1) (P0: 0.26 µs/lookup in-process). Demo bản đồ |
| D3 | ○ Tài liệu mạnh, nhưng là **bài toán khác** | + Tính thời đại | − Cần GPU; Uber chỉ có 6 tháng lat/lon | **−** Không so được với V2 | + Demo đẹp nhưng lệch đề |
| D4 | ○ | ○ | + | **−** Đổi region thì đổi population đánh giá | ○ |
| D5 | ○ Chỉ đánh trúng B6 | − Không có đóng góp thuật toán | + | ○ | + |
| D6 | ○ Chưa có bằng chứng ảnh hưởng tới **cơ cấu** dịch vụ. POI OSM hiện tại lệch thời gian so với 2014 | ○ | ○ Thêm pipeline thu thập | ○ | ○ |
| D7 | ○ Có thể bắt tương tác (giờ × vùng), nhưng B1 và P0 cho thấy dư địa nhỏ | ○ | ○ Nặng hơn D2 vài bậc | + | ○ |
| D8 | **−/○** P0: Δ primary −0.20 pp; log loss và Brier tốt hơn chút | ○ | + (thêm một chiều vào cube) | + | + Demo "theo giờ" có ý nghĩa |

### 2.2 Lý do chọn

- **D2 có bằng chứng định lượng trực tiếp** (P0) và đánh đúng điểm nghẽn lớn nhất (B2).
- **Spark/Hive là phần lõi của mô hình.** Mô hình *chính là* kết quả aggregation phân tán trên toàn bộ dữ liệu, không phải phần trang trí.
- **Benchmark MapReduce vs Spark trở thành benchmark của chính job huấn luyện.** `paper_review` §8.3 đề xuất benchmark này trên `groupBy(month, region, service).count()`, và đó cũng là bước huấn luyện của HSB.
- **D5 được giữ ở dạng bổ trợ** vì cần cho yêu cầu bắt buộc: latency, scalability và demo chạy thật.
- **D1, D4, D7 và D8 trở thành ablation/comparator.** Nhờ vậy, câu hỏi "sao không dùng XGBoost / H3 / thời gian?" được trả lời bằng thực nghiệm.
- **Không có bổ trợ thứ 2.** D6 để ở mục future work.

### 2.3 Quan hệ với đề xuất cũ (`docs/paper_review.md` §8.2–8.3, chỉ dùng làm tham khảo)

| Hạng mục | Đề xuất cũ | Báo cáo này |
|---|---|---|
| Hướng ML | Spatio-temporal features + Random Forest (A2/A3) | Không chọn: bằng chứng Exp E và P0 cho thấy dư địa nhỏ. Giữ A2/A3-tương đương làm comparator (A8) |
| Nhánh B | Bài toán dự báo theo (vùng, khung giờ kế tiếp) | Thay bằng T2 temporal-forward **trên cùng bài toán và cùng metric**, nên vẫn so được với V2 |
| Hệ thống | Benchmark MR vs Spark, latency, Structured Streaming (§8.3) | **Kế thừa phần lớn**, và gắn trực tiếp vào job huấn luyện HSB |

---

## 3. Hướng chính: HSB (Hierarchical Spatial Back-off)

### 3.1 Mô hình

Ký hiệu:
- `g₀` là ô gốc, tức `region_id` của V2: lưới 3 chữ số, `HALF_UP`.
- `g_k` là ô cha, gộp 2^k × 2^k ô gốc, với k = 1…K, K = 6 (~6.4 km). Đây là quadtree **thẳng hàng với lưới V2**.
- `n_c(g_k)` là số pickup của dịch vụ c trong `g_k`, tính trên **train** (cùng tháng hoặc các tháng ≤ tháng đích, tùy biến thể).
- (Tùy chọn D8) thêm khung giờ τ vào khóa.

Ước lượng từ thô tới mịn:

```
p_{K+1}(c)  = global prior (Laplace)
p_k(c | g)  = ( n_c(g_k) + α · p_{k+1}(c | g) ) / ( n(g_k) + α ),   k = K … 0
dự đoán     = argmax_c p_0(c | g₀)     (TIE nếu bằng nhau)
đầu ra      = phân phối p_0(·) + mức back-off chi phối + support
```

Siêu tham số duy nhất là `α` (và K), chọn trên validation. Trong P0: α = 8 trên val-A, với lưới {0.5, 2, 8, 32}.

**Tính chất chính:**
1. **Không còn `UNKNOWN`.** Phá được trần f ≈ 86.65% của mọi mô hình per-region dưới V0.
2. **Mô hình là count, tức sufficient statistics cộng được.**
   - Huấn luyện là MapReduce một lượt.
   - Gộp tháng và cập nhật tăng dần là phép cộng, nên phù hợp với streaming.
   - Có thể áp dụng recency decay cho dữ liệu cũ.
3. **Đầu ra xác suất** nên chấm được bằng log loss, Brier (proper scoring rules) và ECE.
4. **Diễn giải được.** Mỗi dự đoán kèm mức back-off và support.
5. **Không bị ảnh hưởng bởi lối tắt độ chính xác tọa độ (B5).** Tọa độ chỉ dùng để gán ô.

### 3.2 Vai trò của Hadoop / Spark / Hive

| Tầng | Vai trò |
|---|---|
| HDFS / Parquet trên Drive | Lưu raw, `task6` và `task10` của toàn bộ 6 tháng (~93M pickup) |
| YARN | Cấp phát tài nguyên cho Spark executors và MapReduce job. Giữ nguyên hạ tầng V2 |
| Spark (batch) | **Huấn luyện:** `groupBy(month, level, cell, label).count()` cho K + 1 mức. **Suy luận:** join theo khóa ô. **Đánh giá:** metric phân tầng, cluster bootstrap |
| Hadoop MapReduce | Bản cài đặt đối chứng của cùng job đếm, phục vụ benchmark MR vs Spark |
| Hive | External tables `hsb_counts` (partition `month`, `level`) và `hsb_predictions`. Phục vụ truy vấn SQL cho phân tích và demo |
| Structured Streaming (bổ trợ) | Phát lại tháng 9 như luồng sự kiện để cập nhật count. Đo freshness và throughput |

### 3.3 Đóng góp so với paper

1. **Đặt lại bài toán:**
   - Paper: phân lớp per-region bằng LR (lat, lon).
   - Đề xuất: ước lượng phân phối phân cấp có calibration.
   - Lý do: B1 cho thấy (lat, lon) trong ô không mang thêm thông tin [E].
2. **Shrinkage phân cấp** xử lý cold-start/sparsity. Đây là nguồn chính của sai số dưới metric V2 (P0 [E]).
3. **Kiến trúc aggregation cộng được, streaming-ready.** Thời gian huấn luyện và độ trễ suy luận được đo, không chỉ nêu.
4. **Protocol có pre-registration, kiểm soát leakage, test-reuse và imbalance.**
5. **Kết quả âm có giá trị.** Có bằng chứng định lượng rằng đổi classifier (Exp E) và thêm thời gian (P0) **không** cải thiện primary metric. Điều này giúp tránh hướng cải tiến "mặc định".

**Lưu ý về tính mới:** additive smoothing, hierarchical back-off, quadtree và mô hình dựa trên count đều là kỹ thuật đã biết [G]. Đóng góp nằm ở việc **chẩn đoán đúng nút thắt bằng bằng chứng và áp dụng có kiểm định đầy đủ** cho bài toán này. Không trình bày đây là một thuật toán hoàn toàn mới.

---

## 4. Evaluation Protocol mới (pre-registered)

### 4.1 Cố định

- **Dữ liệu:** `data/features/task10`, fingerprint `f6cb238a…`, 4–9/2014, toàn bộ (không lấy mẫu).
- **Timestamp:** join `processed/task6.pickup_datetime` theo `record_id`, 1:1. P0 kiểm tra: 0 giá trị thiếu trên 12,956,743 dòng của tháng 4.
- **Region:** `region_id` của V2. **Nhãn:** {yellow 0, green 1, uber 2}.
- **Split:** giữ nguyên split của V2 (80/20 theo tháng, grouped theo `duplicate_group_id`, seed 2026) và hai subset `fit`/`validation`. Seed 2026.
- **Khóa protocol:** trước khi chạm T1/T2 phải sinh `configs/hsb_protocol_lock.json`, gồm:
  - SHA-256 của config và code.
  - Giá trị α, K.
  - Danh sách tối đa **3** cấu hình được chấm: HSB chính, HSB + khung giờ (D8) và comparator D7.
- Mọi ablation khác **chỉ chạy trên validation**.

### 4.2 Ba tầng dữ liệu: xử lý việc official test đã bị quan sát nhiều lần

| Tầng | Dữ liệu | Dùng để | Ghi chú |
|---|---|---|---|
| **Dev** | `fit` / `validation` của từng tháng; chia validation 50/50 (val-A chọn, val-B ước lượng) | Mọi quyết định (α, K, thứ tự back-off, decision rule) | Đúng như P0 |
| **T1: Comparability** | Official test (20%/tháng) | **Chỉ** để đặt cạnh V2 (59.6361 / 91.4734) với cùng metric và cùng population. Chấm **1 lần** sau khi khóa | Gắn nhãn "re-used test, non-confirmatory alone". Rủi ro adaptive overfitting thấp vì: (i) không quyết định nào của HSB được chọn trên test; (ii) test lớn (~18.6M pickup, ~45k region/tháng); (iii) Recht et al. 2019 và Roelofs 2019 cho thấy test dùng lại ít gây overfitting thích nghi [G]. Nhưng thiết kế của HSB được gợi ý một phần từ các phân tích trên test trong chặng điều tra (Exp A, C), nên **T1 đơn lẻ không đủ để kết luận** |
| **T2: Temporal-forward confirmatory** | Fit trên **train split 4–8/2014**, chấm trên **train split 9/2014** (~12.4M pickup) | Kiểm định khẳng định và tổng quát hóa sang tháng tương lai. Đây cũng là kịch bản của demo | Phần này chưa từng được dùng để chọn phương pháp. Exp F/H chỉ tính *train accuracy* tổng hợp của baseline trên đó: lộ thông tin rất nhẹ, khai báo minh bạch. Comparator V2: các mô hình V2 tháng 8 hiện có, áp sang tháng 9 (không huấn luyện lại). Có thêm biến thể HSB "chỉ dùng tháng 8" để cân bằng lượng dữ liệu |
| (Tùy chọn) **T3: External** | 1–6/2015 ở mức taxi zone (TLC `PULocationID`; Uber FOIL 2015 `locationID`) | Validity trên dữ liệu hoàn toàn chưa chạm | Khác độ phân giải và có shift lớn. Không thuộc tiêu chí chính |

**Tiêu chí công nhận (pre-registered):**
- **Primary:** Δ = Mean Region Accuracy(HSB) − (V2), đúng định nghĩa V2: mọi test region, `UNKNOWN`/`TIE` = sai, trung bình 6 tháng (T1) hoặc tháng 9 (T2).
- **Công nhận khi:** Δ > 0 với cận dưới 95% CI > 0 ở **cả T1 và T2**.
- **Ý nghĩa thực tiễn:** Δ ≥ +1.0 pp.
- Chỉ đạt T1 thì kết luận "chưa khẳng định".
- **Kỳ vọng từ P0:** khoảng +5…+7 pp. Chỉ để tham khảo, **không phải mục tiêu**, và không được chỉnh protocol để đạt.

### 4.3 Metrics (chốt trước)

| Loại | Metric | Lý do |
|---|---|---|
| **Primary** | Mean Region Accuracy (định nghĩa V2) | Liên tục với 59.6361% |
| Secondary: chất lượng | Pickup accuracy (so với 91.4734%) | Mốc thứ hai |
| | **Balanced accuracy**, **macro-F1**, recall green/Uber | B7: recall Uber ≈ 3–4% |
| | **Log loss**, **Brier** (strictly proper; Gneiting & Raftery 2007), **ECE** (Guo et al. 2017) | Đầu ra xác suất |
| | Coverage (tỷ lệ region/pickup khác `UNKNOWN`) | Đo trực tiếp B2 |
| | Mean region accuracy **theo support bin** (n_train = 0, 1–4, 5–49, 50–499, ≥ 500) và trên trained regions | B4. Tách lợi ích cold-start khỏi lợi ích ở ô dày |
| | Dominant-region agreement | Giữ từ V2 |
| Secondary: hệ thống | Thời gian huấn luyện end-to-end và theo stage; batch throughput; online latency p50/p95/p99; streaming freshness; scalability (§4.7) | Yêu cầu bắt buộc |

**Thống kê:**
- 95% CI của Δ bằng **paired cluster bootstrap theo region** (B = 1000, seed 2026).
- McNemar ở mức pickup chỉ để tham khảo.
- Các secondary metric được điều chỉnh bội bằng Holm–Bonferroni.

### 4.4 Chống overfitting khi chọn mô hình

- Không gian siêu tham số nhỏ, khai báo trước:
  - α ∈ {0.5, 2, 8, 32}.
  - K ∈ {4, 6}.
  - Thứ tự back-off (với D8): thời gian trước hoặc không gian trước.
  - Lược đồ khung giờ ∈ {5 × 2, 24 × 2}.
- Chọn trên val-A, báo cáo val-B.
- T1/T2 không dùng cho bất kỳ lựa chọn nào.

### 4.5 Kiểm soát leakage

| Rủi ro | Biện pháp |
|---|---|
| Test lọt vào count | Count cho T1 chỉ lấy từ train split. Kiểm tra tự động: giao giữa `record_id` / `duplicate_group_id` của nguồn count và tập chấm phải = 0 |
| Leakage thời gian | T1: chỉ dùng tháng ≤ m. T2: loại mọi dữ liệu tháng 9 khỏi count |
| Bản ghi trùng | Giữ grouping `duplicate_group_id` của V2 |
| Lối tắt độ chính xác tọa độ (B5) | HSB chỉ dùng chỉ số ô. Comparator D1/D7 phải làm tròn tọa độ về 4 chữ số. Kiểm thử thêm jitter < 5e-5° rồi xác nhận metric không đổi |
| Spatial autocorrelation | Random split để ô lân cận nằm ở cả train và test (Roberts et al. 2017). Bổ sung **spatial block hold-out** trên validation (giữ lại cả khối 1.6 km) làm robustness check |
| Imbalance | Primary dùng argmax. Thêm điểm vận hành phụ "prior-corrected / cost-sensitive" chọn trên validation cho balanced accuracy, báo cáo riêng |

### 4.6 Ablation (trên validation; cấu hình khóa chạy thêm trên T1/T2)

| ID | Cấu hình | Câu hỏi |
|---|---|---|
| A0 | V2 (dự đoán có sẵn / tái tính) | Mốc |
| A1 | Regional majority | V2 ≈ majority? |
| A2 | Majority + Dirichlet về global prior, không phân cấp | Lợi ích riêng của smoothing |
| A3 | **HSB** (quadtree back-off) | Lợi ích phân cấp |
| A4 | HSB + khung giờ (D8) | Lợi ích thời gian (P0: ≈ 0 trên primary) |
| A5 | Khung giờ không có phân cấp | Tương tác |
| A6 | Cây cha H3 thay quadtree, **vẫn chấm trên `region_id` V2** | Biểu diễn không gian |
| A7 | Gộp các tháng trước ± recency decay | Lợi ích dữ liệu lịch sử |
| A8 | **D7:** LightGBM/Spark GBT trên (lat4, lon4, hour, dow) + count features phân cấp (out-of-fold) | Comparator ML mạnh, tương đương A3 của đề xuất cũ |
| A9 | Độ nhạy α, K | Độ bền vững |

### 4.7 Phân tích lỗi và benchmark hệ thống

**Phân tích lỗi:**
- Theo support bin, borough / taxi zone, khung giờ, vùng hạn chế của green cab (Manhattan dưới E 96th / W 110th, sân bay) và mức back-off.
- Confusion matrix, bản đồ lỗi, và các ca sai điển hình.

**Benchmark** (ghi rõ VM, core, RAM, phiên bản Spark/Hadoop, executor; 3 lần/mức; báo cáo median và IQR; bỏ warm-up):

1. **Execution time:**
   - End-to-end và theo stage.
   - V2 (~134k LR) so với HSB (aggregation).
   - MapReduce so với Spark trên **cùng job đếm HSB**, ở 25/50/75/100% dữ liệu.
2. **Latency:**
   - Online single-query qua API: p50/p95/p99, cold và warm tách riêng.
   - Batch scoring: số pickup/s.
   - P0 đo lookup in-process 0.26 µs/truy vấn; đây chưa phải latency API.
3. **Scalability:**
   - Data scaling: 1/8 → 6 tháng.
   - Core scaling: 1/2/4/8.
   - Báo cáo speedup, efficiency và chỉ số **COST** (McSherry et al. 2015) so với bản đơn luồng.
4. **Streaming:** throughput và end-to-end latency (`output_ts − ingest_ts`) khi phát lại tháng 9.

**Giới hạn khai báo trước:**
- Hạ tầng là **một VM Colab (pseudo-distributed)**, không suy rộng sang cluster nhiều node.
- Session mặc định là *Standard*. Benchmark chính thức phải cố định một shape (High-RAM) và ghi lại.

---

## 5. Diễn giải yêu cầu "rich" của giảng viên (chưa rõ: cần hỏi lại)

| Cách hiểu | Ý nghĩa trong đồ án Big Data | Đáp ứng với chi phí thấp |
|---|---|---|
| R1. Rich **nội dung** | Phân tích sâu nhiều góc: dữ liệu, hệ thống, thuật toán, hạn chế, kết quả âm | §1–§4 vốn đã yêu cầu nhiều góc |
| R2. Rich **trực quan** | Nhiều hình: bản đồ, biểu đồ, sơ đồ kiến trúc | Bản đồ phân phối dịch vụ, bản đồ mức back-off và lỗi, biểu đồ scalability |
| R3. Rich **bằng chứng / tái lập** | Log, artifact, cấu hình, phụ lục, mã nguồn | Manifest SHA-256 (đã có), protocol lock, phụ lục |
| R4. Rich **media / tương tác** | Kèm demo, video, notebook/HTML tương tác | Demo web, video ngắn, notebook |
| R5. **Định dạng** (RTF, hoặc văn bản có định dạng phong phú) | Yêu cầu kỹ thuật về file | Xuất DOCX/PDF từ cùng nguồn |

**Khuyến nghị:** hỏi lại giảng viên một câu ngắn. Trong lúc chờ, đáp ứng đồng thời R1–R4 vì chi phí biên thấp; R5 xử lý ở khâu xuất file.

---

## 6. Kiểm định sơ bộ Exp P0 (đã chạy 2026-12-13)

### 6.1 Thiết kế

**Lý do:** cần kiểm nhanh hai giả thuyết trước khi chốt hướng.
- H-B2: back-off phân cấp cải thiện primary metric chủ yếu nhờ cold-start.
- H-B3: khung giờ mang thêm thông tin ngoài region.

**Thiết kế:**
- Tháng 4/2014, **chỉ train split** của task10: fit 10,365,242 → validation 2,591,501. **Test không bị chạm.**
- Validation chia ngẫu nhiên 50/50 theo pickup (seed 2026): val-A để chọn α, val-B để báo cáo.
- Proxy của V2 là regional majority. Trên dữ liệu held-out, V2 ≈ majority trong khoảng ≤ 0.26 pp (Exp E).
- Timestamp join từ `task6`: 0 dòng thiếu.

**Môi trường:**
- Colab `taxi-research`, CPU Standard.
- Toàn bộ thời gian chạy 168 s, gồm cả đọc dữ liệu từ Drive.

**Artifacts:**
- `experiments/improvement_research_20261213/expP0_feasibility_2014-04.json`.
- Script: `experiments/improvement_research_20261213/scripts/expP0_improvement_feasibility.py`. Bản local: `investigation_artifacts/scripts/`.

### 6.2 Kết quả trên val-B

| Mô hình | Mean region acc | Pickup acc | Balanced acc | Recall Y / G / U | Log loss | Brier |
|---|---|---|---|---|---|---|
| M0 Regional majority (proxy V2) | 65.356 | 92.619 | 59.61 | 97.43 / 78.10 / 3.30 | — | — |
| **M1 HSB, spatial, α = 8** | **72.197** | 92.755 | 60.08 | 97.48 / 79.10 / 3.66 | 0.2074 | 0.1103 |
| M2 HSB + khung giờ (5 × 2), α = 8 | 71.994 | 92.929 | 60.24 | 97.69 / 78.61 / 4.42 | 0.2049 | 0.1081 |

**α trên val-A (mean region accuracy):**
- M1: 0.5 → 71.19; 2 → 71.40; 8 → 71.64; 32 → 71.12.
- M2: 70.60 / 70.96 / 71.76 / 70.72.
- Kết quả ổn định trong một biên độ hẹp.

### 6.3 Phân rã M1 − M0 theo support của fit (val-B, 19,141 region)

| n_fit | Số region | M0 | M1 | Đóng góp vào Δ (pp) |
|---|---|---|---|---|
| 0 (cold-start) | 1,482 | 0.00 | 59.74 | **+4.63** |
| 1–4 | 2,982 | 61.04 | 67.96 | +1.08 |
| 5–49 | 7,552 | 66.15 | 68.86 | +1.07 |
| 50–499 | 4,087 | 72.36 | 72.69 | +0.07 |
| ≥ 500 | 3,038 | 90.07 | 90.07 | 0.00 |
| **Tổng** | | 65.36 | 72.20 | **+6.84** |

### 6.4 Thông tin của thời gian (Q3, trên fit, các region có n_fit ≥ 50)

- H(label | region) = 0.2845 bit.
- H(label | region, khung giờ) = 0.2673 bit, tức −6%. Plug-in estimate thiên lệch có lợi cho khóa mịn hơn, nên con số thật còn nhỏ hơn.
- Tỷ phần Uber theo giờ: 1.5–6.2%. Green: 4.8–12.5%.
- Giờ được lấy trực tiếp từ `pickup_datetime` của task6. **Chưa kiểm tra lại múi giờ.** Chỉ dùng biên độ, không dùng cho khẳng định về giờ cao điểm.

### 6.5 Diễn giải

- **H-B2: ủng hộ [E].**
  - +6.84 pp; 68% phần tăng đến từ cold-start, 31% từ ô thưa, ≈ 0 ở ô dày.
  - Đúng cơ chế dự kiến, không phải hiện tượng ngẫu nhiên ở ô dày.
- **H-B3: không ủng hộ cho primary metric [E].**
  - Thời gian làm thay đổi xác suất (log loss, Brier tốt hơn một chút) nhưng hiếm khi đổi lớp đa số.
  - Đồng thời, việc chia nhỏ thêm theo thời gian làm tăng độ thưa.
  - Vì vậy thời gian bị hạ xuống thành ablation, và đề xuất cũ "RF + feature thời gian" không có cơ sở làm hướng chính.

### 6.6 Giới hạn của P0

- Một tháng, chỉ trên validation, với proxy majority thay cho LR V2 thật.
- M0 trên validation (65.36) không cùng population với V2 trên test tháng 4 (63.76), nên **không** được so trực tiếp với 59.6361.
- α được chọn trên val-A và báo cáo trên val-B, nhưng thiết kế M1/M2 đã được định hướng từ các chặng trước.
- Đây là kiểm định khả thi, **không phải kết quả cải tiến chính thức**.

---

## 7. Rủi ro và giới hạn

1. **Mức Δ trên T1/T2 có thể khác P0.** Tỷ lệ region cold-start ở test và ở tháng 9 khác validation tháng 4.
   - Ở T2, tỷ lệ cold-start có thể **cao hơn** vì xuất hiện ô mới. Gộp nhiều tháng sẽ giảm tỷ lệ này.
   - Phải báo cáo trung thực, kể cả khi không đạt tiêu chí.
2. **Nếu HSB thắng chủ yếu nhờ cold-start, đó là cải tiến về cách xử lý thiếu dữ liệu.** Không phải "mô hình phân lớp tốt hơn" ở ô dày (≥ 500: không đổi). Phải phát biểu đúng như vậy.
3. **Không còn dữ liệu 2014 hoàn toàn chưa chạm.** T2 chỉ "gần như mới".
4. **Scalability chỉ đo được trong một VM.**
5. **Lớp Uber gần như không bao giờ chiếm đa số** (recall ≈ 3–4%). Giá trị thực tiễn cho Uber nằm ở phân phối xác suất, không ở argmax. Demo và báo cáo nên hiển thị xác suất.

---

## 8. Tài liệu tham khảo

**Bài toán và dữ liệu:**
1. Sun, H., Hu, S., McIntosh, S., Cao, Y. (2018). Big Data Trip Classification on the New York City Taxi and Uber Sensor Network. *Journal of Internet Technology* 19(2), 591–598, doi:10.3966/160792642018031902027.
2. Poulsen, L. K., Dekkers, D., Wagenaar, N., Snijders, W., Lewinsky, B., Mukkamala, R. R., Vatrapu, R. (2016). Green Cabs vs. Uber in New York City. *IEEE International Congress on Big Data*, doi:10.1109/BigDataCongress.2016.35.
3. Toman, P., Zhang, J., Ravishanker, N., Konduri, K. C. (2020). Spatiotemporal analysis of ridesourcing and taxi demand by taxi zones in New York City. arXiv:2008.00568.
4. Correa, D., Moyano, C. (2023). Analysis & Prediction of New York City Taxi and Uber Demands. *Journal of Applied Research and Technology* 21(5), 886–898, doi:10.22201/icat.24486736e.2023.21.5.2074.
5. FiveThirtyEight, `uber-tlc-foil-response` (Uber 2014 lat/lon; 2015 `locationID`). NYC TLC Trip Record Data.

**Mô hình hóa không gian–thời gian và smoothing:**

6. Micci-Barreca, D. (2001). A preprocessing scheme for high-cardinality categorical attributes in classification and prediction problems. *SIGKDD Explorations* 3(1), 27–32.
7. Brodsky, I. (2018). H3: Uber's Hexagonal Hierarchical Spatial Index. Uber Engineering Blog.
8. Zhang, J., Zheng, Y., Qi, D. (2017). Deep Spatio-Temporal Residual Networks for Citywide Crowd Flows Prediction. *AAAI*.
9. Li, Y., Yu, R., Shahabi, C., Liu, Y. (2018). Diffusion Convolutional Recurrent Neural Network: Data-Driven Traffic Forecasting. *ICLR*.

**Hệ thống:**

10. Armbrust, M. et al. (2018). Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark. *SIGMOD*, 601–613, doi:10.1145/3183713.3190664.
11. Zaharia, M. et al. (2016). Apache Spark: A Unified Engine for Big Data Processing. *Communications of the ACM* 59(11).
12. McSherry, F., Isard, M., Murray, D. G. (2015). Scalability! But at what COST? *HotOS XV*.

**Đánh giá:**

13. Roberts, D. R. et al. (2017). Cross-validation strategies for data with temporal, spatial, hierarchical, or phylogenetic structure. *Ecography* 40, 913–929.
14. Recht, B., Roelofs, R., Schmidt, L., Shankar, V. (2019). Do ImageNet Classifiers Generalize to ImageNet? *ICML*, PMLR 97:5389–5400.
15. Roelofs, R. (2019). *Measuring Generalization and Overfitting in Machine Learning* (ch. 4: meta-analysis of overfitting). UC Berkeley EECS-2019-102.
16. Dwork, C., Feldman, V., Hardt, M., Pitassi, T., Reingold, O., Roth, A. (2015). The reusable holdout: Preserving validity in adaptive data analysis. *Science* 349(6248).
17. Gneiting, T., Raftery, A. E. (2007). Strictly proper scoring rules, prediction, and estimation. *JASA* 102(477).
18. Guo, C., Pleiss, G., Sun, Y., Weinberger, K. Q. (2017). On Calibration of Modern Neural Networks. *ICML*.

**Ghi chú nguồn:**
- Các nguồn 2, 3, 4, 6, 7, 8, 10, 13, 14, 15, 16 và 18 đã được kiểm tra metadata qua tra cứu web ngày 2026-12-13.
- Metadata của nguồn 1 lấy từ `docs/paper_review.md`.
- Các nguồn 9, 11, 12 và 17 là tài liệu kinh điển, trích theo hiểu biết đã có; **chưa kiểm tra lại full text trong phiên này**.
- `docs/paper_review.md` chỉ được dùng làm tham khảo (§2.3).
