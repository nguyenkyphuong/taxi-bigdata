# B5 — Ablation trên validation (Dev)

**Ngày:** 2026-12-13. **Protocol:** `docs/hsb_protocol.md` v1.0 (§4.6, §7, §8).
**Phạm vi:** chỉ dùng Dev (fit → validation, 6 tháng 4–9/2014). **Official test và T2 chưa được chạm.**
**Cách chọn:** mỗi ablation chọn α (và num_leaves với A8) trên **val-A**. Số liệu báo cáo trên **val-B**, là trung bình không trọng số của 6 tháng. CI 95% tính bằng paired cluster bootstrap theo region, stratified theo tháng, B = 1000, seed 2026.

**Nguồn số liệu (SHA-256 ghi trong `progress.md`):**
- `reports/hsb/dev_selection_report.json`, `dev_selection.csv` (B4).
- `reports/hsb/ablation_validation.json`, `ablation_validation.csv` (A2, A5, A6, A7, A9, R1).
- `reports/hsb/ablation_A8_lightgbm.json` (A8).

## 1. Kết quả chính (val-B, mean region accuracy, %)

| ID | Cấu hình | MRA | Δ so với A3 (pp) [CI 95%] | Pickup acc | Balanced acc | Macro-F1 | Recall Uber | Log loss |
|---|---|---|---|---|---|---|---|---|
| A1 | Regional majority (proxy V2) | 61.97 | −7.82 [−7.99, −7.66] | 91.17 | 61.15 | 60.30 | 5.63 | — |
| A2 | Smoothing phẳng về global prior (α 0.5) | 67.01 | −2.78 [−2.95, −2.62] | 91.28 | 61.27 | 60.30 | 5.63 | 0.250 |
| **A3** | **HSB quadtree (α 8, K 6)** | **69.79** | — | 91.34 | 61.74 | 60.72 | 6.24 | 0.247 |
| A4 | HSB + khung giờ (tb10, time-first, α 8, K 6) | 70.33 | +0.53 [+0.46, +0.60] | 91.54 | 62.09 | 61.77 | 7.70 | 0.242 |
| A5 | Khung giờ, không phân cấp (α 0.5) | 60.76 | −9.04 [−9.29, −8.78] | 91.26 | 60.13 | 60.41 | 6.25 | 0.256 |
| A6 | Cây cha H3 r9→r5 (α 8), chấm trên region V2 | 67.97 | −1.83 [−1.99, −1.69] | 91.31 | 61.43 | 60.23 | 5.37 | 0.248 |
| A7 | Gộp các tháng trước, không decay (α 8) | 69.78 | −0.01 [−0.15, +0.13] | 91.32 | 60.92 | 59.81 | 4.66 | 0.248 |
| A7′ | Gộp các tháng trước, decay 0.5/tháng (α 8) | 70.18 | +0.38 [+0.28, +0.48] | 91.35 | 61.42 | 60.37 | 5.57 | 0.247 |
| A8 | LightGBM (lat4, lon4, hour, dow + count features HSB OOF), num_leaves 127 | **71.67** | **+1.87 [+1.73, +2.02]** | 91.70 | 62.54 | 62.43 | 8.46 | 0.235 |

- **A9 (độ nhạy):** trên lưới α ∈ {0.5, 2, 8, 32} × K ∈ {4, 6}, MRA của A3 trên val-B dao động 68.28–69.79 (biên 1.51 pp). K = 6 tốt hơn K = 4 ở mọi α.
- **A3 so với A1:** +7.82 pp [7.66, 7.99]. Phân rã theo support của nguồn count (trung bình theo tháng):
  - n = 0: +5.31 pp.
  - n = 1–4: +1.42 pp.
  - n = 5–49: +1.04 pp.
  - n = 50–499: +0.06 pp.
  - n ≥ 500: +0.00 pp.
  - Vậy H2 được ủng hộ trên Dev: lợi ích đến từ các ô thưa và chưa thấy.

## 2. Kiểm tra độ bền

- **R1, spatial block hold-out:** bỏ cả khối 1.6 km (16 × 16 ô) khỏi nguồn count, chia 5 fold, chỉ chấm trong khối bị bỏ. Kết quả trên val-B:
  - A3: 62.21.
  - A2: 42.29.
  - Majority: 0.00 (mọi region đều cold-start).
  - Δ A3 − A2 = +19.92 [19.61, 20.28].
  - Nghĩa là phân cấp vẫn cho dự đoán có ích ở vùng hoàn toàn chưa có dữ liệu.
- **A8, jitter tọa độ** (|ε| < 5e-5° trên val-B): MRA thay đổi tối đa 0.0005 pp/tháng, đạt yêu cầu ≤ 0.1 pp. A8 không dựa vào lối tắt độ chính xác tọa độ.
- **Đối chiếu cài đặt (B4):** Spark SQL và NumPy trùng tuyệt đối (24,352 ô, |Δp| = 0). Mức tham chiếu A3 tái tính trong script A8 ra đúng 69.7937, khớp B4.

## 3. Trả lời câu hỏi của từng ablation

| Câu hỏi | Trả lời trên Dev |
|---|---|
| V2 có xấp xỉ majority không? (A1) | Trên Dev, majority = 61.97. So với V2 thật sẽ làm ở T1/T2 |
| Riêng smoothing đã đủ chưa? (A2) | Chưa. Smoothing phẳng đã +5.04 so với majority, nhưng phân cấp thêm +2.78 |
| Quadtree hay H3? (A6) | Quadtree thẳng hàng với lưới V2 tốt hơn H3 1.83 pp |
| Thời gian có giúp không? (A4/A5) | Chỉ giúp **khi đặt sau** chuỗi không gian (A4: +0.53, dưới SESOI 1.0). Không có phân cấp (A5) thì −9.0 vì quá thưa |
| Dữ liệu lịch sử có giúp không? (A7) | Chỉ giúp khi có decay (+0.38). Gộp đều thì không (−0.01) |
| Comparator ML mạnh có vượt HSB không? (A8, H4) | **Có, trên Dev.** +1.87 pp; xác suất tốt hơn (log loss 0.235 so với 0.247) và recall Uber cao hơn (8.5 so với 6.2). **H4 bị bác bỏ trên Dev** |

## 4. Diễn giải và giới hạn

1. **A8 không độc lập với HSB.** A8 dùng chính xác suất chuỗi HSB (OOF) làm feature, cộng thêm tọa độ 4 chữ số và giờ/thứ. Vì vậy nên hiểu A8 là **HSB + LightGBM stacking**, không phải đối thủ thay thế HSB. Phần +1.87 pp đến từ tương tác không gian–thời gian và vị trí trong ô mà HSB đếm thuần không biểu diễn được.
2. **Chi phí khác nhau vài bậc.**
   - HSB: một job aggregation Spark, 252 s cho toàn bộ 18 nguồn count, tức 74.4M dòng train.
   - A8: 230–360 s **mỗi tháng** cho riêng một nguồn count, trên mẫu 5M dòng. Chưa tính bước tạo feature OOF.
   - Benchmark chính thức để ở Phase D.
3. **Kết quả Dev không phải kết quả cải tiến chính thức.** H1 (HSB so với V2) chỉ được kiểm định ở T1/T2 sau khi khóa (B6).
4. **A4 khác P0.** P0 dùng giờ UTC (lệch 4 h, xem `progress.md` B2) và chỉ có thứ tự space-first. Với giờ NYC đúng và thứ tự time-first, khung giờ cho +0.53 pp. Kết luận "thời gian ≈ 0" của P0 được thay bằng kết quả này.

## 5. Đề xuất cho B6 (owner quyết định)

Theo protocol §10, có đúng 3 cấu hình được chấm ở T1/T2:

| Cấu hình | Thiết lập | Vai trò |
|---|---|---|
| **A3 HSB** | α 8, K 6 | **H1 (confirmatory)** |
| A4 | α 8, K 6, tb10, time-first | Secondary |
| A8 | num_leaves 127, lr 0.1, early stopping trên val-A, mẫu 5M/tháng | Secondary |

**Khuyến nghị: giữ A3 là H1, đúng như pre-registration.**
- Lý do: mô hình đơn giản, diễn giải được, huấn luyện bằng một lượt aggregation, và tra cứu O(1).
- A8 được báo cáo ngang hàng như một "hybrid" có độ chính xác cao hơn trên Dev.
- Nếu owner muốn đổi H1 sang A8, đó là một deviation và phải được ghi trước khi lock.
