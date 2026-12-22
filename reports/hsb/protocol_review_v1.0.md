# Review độc lập — docs/hsb_protocol.md v1.0 (SHA-256 1a4555b3e228a4f3348e5119b24a3c00790d5bbd94e71f884ef88f01292a042b)

Ngày: 2026-12-13. Gửi qua Chrome (tài khoản web của owner), file protocol đính kèm nguyên bản.
- **ChatGPT** (vai: statistical reviewer) — hội thoại "Review thống kê HSB", https://chatgpt.com/c/6b1e759c-ee68-83ec-a63f-8f1cceb7901f
- **Gemini** (vai: consistency/executability reviewer) — hội thoại "Review Giao Thức HSB", https://gemini.google.com/app/7575e5ff890650f4

File này là **tóm tắt do agent viết** từ hai câu trả lời (không phải bản sao nguyên văn); bản gốc nằm trong hai hội thoại trên. Ý kiến reviewer là đầu vào, không phải bằng chứng; mỗi điểm được agent đánh giá lại ở cột "Triage".

## Verdict

| Reviewer | Verdict |
|---|---|
| Gemini | **Lock sau sửa nhỏ** (lên v1.1 rồi B6); 3 blocker |
| ChatGPT | **MAJOR REVISION — có thể khắc phục**: không lock v1.0; lock v1.1 sau khi sửa. Không cần đổi thuật toán, MRA, SESOI hay config A3/A4; không cần chạy lại Dev |

## Gemini — tính nhất quán / thực thi

| # | § | Mức | Vấn đề | Đề xuất |
|---|---|---|---|---|
| G1 | §10↔§4.1 | blocker | Lock "đúng 3 config" nhưng T2 có biến thể bắt buộc Aug-only → guard có thể chặn | Liệt kê rõ các run T1 (A3, A4, A8) và T2 (A3/A4/A8 gộp 4–8 + A3 Aug-only) |
| G2 | §8 | blocker | A8 early stopping trên val-A không tồn tại ở T1/T2; "LightGBM hoặc Spark GBT" là 2 engine | Chốt LightGBM; T1/T2 dùng số vòng cố định từ Dev (best_iteration) |
| G3 | §3.1 | blocker | Công thức A4 space-first/time-first chưa tường minh (prior p(c\|τ), α dùng chung?) | Viết 2 công thức đệ quy |
| G4 | §6.2 | nên sửa | Bảng quyết định chồng lấn (vd T1 dương + T2 âm ⇒ vừa NOT CONFIRMED vừa NEGATIVE) | Ma trận 3×3 |
| G5 | §1/§10 | nên sửa | Thiếu bảng định nghĩa A1–A9 | Thêm bảng |
| G6 | §5.2 | nên sửa | Họ Holm chưa nói rõ cặp so sánh | Holm chỉ cho A3 vs V2; H3/H4 exploratory |
| G7 | §7.2 | nên sửa | Tie-break mơ hồ: "< 0.01 pp" so với ai; "α gần 8" tuyến tính hay log | Lọc MRA ≥ max − 0.01; dùng \|log2(α/8)\|, hòa → α nhỏ hơn |
| G8 | §3.1↔§9.2 | nên sửa | TIE so sánh float64 chính xác có thể lệch JVM vs NumPy | Ngưỡng hòa hoặc nới §9.2 |
| G9 | §5.3 | nên sửa | Support bin trên T1: tính theo tháng rồi trung bình, hay gộp? | Theo tháng rồi trung bình (khớp §5.1) |
| G10 | §10 | nên sửa | t1_access.json phải ghi STARTED **trước** khi tính metric; không in metric ra stdout | Theo đề xuất |
| G11 | §10 | nên sửa | Lock thiếu SHA của script runner T1/T2 và artifact V2 | Bổ sung |
| G12 | — | nên sửa | Chưa có deviation policy/file chuẩn; chưa có quy trình khi job crash | `reports/hsb/deviations.md`; tách inference (chạy lại được) và evaluation (kích hoạt one-look) |
| G13 | §2, §4.1, §9.2 | nhỏ | FLOOR cho tọa độ âm; giải thích vì sao T2 chấm trên train tháng 9; tên metric cho 59.6361/91.4734; "đáy 3–6 h" thành assert; đường dẫn Exp E | Theo đề xuất |

## ChatGPT — thống kê

Lượt 1 bị ngắt ở §4.3; lượt 2 (agent yêu cầu viết tiếp + cung cấp kết quả kiểm tra selection tháng 4–8) hoàn tất. **Lưu ý:** trong lượt 2 agent ghi nhầm "fit ≈ 59.5% train tháng 9"; đúng là ≈ 80% (59,514,545 / 74,385,047 = 0.800 trên toàn bộ dữ liệu), nên con số "~7.38 triệu" trong câu trả lời ChatGPT là sai (≈ 9.9 triệu). Kết luận của reviewer không phụ thuộc con số này.

| # | Mức | Vấn đề | Đề xuất |
|---|---|---|---|
| C1 | blocker | **Tháng 9 không còn untouched cho T2**: Dev chạy cả 6 tháng (val-A tháng 9 dùng để chọn config) mà T2 chấm trên train tháng 9 (fit ∪ validation) | Xác minh và xử lý trước lock |
| C2 | blocker | Bootstrap theo region coi region độc lập — bỏ qua spatial autocorrelation (HSB chia sẻ cell cha) và covariance giữa các tháng | Paired spatial block bootstrap (block = cell quadtree, kích thước chọn trên Dev), resample block **đồng bộ qua 6 tháng**; B = 10,000 |
| C3 | blocker | Bảng quyết định chồng lấn; "Δ ≥ 1 pp + cận dưới > 0" không chứng minh vượt SESOI | Tách *statistical superiority* (cận dưới > 0) và *practically meaningful* (cận dưới > +1 pp); ma trận 3×3, NEGATIVE ưu tiên |
| C4 | blocker | T2 comparator: HSB 5 tháng vs V2 1 tháng — lịch sử train không tương đương | (biến thể Aug-only đã có; cần làm rõ vai trò) |
| C5 | blocker | Lock chưa bao phủ đủ các experiment bắt buộc | (trùng G1) |
| C6 | nên sửa | H1 trên T1 và T2 là intersection–union test → không cần Holm giữa T1/T2; phải ghi rõ cần **cả hai** | Ghi rõ trong v1.1 |
| C7 | nên sửa | H2 "phần lớn" chưa định lượng | C_low = C_0 + C_1–4 + C_5–49 > 0.5·Δ, luôn báo cáo pp tuyệt đối |
| C8 | nhỏ | MRA là estimand cân bằng theo không gian, không phải accuracy một pickup ngẫu nhiên; tách coverage-gain (V2 UNKNOWN) và classification-gain; thêm valid_prediction_coverage | Câu diễn giải §5.1 + phân rã Δ |
| C9 | nên sửa | A8 dùng OOF feature HSB ⇒ là hybrid, không phải comparator độc lập; H4 dạng "không vượt" là lỗi absence-of-evidence | H4 exploratory: "learner mạnh trên OOF HSB feature có thêm lợi ích so với HSB không, và trade-off độ phức tạp"; A8-Raw tùy chọn |
| C10 | sau khi có thông tin bổ sung | Tháng 9: invariance check giảm đáng kể rủi ro; **chấp nhận có điều kiện** T2 primary trên fit tháng 9 | Gọi T2 là "locked retrospective temporal-transfer evaluation", không gọi là untouched holdout (fit tháng 9 từng là nguồn count Dev) |
| C11 | blocker | Comparator T2 không công bằng: HSB 4–8 vs V2 chỉ tháng 8 | **T2 primary = HSB Aug-only vs V2 Aug trên fit tháng 9**; HSB pooled 4–8 thành phân tích phụ; full train tháng 9 là sensitivity |
| C12 | nên sửa | val_half hash theo `record_id`, không theo `duplicate_group_id` → val-A và val-B có thể chung duplicate group | Kiểm tra giao dgid giữa val-A/val-B; nếu nhỏ ghi limitation |
| C13 | blocker (nếu chưa xác minh) | OOF của A8: global prior và mọi count phải loại fold giữ lại; A8 cần quy tắc refit (số vòng cố định từ Dev) | Kiểm tra + khóa |
| C14 | nên sửa | Spark GBTClassifier không hỗ trợ multiclass → fallback "Spark GBT" không hợp lệ | Khóa LightGBM |
| C15 | nên sửa | Holm: metric 4 gồm 2 recall → 7 so sánh/tier; cần cách tính p-value (bootstrap cùng block) | Như đề xuất; Holm theo tier không phải FWER toàn nghiên cứu |
| C16 | nên sửa | Aggregation của secondary metric (pooled hay trung bình tháng) chưa chốt; UNKNOWN/TIE vào mẫu số | Chốt |
| C17 | nên sửa | Access guard: state machine NOT_STARTED→RUNNING→COMPLETED/FAILED; ghi log trước khi đọc outcome; T1+T2 trong một batch | Như đề xuất |
| C18 | nên sửa | v1.1 là amendment sau Dev, trước evaluation — phải ghi đúng như vậy; lưu file sensitivity selection đầy đủ | dev_selection_sensitivity.json |

## Triage của agent (đề xuất cho v1.1)

**C1 (tháng 9) — xác nhận đúng, đã kiểm tra tác động.** T2 chấm trên `train` tháng 9, mà val-A tháng 9 (một nửa validation tháng 9) đã góp vào trung bình 6 tháng khi chọn config ở B4. Kiểm tra lại từ `reports/hsb/dev_selection.csv`: chọn chỉ trên val-A tháng 4–8 cho **cùng config** (A3 α 8, K 6; A4 α 8, K 6, tb10, time-first) — selection không phụ thuộc tháng 9. Đề xuất v1.1: ghi deviation, báo cáo T2 chính trên **fit tháng 9** (~80% train tháng 9, chưa từng là tập chấm ở Dev) và T2 trên toàn train tháng 9 như sensitivity. num_leaves của A8 cũng chọn trên val-A 6 tháng → ghi tương tự.

**Quyết định cần owner:** C11 đổi T2 primary từ "HSB gộp 4–8" sang "HSB chỉ tháng 8" — đây là thay đổi estimand của H1 so với v1.0 (có lý do: comparator công bằng). Agent khuyến nghị nhận.

Các điểm khác: nhận G1–G13, C3, C6–C10, C12–C18. C2 (block bootstrap): nhận làm **primary CI** với block level 4 (~1.6 km, khớp R1) đồng bộ qua tháng, B = 10,000; region bootstrap cũ thành sensitivity. Block size chốt trên Dev trước lock.
