# Review diễn giải kết quả C1/C2 — ChatGPT (owner gửi, 2026-12-13)

Đầu vào: `reports/hsb/c_results.json` (sha dc87c38c…), `docs/hsb_protocol.md` v1.1. Tóm tắt do agent ghi lại từ câu trả lời owner dán vào.

- **Verdict:** giữ nguyên H1 CONFIRMED; định vị đóng góp là xử lý dữ liệu thưa và cold-start, không tuyên bố vượt trội toàn diện.
- H1 chỉ xác nhận cải thiện MRA trên hai đánh giá hồi cứu đã khóa; chưa đủ để khẳng định tổng quát hóa sang tương lai.
- Macro-F1 (−1.60 / −1.48 pp) và Uber recall (−2.83 / −2.77 pp) giảm có ý nghĩa sau Holm → phải công bố thẳng là **hạn chế đáng kể** về lớp thiểu số, không gọi là đánh đổi nhỏ.
- Cold-start: 91.8% (T1) và 93.0% (T2) của Δ đến từ region V2 trả UNKNOWN; trên region V2 có dự đoán vẫn tăng 0.83 / 1.77 pp (covered MRA).
- Câu đề xuất cho báo cáo: kết quả ủng hộ H1 theo protocol đăng ký trước; đóng góp chính là cold-start nhờ thông tin không gian phân cấp; Macro-F1/Uber recall giảm cho thấy cân bằng lớp còn hạn chế; cải thiện lớp thiểu số là hướng tiếp theo.

Agent: đồng ý toàn bộ; dùng làm khung cho chương Kết quả/Thảo luận.
