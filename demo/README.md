# Demo HSB — bản đồ dịch vụ đón khách NYC 2014

## Chạy demo (không cần Hadoop)

```bash
cd taxi-research
python3 -m venv .venv && .venv/bin/pip install pyarrow pandas   # một lần
.venv/bin/python demo/server.py          # mở http://127.0.0.1:8765/
```

Cần mạng để tải Leaflet và nền bản đồ (unpkg, OpenStreetMap). Dữ liệu demo nằm trong `demo/data/`:
- `cube/source=t2aug/scheme=none/`: count cube HSB của train tháng 8/2014, bản trích từ Drive `models/hsb/hsb_counts` (đúng nguồn của T2).
- `regions_2014-04.json`: lớp bản đồ cho test tháng 4/2014 (thực tế / V2 / HSB), sinh bằng `build_demo_data.py`. Script kiểm tra rằng MRA tính lại khớp `reports/hsb/c_results.json` (V2 63.76%, HSB 70.48%).

API: `GET /predict?lat=&lon=` · `GET /suggest?lat=&lon=` (chế độ §6.1 của bài báo: 32 điểm trong 100 m, bỏ phiếu đa số) · `GET /regions` · `GET /health`.
`hsb_d_serve_ref.py` là bản sao nguyên văn của `src/hsb/hsb_d_serve.py`, tức dịch vụ đã đo độ trễ ở Phase D.

## Cập nhật luồng (Structured Streaming)

Bấm "Ô mới phát sinh tháng 9", rồi bấm "Chạy luồng". Trong khoảng 35 giây, 24 micro-batch (12,397,980 chuyến train tháng 9/2014) lần lượt được thả vào `demo/data/deltas/`. Server quét thư mục này mỗi 0.5 s và cộng số đếm vào count cube trong RAM, không huấn luyện lại và không khởi động lại. Điểm mẫu là ô cạnh bến phà St. George, Staten Island (40.643, −74.075): support tăng từ 0 lên 15, mức back-off chi phối giảm dần từ 3 xuống 0, và nhãn đổi từ uber (73.2%) sang green (90.2%). "Reset" đưa cube về tháng 8.

- Dữ liệu batch sinh bằng `demo/build_stream_demo_data.py` từ cube thật `source=t1_2014-09`. Cube đã gộp nên không còn thứ tự thời gian: số chuyến được chia ngẫu nhiên (seed cố định) vào 24 batch, và tổng 24 batch bằng đúng cube gốc ở cả 7 mức.
- Trong demo, bộ phát lại đóng vai Spark: nó thả các file có cùng schema với `deltas/` của `src/hsb/hsb_d_stream.py`. Muốn nối với Spark thật trên cùng máy, chạy `hsb_d_stream.py` với `out_dir` là `demo/data` (không chạy đồng thời với bộ phát lại vì số đếm sẽ bị cộng hai lần; dừng Spark trước khi bấm Reset).
- "Độ trễ cập nhật" là thời gian đọc và cộng một batch trên server demo. Đây không phải số đo freshness của Spark trong báo cáo (`reports/hsb/d_benchmarks.json`).
- Thư mục `stream_batches/` được sinh một lần; kiểm thử tự động: `python demo/test_stream.py` (khoảng 45 giây).

API: `GET /stream/status` · `POST /stream/toggle` · `POST /stream/reset` · `GET /stream_presets.json`.

## Trình tự trình diễn

1. Bấm "Ô chưa có dữ liệu (Staten Island)", đổi lớp bản đồ từ "Dự đoán Baseline V2" sang "Dự đoán HSB": các ô xám đậm (bài báo không trả lời được) đều có màu.
2. Bấm "Ô mới phát sinh tháng 9": dòng "Bài báo (V2)" ghi UNKNOWN, HSB dự đoán uber 73.2%.
3. Bấm "Chạy luồng": sau 24 batch, HSB đổi sang green 90.2%, dòng của bài báo vẫn là UNKNOWN vì phải huấn luyện lại mới đổi.

Các điểm mẫu khác để xem thêm: Times Square (yellow 96.8%, support 7,741), Brooklyn (green 88.8%), Staten Island (support 0, back-off mức 5). Lớp "So sánh" cho thấy ô nào HSB đúng hơn V2.
