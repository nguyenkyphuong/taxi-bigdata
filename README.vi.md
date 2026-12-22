# Phân tích dữ liệu lớn và phân loại dịch vụ đón khách Taxi/Uber tại New York trên nền tảng Hadoop–Spark

Đồ án môn **Công nghệ dữ liệu lớn (IE212.R12)**, Trường Đại học Công nghệ Thông tin – ĐHQG TP.HCM. Sinh viên thực hiện: **Nguyễn Kỳ Phương** (MSSV 23521243). Giảng viên hướng dẫn: **TS. Hà Minh Tân**. Tháng 12/2026.

Thư mục này là bản nộp của đồ án, được tổ chức giống một repository: báo cáo và slide nằm ở thư mục gốc, mã nguồn, cấu hình, demo và kết quả gốc nằm trong các thư mục con.

## Đọc gì trước

| File | Nội dung |
| :---- | :---- |
| `Bao_cao_IE212.R12_NguyenKyPhuong.pdf` | Báo cáo đồ án (bản nộp chính) |
| `Slide_IE212.R12_NguyenKyPhuong.pptx` | Slide bảo vệ, có ghi chú người nói |
| `Video_demo.mp4` | Video demo, nằm ngay ở thư mục gốc này: tra cứu trên bản đồ và cập nhật luồng dữ liệu tháng 9 |

## Tóm tắt

Đồ án xây dựng một hệ thống Hadoop/Spark/Hive xử lý toàn bộ 92,982,150 chuyến taxi vàng, taxi xanh và Uber tại New York từ tháng 4 đến tháng 9 năm 2014, với bài toán xác định dịch vụ chiếm ưu thế tại mỗi ô lưới khoảng 100 m. Phương pháp của bài báo gốc (Sun và cộng sự, Journal of Internet Technology, 2018\) được tái lập thành Baseline V2 với Mean Region Accuracy 59.64%; con số 85% của bài báo không tái lập được và lý do được trình bày trong báo cáo. Phương pháp đề xuất là Hierarchical Spatial Back-off (HSB), ước lượng phân phối dịch vụ trên một quadtree từ 100 m đến 6.4 km bằng làm mượt Dirichlet, với bước huấn luyện chỉ là một job đếm trên Spark.

|  | Phương pháp của bài báo (Baseline V2) | HSB |
| :---- | ----: | ----: |
| Mean Region Accuracy, official test 6 tháng | 59.64% | **68.41%** (+8.77, CI 95% \[7.86; 9.90\]) |
| Học tháng 8 → dự đoán tháng 9 | 46.40% | **64.60%** (+18.20) |
| Recall Uber | **9.66%** | 6.83% |
| Huấn luyện 6 tháng (cùng cụm YARN) | 1,718 s | **24.6 s** |
| Truy vấn lạnh | 6,257 ms | **2.3 ms** |

## Đóng góp chính

1. **Chỉ ra điểm nghẽn của bài báo:** 13.35% số ô trong tập test chưa có dữ liệu để học, nên cách làm "mỗi ô một mô hình" không trả lời được.
2. **Đề xuất HSB:** ô thiếu dữ liệu mượn thông tin từ ô lớn hơn bao quanh, nên ô nào cũng có câu trả lời. Độ chính xác trung bình theo ô tăng 8.77 điểm.
3. **Biến mô hình thành một bảng đếm trên Spark:** huấn luyện, cập nhật luồng và tra cứu dùng chung một bảng. Huấn luyện giảm từ 1,718 s xuống 24.6 s.

Chi tiết ở Mục 1.5 của báo cáo. Lý do chọn kiến trúc ở Mục 3.4.

## Cấu trúc thư mục

| Thư mục / file | Nội dung |
| :---- | :---- |
| `src/` | Mã nguồn. Hạ tầng dựng cụm (`bootstrap.py`, `_bootstrap_*.py`, adapter HDFS/Hive); xử lý dữ liệu (`data/`, `features/`); Baseline (`models/`, `models/baseline_v2/`, `evaluation/`); phương pháp HSB (`hsb/`) |
| `notebooks/` | Notebook dựng cụm Hadoop/Spark/Hive trên Colab (`00_bootstrap_environment.ipynb`) và các bước tiền xử lý, chia tập, huấn luyện baseline |
| `configs/` | Cấu hình Baseline V2, file khóa protocol `hsb_protocol_lock.json`, cấu hình Spark |
| `demo/` | Demo bản đồ, API tra cứu và cập nhật luồng trực tiếp (`python demo/server.py`, xem `demo/README.md`) |
| `docs/` | Protocol đánh giá HSB đã khóa trước lần chấm, protocol tái lập baseline |
| `reports/` | Kết quả gốc: `reports/hsb/` (kết quả HSB, benchmark, manifest `SHA256SUMS.txt`), `reports/task12/task12_v2_ca26ef0b9d0b/` (Baseline V2), kết luận tái lập và nghiên cứu cải tiến |
| `báo cáo/` | Mã nguồn báo cáo (Quarto) và các script sinh hình, slide; `báo cáo/render.sh` xuất lại báo cáo |
| `REPRODUCE.md` | Hướng dẫn tái lập kết quả |
| `data_manifest.csv` | Danh mục các file dữ liệu thô đã dùng kèm mã băm |
| `Ke_hoach_Taxi_BigData_revised_V2.0.1.xlsm` | Kế hoạch và trạng thái từng task |
| `requirements.txt` | Các thư viện Python cần thiết |

## Chạy thử

Demo không cần Hadoop, chỉ cần Python có `pandas` và `pyarrow`:

```sh
pip install pandas pyarrow
python demo/server.py        # mở http://127.0.0.1:8765
```

Để xem phần cập nhật luồng, bấm điểm mẫu "Ô mới phát sinh tháng 9" rồi bấm "Chạy luồng". Trong khoảng 35 giây, 24 micro-batch của tháng 9 được cộng dần vào count cube và dự đoán của ô thay đổi trực tiếp trên giao diện mà không phải huấn luyện lại. Demo phát lại các batch đã chuẩn bị sẵn, còn phép đo với Spark Structured Streaming thật nằm trong `reports/hsb/d_benchmarks.json`.

Hệ thống đầy đủ chạy trên một máy ảo Google Colab High-RAM: notebook `notebooks/00_bootstrap_environment.ipynb` dựng cụm Hadoop 3.4.1 giả lập phân tán (1 NameNode, 3 DataNode, 1 ResourceManager, 3 NodeManager), Spark 4.0.4 trên YARN và Hive metastore, sau đó các script trong `src/hsb/` được gửi lên cụm theo thứ tự trong `REPRODUCE.md`.

Dữ liệu thô (khoảng 13.55 GB CSV) và các mô hình, dự đoán trung gian (khoảng 45 GB) không nằm trong thư mục này vì dung lượng lớn. Dữ liệu gốc lấy từ NYC Taxi & Limousine Commission (taxi vàng, taxi xanh) và bộ dữ liệu Uber tháng 4–9/2014 do FiveThirtyEight công bố; danh sách file và mã băm nằm trong `data_manifest.csv`.

## Kiểm tra tính toàn vẹn của kết quả

Mọi con số trong báo cáo lấy từ các file kết quả có mã băm SHA-256. Có thể kiểm tra các file trong thư mục này khớp với manifest bằng lệnh:

```sh
sha256sum -c reports/hsb/SHA256SUMS.txt
```

Kiểm tra đầy đủ (tính lại Mean Region Accuracy từ count cube và dự đoán đã lưu) cần thêm thư mục `models/` và `data/` của dự án, cách chạy được mô tả trong `REPRODUCE.md`.
