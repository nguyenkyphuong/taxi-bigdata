# Hướng dẫn tái lập kết quả

Tài liệu này mô tả cách kiểm tra lại các con số trong báo cáo, ở hai mức. Mọi đường dẫn tính từ thư mục gốc dự án `taxi-bigdata/` trên Google Drive.

## Mức 1 — kiểm tra nhanh (khoảng 5–10 phút, không cần cụm Hadoop)

Cần một máy có Python 3.10+ với `numpy`, `pandas`, `pyarrow` (Colab có sẵn) và Drive đã mount.

```bash
cd /content/drive/MyDrive/taxi-bigdata
python src/hsb/verify_results.py
```

Script kiểm tra ba việc và in `PASS`/`FAIL` cho từng mục:

1. Mã băm SHA-256 của toàn bộ file trong `reports/hsb/SHA256SUMS.txt` (mã nguồn HSB, protocol, file khóa, cấu hình baseline, kết quả, log benchmark).
2. 12 mã băm trong file khóa protocol `configs/hsb_protocol_lock.json`.
3. Tính lại Mean Region Accuracy từng tháng trên official test cho HSB (từ count cube `models/hsb/hsb_counts`) và cho Baseline V2 (từ dự đoán đã lưu `data/features/task11_v2_32f6340a068f_predictions`), so với `reports/hsb/c_results.json`. Kết quả phải trùng tới 1e-9.

Hình và bảng trong báo cáo được sinh lại bằng `report/scripts/make_figures.py`, bản Word/PDF bằng `report/render.sh` (xem `report/HUONG_DAN.md`). Dữ liệu demo sinh lại bằng `demo/build_demo_data.py`, script này cũng tự kiểm tra MRA tháng 4 khớp `c_results.json`. Dữ liệu cho phần cập nhật luồng của demo (24 micro-batch tháng 9) sinh lại bằng `demo/build_stream_demo_data.py` và kiểm thử bằng `python demo/test_stream.py` (khoảng 45 giây).

## Mức 2 — chạy lại toàn bộ từ dữ liệu thô (khoảng 4–6 giờ trên Colab High-RAM)

| Bước | Việc | Script / notebook | Kết quả và tiêu chí nghiệm thu |
|:--|:--|:--|:--|
| 0 | Dựng cụm Hadoop/Spark/Hive (10 daemon), nạp dữ liệu từ Drive lên HDFS, kiểm tra mã băm | `notebooks/00_bootstrap_environment.ipynb` (B0–B7) | Bằng chứng trong `cache/bootstrap_v2_acceptance/` |
| 1 | Làm sạch, gán lưới, chia train/test (baseline) | các notebook `data_preprocessing`, `hive_data_snapshot`, `spatial_grid`, `train_test_split` | `reports/task6_acceptance.json` … `task10_acceptance.json`; fingerprint task10 `f6cb238a…` |
| 2 | Huấn luyện và đánh giá Baseline V2 | `notebooks/lr_baseline.ipynb`, `src/models/baseline_v2/`, `src/evaluation/evaluate_baseline_v2.py` | MRA 59.6361%, pickup accuracy 91.4734% (`reports/task12/task12_v2_ca26ef0b9d0b/`) |
| 3 | Tạo bộ dữ liệu HSB | `src/hsb/hsb_b2_dataset.py` | `reports/hsb/b2_dataset_checks*.json`, mọi kiểm tra `true` |
| 4 | Huấn luyện HSB (count cube) + kiểm tra leakage | `src/hsb/hsb_b3_counts.py`, `hsb_b3_leakage.py` | checksum cube `25035861589543006299337` (`b3_counts_checks*.json`) |
| 5 | Chọn cấu hình và ablation trên Dev | `hsb_b4_dev_selection.py`, `hsb_b5_ablation.py`, `hsb_b5_a8*.py` | `dev_selection_report.json`, `ablation_validation.json` |
| 6 | Khóa protocol | `hsb_b6_prelock.py`, `hsb_b6_lock.py` | `configs/hsb_protocol_lock.json` (sha `73b907af…`) |
| 7 | Đánh giá một lần T1/T2 | `hsb_c_infer_records.py` → `hsb_c_infer_models.py` → `hsb_c_eval_join.py` → `hsb_c_evaluate.py` | `reports/hsb/c_results.json` (sha `dc87c38c…`) |
| 8 | Benchmark hệ thống | `src/hsb/hsb_d_run.py` (chạy trong kernel sau bước 0) | `reports/hsb/d_benchmarks.json` (sha `8a2f58a0…`) |
| 9 | Phân tích bổ sung (phân tầng, thí nghiệm Uber, dung lượng) | `src/hsb/hsb_e_extra.py` | `reports/hsb/e_extra.json`, `t1_strata_*.csv` |

Tham số dòng lệnh của từng script ghi ở docstring đầu file. Lệnh gọi thực tế của từng lần chạy, kèm thời gian và sự cố, được ghi trong `progress.md` (các mục Phase B, C, D). Các job Spark được gửi bằng `BOOTSTRAP.submit(...)` từ kernel sau bước 0. Job dài nên chạy trong một thread nền ghi log ra file, vì kết nối CLI của Colab hay bị ngắt khi một cell chạy quá 20 phút.

**Mức độ đã kiểm chứng.** Bước 3 và 4 đã được chạy lại trên ba máy ảo khác nhau và cho cùng checksum cube. Bước 7 tái tạo chính xác kết quả V2 trước khi chấm HSB. Mức 1 được chạy lại khi đóng gói bản nộp. Đồ án chưa chạy lại toàn bộ mức 2 liền một mạch trên một máy ảo mới sau khi hoàn thành.

## Lưu ý

- Dữ liệu thô trong `data/raw/` là bất biến; mọi bước chỉ đọc và ghi ra thư mục mới.
- `cache/hadoop-3.4.1.tar.gz` là bộ cài Hadoop dùng cho bước 0, để không phải tải lại.
- Các mục được giữ lại làm bằng chứng nhưng không còn dùng cho kết quả chính: Baseline V1 (`models/task11_24281c6d8b5a_*`), LR tham chiếu (`models/paper_lr_*`), điều tra tái lập (`experiments/root_cause_investigation_20261212/`).
