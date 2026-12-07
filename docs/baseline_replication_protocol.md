# Baseline Replication Protocol — Taxi Big Data

**Version:** 1.0 | **Date:** 2026-12-07 | **Status:** APPROVED  
**Task:** 8 (P0) | **Official destination:** `docs/baseline_replication_protocol.md`

## 1. Mục tiêu, phạm vi và căn cứ

Tái lập tối đa phương pháp của Sun, Hu, McIntosh & Cao (2018), *Big Data Trip Classification on the New York City Taxi and Uber Sensor Network*, Journal of Internet Technology 19(2), 591–598, DOI 10.3966/160792642018031902027. Đánh giá chất lượng phân loại và hiệu năng xử lý trên dữ liệu đầy đủ; chỉ cải tiến sau Gate T13.

Căn cứ quản lý: workbook `Ke_hoach_Taxi_BigData_Tai_lap_va_Cai_tien_revised(1).xlsx`, sheet `01_Du lieu`, Task 8 và các dòng T4/6/7; sheet `02_Tai lap`, T8a/9/9a/10/12d/11/12/12a/12b/12c/13. Đối chiếu `docs/paper_review.md`, `data_manifest.csv`, `docs/research_infrastructure.md`, `reports/environment_release.json`, `reports/migration_acceptance.json` và handover 06/12/2026. Workbook và paper review có cấu hình hạ tầng V1 đã lỗi thời; release V2.0.1 là căn cứ thực thi hiện tại.

Quy ước: **R** = REPLICATION (paper specification); **I** = IMPLEMENTATION CHOICE (quyết định của nhóm, không phải thông số tác giả công bố); **M** = IMPROVEMENT (nhánh tách riêng sau baseline); **PR** = PAPER-REPORTED (kết quả tác giả, không phải kết quả nhóm). Mọi quy tắc I dưới đây là đề xuất khóa khi chủ dự án phê duyệt, không phải yêu cầu trực tiếp của giảng viên.

Câu hỏi nghiên cứu: (RQ1) mức độ tái lập được; (RQ2) phân bố và biến động dịch vụ theo không gian/thời gian; (RQ3) LR có vượt đối chứng majority không; (RQ4) RF và feature không-thời gian có cải thiện kết quả không; (RQ5) hiệu năng Spark/MapReduce trên cùng workload; (RQ6) khả năng gợi ý dựa trên pickup lịch sử và độ trễ. Không giả định trước kết quả.

## 2. Đối chiếu paper và thiết kế

| Căn cứ paper | Paper specification / reported | Quyết định dự án và phân loại |
|---|---|---|
| Abstract, tr.591 | Spark xử lý/phân loại; Hive lưu trữ; MapReduce profiling | R: duy trì vai trò; I: Spark profiling toàn bộ và MR kiểm tra độc lập |
| §2–3, Fig.1–2, tr.591–592 | HDFS/Hive, analytics, heatmap, classification, suggestion; Spark filtering/profiling/analysis/aggregation/MLlib; MR analysis/adjusting, Compare | R: giữ chức năng; I: compare kết quả theo key và đo runtime. Không mặc định MR phải chạy trước Spark |
| §4.1, Fig.3–4, tr.592–593 | Phân tích Uber 2015 theo borough/zone; biểu đồ tháng 1–6, trục daily tới đầu tháng 7 | R: nhánh 2015 riêng; I: đối chiếu cửa sổ và mapping tại T8a |
| §4.2, Fig.5–6, tr.594 | So pickup/share 2014–2015; heatmap Manhattan April/September 2014 | R: phân tích tương ứng; I: ngày, extent, scale cố định; không suy diễn nhân quả |
| §5.1, tr.594–595 | Round lat/lon 3 decimals, region khoảng 10.000 m² | R: 3 decimals; I: HALF_UP, khóa integer |
| §5.2, tr.595 | Logistic Regression, L-BFGS, Spark MLlib; công thức trình bày nhị phân | R: LR/L-BFGS; I: multinomial, tham số được ghi nhận |
| §5.3, tr.595 | 6 dataset tháng 4–9/2014; random 80/20 theo tháng; LR từng region; trung bình accuracy vùng | R: giữ thiết kế; I: seed, split nhóm trùng, feature/label, fallback, denominator |
| §5.3, tr.595 | PR: trung bình 85%, April 90%; 3 triệu điểm query, Uber khoảng 600k→800k | R: thí nghiệm 3 triệu điểm cùng bộ query; I: miền lấy điểm, seed, coverage; không coi là 3 triệu train rows |
| §6.1, Fig.7, tr.596 | Địa chỉ/tọa độ → điểm ngẫu nhiên lân cận → classifier → majority suggestion | R: quy trình; I: tham số query, unknown/tie; đo latency bổ sung |
| §7, tr.596 | Kết luận nhắc 2014–2015, nhưng §5.3 chỉ mô tả chi tiết 2014 | I: không tự suy diễn ML 2015; ghi partial replication |
| Khoảng trống | Không công bố chi tiết benchmark, feature, nhãn bản ghi, split seed, hyperparameters, vùng thưa, miền query | I: khai báo lựa chọn bên dưới; M: RF/feature mới, benchmark và tối ưu có đối chứng sau T13 |

## 3. Dataset scope và nguồn 2015

Core P0: Yellow, Green, Uber; pickup tại NYC theo phạm vi nguồn, thời gian địa phương `[2014-04-01 00:00:00, 2014-10-01 00:00:00)`. 18 cặp tháng/service. Inventory lịch sử: Yellow 97 files/82.375.087 rows; Green 26/8.049.224; Uber 6/4.534.327; tổng 129 CSV, 94.958.638 rows, 13.546.657.761 bytes. Đây là mốc đối soát, chưa phải profiling mới. Không suy ra tỷ lệ bao phủ corpus tác giả.

Nguồn theo manifest: NYC Open Data Yellow `https://data.cityofnewyork.us/resource/gkne-dk5s.json`, Green `https://data.cityofnewyork.us/resource/2np7-5jsg.json`; Uber `https://github.com/fivethirtyeight/uber-tlc-foil-response`. T4 xác minh schema, nguồn, license/điều kiện sử dụng, hash, counts; raw bất biến.

T8a (P1) xác minh Uber Jan–Jun 2015 và Yellow/Green 2015, ưu tiên nguồn TLC/NYC Open Data và FiveThirtyEight FOIL; ứng viên chưa được xác nhận tải/giấy phép. Kiểm tra thời gian, LocationID/borough/zone lookup, độ đầy đủ, nguồn và điều kiện sử dụng. So thị phần trên cùng cửa sổ thời gian và mẫu số là tổng pickup ba dịch vụ, không dùng dữ liệu khác cửa sổ mà không ghi rõ. T12c chỉ thực hiện nếu đủ nguồn; snapshot riêng, không trộn train/test 2014. Nếu thiếu, ghi rõ phần Fig.3–4/§4.2 chưa tái lập và không claim full paper.

## 4. Schema, timezone và provenance (I)

| Trường chuẩn | Kiểu | Quy định |
|---|---|---|
| pickup_datetime | Timestamp | Thời điểm pickup, parse theo timezone America/New_York |
| pickup_latitude, pickup_longitude | Double | Tọa độ gốc, không round làm feature |
| service_type | String | yellow / green / uber từ nguồn đã xác minh |
| pickup_month | String | yyyy-MM, theo giờ NYC |
| source_file | String | Đường dẫn tương đối bất biến trong manifest |
| source_record_ordinal | Long | Vị trí logical CSV record trong file, không tính header |
| record_id | String | SHA256 của source_file + ordinal theo serialization xác định |
| duplicate_group_id | String | SHA256 nội dung canonical của record cùng service, không gồm provenance |
| region_lat_idx, region_lon_idx | Integer | Tạo T9 theo §6 |
| region_id | String | lat_idx + '_' + lon_idx |
| label | Integer | yellow=0, green=1, uber=2 |

T4 xác minh tên/case/format thực tế từng file. Yellow/Green dự kiến pickup_datetime/pickup_latitude/pickup_longitude; Uber Date/Time, Lat, Lon. Không suy ra các trường còn thiếu; mapping từng schema được ghi `docs/schema_mapping.md`. Không đưa fare, distance, dropoff, passenger_count, Base vào feature A1; bảo toàn raw.

Timezone: dữ liệu timestamp không offset được hiểu là giờ địa phương NYC (I, xác minh nguồn tại T4); Spark session timezone `America/New_York`, tháng/giờ tính theo local time. Parse format nguồn một cách strict, không tự suy diễn ngày/tháng; lưu timestamp gốc trong provenance hoặc truy xuất raw. April–September 2014 không có ngày chuyển DST. Không shift sang UTC rồi nhóm tháng theo UTC. Nếu metadata nguồn mâu thuẫn, dừng và sửa protocol có version trước ETL.

Stable ID phải tái lập giữa các run/partitions, không dùng monotonically_increasing_id hoặc thứ tự ngẫu nhiên của Spark. T4/T6 kiểm tra khả năng đọc logical record ordinal (kể cả quoted fields) bằng phương pháp phân tán phù hợp; nếu không hỗ trợ thì đề xuất ID nội dung + multiplicity và sửa protocol trước split, không tự tạo ordinal giả. Không collect toàn bộ.

## 5. Profiling, filtering và duplicate (I)

T4 khảo sát toàn bộ raw bằng Spark: count theo file/month/service, schema, timestamp min/max/parse failures, missing, GPS flags, duplicate candidates. MR độc lập tối thiểu count và quality flags chung trên cùng dữ liệu/quy tắc; đối chiếu kết quả. Không dùng profiling lịch sử làm nghiệm thu. Báo các flags có thể chồng lấn và số record theo lý do chính.

T6 áp dụng thứ tự ưu tiên reject duy nhất (first matching reason):

1. MALFORMED_RECORD: CSV không đọc được đúng schema hoặc record corrupt; header không tính là data record.
2. UNKNOWN_SERVICE: nguồn không thuộc 3 service đã xác minh.
3. INVALID_TIMESTAMP: thiếu hoặc không parse được timestamp theo format nguồn.
4. OUT_OF_SCOPE_TIME: pickup ngoài khoảng tháng 4–9/2014 theo giờ NYC.
5. INVALID_COORDINATE: thiếu, không parse được, NaN/Inf hoặc latitude ngoài [-90,90], longitude ngoài [-180,180].
6. ZERO_COORDINATE: latitude=0 hoặc longitude=0 (không hợp lý cho NYC).
7. Các record còn lại: accepted theo chính sách core.

GPS hợp lệ toàn cầu nhưng nghi ngoài NYC: flag và báo phân bố, không tự áp bbox thành ranh giới lịch sử. Trước T6, nếu T4 phát hiện sai lệch lớn, cần quyết định có version về polygon/nguồn địa lý lịch sử hoặc giữ nguyên và báo sensitivity; không tự loại. Không dùng chỉ số test/model để chọn filtering. Không coi accepted đồng nghĩa đã xác minh nằm trong NYC nếu chưa có ranh giới đáng tin cậy. Các trường ngoài feature thiếu/âm không tự động reject vì không liên quan bài toán pickup.

Duplicate: giữ tất cả bản ghi hợp lệ trong core, không tự xóa 82.998 candidates lịch sử. Phân biệt exact full-record duplicate cùng service (canonical serialization, null rõ, không gồm file/ordinal) và near-duplicate cùng tọa độ/thời điểm (flag riêng, không xem là cùng trip). Dùng hash group cho split để exact duplicates không qua hai tập. Kiểm tra hash collision khi có bằng chứng; ghi số group, số rows và multiplicity. Không gộp cross-service làm duplicate vì có thể là các lượt đón khác nhau. Raw và manifest checksum không ghi đè; bổ sung metadata có version và bảo toàn fingerprint gốc.

Acceptance T4/T6/T7: 129 files, 18 cặp đối soát; raw logical records = accepted + rejected; báo lệch inventory, lỗi parsing, count theo reason và service/month. T6 ghi Parquet theo month/service HDFS, persist Drive qua adapter hiện có; T7 tạo Hive external table và kiểm tra schema, counts, checksum, DDL/recovery. Nếu adapter chưa hỗ trợ partition metadata phải kiểm chứng và giải quyết ở T7, không giả định đã PASS. Không tự loại region/record vì làm giảm accuracy.

## 6. Spatial grid và analytics

R (§5.1): rounding 3 decimals, xấp xỉ 10.000 m²; không phải ô vuông bằng diện tích tuyệt đối, không ép Manhattan có đúng 60.000 vùng. Borough, taxi zone và region grid là ba cấp khác nhau.

I: tọa độ geographic WGS84/EPSG:4326 dự kiến, xác minh metadata; lấy decimal từ chuỗi tọa độ nguồn, làm tròn HALF_UP (đúng nửa thì ra xa 0) tới 3 decimals, nhân 1000 rồi chuyển integer. Không round bằng binary float tại điểm biên. Giữ raw coordinate Double phục vụ model. Region ID `40730_-74000` cho (40.73042,-74.00038). Test biên âm/dương: 40.7305→40731; -74.0005→-74001; -74.0004→-74000. T9 kiểm tra hai engine cùng quy tắc.

Group theo month/region/service, ghi support và tie. T9a descriptive analytics: pickup ngày/tháng, share theo service, borough/zone nếu mapping có căn cứ; heatmap Manhattan Yellow/Uber, đề xuất ngày 2014-04-15 và 2014-09-16 (cùng thứ Ba, không dựa trên kết quả test), cùng extent, bandwidth/bin size và thang màu tuyệt đối; ghi mapping, tham số, denominator trước tạo hình. Full-data descriptive counts không được dùng làm feature hoặc chọn mô hình. MapReduce Data Adjusting/Analysis tạo cùng key và count như Spark trên cùng snapshot; compare từng key, missing/extra/mismatch = 0; không suy diễn quan hệ nhân quả.

## 7. Unit of analysis, feature, label và dominant region

R: tháng là đơn vị thực nghiệm, region là đơn vị huấn luyện và tổng hợp accuracy; pickup là bản ghi đầu vào. I: nhãn học có giám sát là service thực tế của pickup, mapping cố định yellow=0, green=1, uber=2. Feature A1 = [pickup_latitude gốc, pickup_longitude gốc]. Region ID và month dùng định tuyến model, không đưa vào feature của local LR; không đưa service, source_file, count toàn bộ, thời gian hay đặc trưng mới vào A1. Paper không công bố đầy đủ feature/label chi tiết, nên đây là paper-inspired reproduction.

Model dự đoán service của từng điểm. Actual dominant region trên tập đánh giá = argmax số pickup thực tế trong region; predicted dominant region = argmax số nhãn dự đoán trên cùng tập điểm, không dùng actual labels làm input. Phân biệt với train majority (đối chứng/fallback) và majority trên synthetic query (phụ thuộc phân phối query, không phải pickup share thật). Ties ở cấp dominant: TIE nếu >=2 lớp cùng count lớn nhất; UNKNOWN nếu không có điểm dự đoán hợp lệ. Báo số điểm unknown; không âm thầm gán Yellow. Không gán nhãn dominant từ toàn bộ dataset cho từng record trước split.

## 8. Train/test split, seed, leakage control

R (§5.3): random split 80/20 theo từng tháng rồi group region. I: seed 2026, lưu assignment ổn định. Với duplicate_group_id, dùng SHA256 của chuỗi canonical `2026|split|yyyy-MM|duplicate_group_id`, lấy 15 hex đầu thành integer, chia 16^15 để được u trong [0,1). u<0.8 vào train pool, còn lại test. Exact duplicates cùng tháng cùng split. Đây là random-like deterministic grouped split, không bảo đảm đúng 80/20 tuyệt đối; báo actual tỷ lệ và lệch, không ép bằng chia lại test. Nhóm trùng nội dung thiếu timestamp tháng không được đi qua split nếu record hợp lệ; kiểm tra giao group và record_id bằng distributed join.

Validation chỉ từ train pool: hash tương tự với salt `validation` và seed 2026, u<0.8 fit, còn lại validation (xấp xỉ 64/16/20 tổng). Pilot T12d chỉ fit/validation; sau khóa config refit toàn bộ train pool 80%, test chỉ dùng đánh giá chính thức. Không stratify theo region để cứu vùng thiếu train/test vì sẽ đổi protocol; báo coverage. Vùng train-only: không có accuracy test; test-only: UNKNOWN. Không dùng test labels, test metrics hoặc test distribution để chọn feature, threshold, optimizer, fallback, hyperparameters. Preprocessing thống kê học được (nếu có) fit riêng train. A1/A2/A3 dùng cùng snapshot và assignment. Nếu train/validation quá thưa, báo hạn chế; không mở test để sửa.

## 9. Logistic Regression A1, sparse region, pilot

R: Logistic Regression theo month/region, L-BFGS, Spark MLlib. I: `pyspark.ml.classification.LogisticRegression`, family=multinomial, fitIntercept=true, elasticNetParam=0, regParam=0.0, maxIter=100, tol=1e-6, standardization=true, aggregationDepth=2 (đề xuất starting config; kiểm tra API và optimizer thực tế tại T12d; không khẳng định đây là params tác giả). Standardization chỉ fit training qua estimator. Nếu cần regularization để hội tụ, pilot so regParam {0, 0.001, 0.01}, cố định các tham số còn lại; ghi optimizer/iterations/objective/convergence, không tự thay bằng solver khác mà không báo. Không class weighting/resampling ở A1. Giữ mapping ba lớp; nếu lớp vắng mặt trong local train, mask lớp không có support khi dự đoán hoặc dùng mapping local có chuyển ngược nhất quán; kiểm tra tại pilot và ghi chính xác cơ chế.

Pilot T12d: phân tầng region theo train support (1, 2–9, 10–49, 50–199, >=200) và số lớp, chọn tối đa 20 vùng/tầng/tháng theo hash seed 2026, gồm mọi vùng nếu ít hơn. Chỉ dùng fit/validation. Thử ngưỡng train support {10, 50, 100}, tối thiểu 2 lớp và ít nhất 2 record mỗi lớp quan sát; đo fit failures, convergence, mean region accuracy trên validation (unknown tính sai), runtime, peak RAM/disk và coverage. Chọn config có validation mean region accuracy cao nhất trong các config khả thi, nếu bằng chọn coverage cao hơn, rồi chi phí thấp hơn, rồi ngưỡng nhỏ hơn/regParam nhỏ hơn. Báo kết quả từng cấu hình, số vùng, độ phân tán và giới hạn ngoại suy. Khả thi = không OOM, job hoàn thành, prediction/serialization đúng, fit failures được ghi, ước lượng full-run thời gian và storage phù hợp ngân sách runtime thực tế do chủ dự án xác nhận trước pilot. Nếu không có config local khả thi, ghi bằng chứng và phiên bản protocol adjusted-global theo tháng trước test; không gọi global là tái lập đúng LR vùng. Không bắt đầu RF trong pilot.

Fallback đã định trước: train rỗng→UNKNOWN; chỉ một lớp→lớp đó; dưới ngưỡng/hỏng fit→train majority; nếu majority hòa→TIE (abstain); dự đoán LR xác suất lớn nhất nếu hòa chính xác→TIE (abstain). Báo số fallback theo lý do; không loại vùng khó. Nếu tỷ lệ lỗi fit đáng kể, nghiệm thu T11 không tự động PASS chỉ vì fallback hoạt động. T11 full-run cả sáu tháng, mọi accepted rows vào split, xử lý theo tháng/nhóm vùng, không thay bằng sample. Ghi model/prediction/provenance và timing, không fit hàng nghìn model theo vòng lặp driver thiếu kiểm soát nếu pilot chứng minh không khả thi.

## 10. Metrics và coverage

R (§5.3): accuracy mỗi region, trung bình không trọng số theo region trong tháng, sau đó trung bình không trọng số 6 tháng. Paper không công bố denominator vùng thiếu dữ liệu. I: định nghĩa chính trên tất cả region có test rows, tính UNKNOWN/TIE là sai; báo thêm bản covered-only và LR-only như phân tích phụ, không tráo denominator.

- Region accuracy(r,m) = correct pickup predictions / toàn bộ test pickups tại region r, tháng m. Monthly accuracy = mean region accuracy trên các region có >=1 test record. Six-month score = mean của sáu monthly accuracy; nếu thiếu tháng báo incomplete, không gọi full baseline.
- Pickup accuracy = tổng correct / toàn bộ test pickups. Confusion matrix: 3 true labels × 5 prediction states (3 service + UNKNOWN + TIE). Precision/recall/F1 theo lớp, macro F1 trung bình 3 lớp, weighted F1 theo true support. Abstention là FN của lớp thực; lớp không có support/denominator báo NA và quy tắc macro rõ (F1 zero khi lớp có support nhưng không dự đoán đúng; nếu lớp không có support toàn kỳ, báo macro trên lớp có support và số lớp). Báo theo tháng và pooled.
- Dominant-region agreement: so actual/predicted dominant trên cùng test points; true ties báo riêng; mẫu số chính gồm mọi region có actual unique dominant, predicted tie/unknown tính sai. Báo true tie, predicted tie/unknown và agreement covered-only riêng.
- Coverage: input acceptance = accepted/raw; pickup prediction coverage = số test pickups có 1 trong 3 nhãn / tất cả test pickups; region prediction coverage = số test regions có >=1 dự đoán hợp lệ / tất cả test regions; dominant unique coverage = số region có predicted unique dominant / test regions; LR-fit coverage = số region đủ/fit thành công / số region train có dữ liệu, thêm test rows được LR phục vụ / tổng test rows; báo train-only/test-only, fallback, tie/unknown, class/service support và rejection theo tháng.
- Đối chứng: global-majority theo tháng từ train; region-majority từ train cùng region, train rỗng unknown, hòa tie; cùng test, cùng denominator. Majority không thay A1; Yellow 86,75% lịch sử toàn nguồn không phải accuracy thực nghiệm.

PR: 85% trung bình, 90% April của paper chỉ là tham chiếu. Chỉ kết luận vượt paper khi đủ tương đương corpus, label/feature, protocol và metric; hiện không đủ chi tiết để claim exact reproduction. Không loại unknown/fallback để nâng điểm. M: các metric bổ sung hỗ trợ đánh giá cải tiến nhưng không biến thành paper-reported metrics.

## 11. Three-million-point experiment (T12a)

R: same 3,000,000 random location points queried against April and September 2014 classifiers. I: paper does not specify spatial domain/distribution. Proposed primary domain is the union of grid cells with nonzero **training** support in April or September, restricted to a verified NYC geographic boundary if one is available before test; otherwise use train-supported cells and explicitly report scope as observed pickup footprint, not all NYC. Sample uniformly by grid cell (not by pickup frequency), then uniformly within cell bounds; if boundary restriction is applied, use rejection sampling with recorded acceptance rate. Fixed seed 2026, deterministic query_id 0..2,999,999; use counter-based SHA256-derived uniform values with independent salts for cell/lat/lon, sorted region keys and recorded domain fingerprint. Preserve exact same coordinates and IDs for both months, no resampling to improve coverage. Store query manifest, generation algorithm, model versions and counts. This domain differs potentially from paper and must be approved/versioned before any official test evaluation.

Report predicted Uber counts for both months, all three service counts, UNKNOWN/TIE, coverage, full transition matrix including unknown/tie, entries to and exits from Uber, net difference and common-covered subset. Net +200k does not imply exactly 200k taxi→Uber transitions. Paper-reported ~600k→800k is comparison context only; synthetic query share is not actual pickup market share. Report elapsed query generation and inference separately and end-to-end.

## 12. Trip suggestion (T12b)

R (§6.1): input coordinates (address/geocoding optional), generate neighboring points, run classifiers, recommend class with highest prediction count. I: initial proposal 100 query points uniformly by area within a 100 m radius of requested location, fixed deterministic seed derived from query ID and 2026; convert metric offsets via a documented local projection/geodesic method. Explicit month selects the historical model; no real-time availability inference. Use same rounding/model/fallback as A1. Return counts, valid coverage and suggestion; if fewer than 50 valid predictions return UNKNOWN; top-count tie returns TIE. Lock radius, count, coverage threshold and workload after train-only pilot and before official serving evaluation, using versioned protocol changes. The paper does not establish these values or measured waiting times.

Serving workload proposal: 1,000 reproducible query locations selected from the training-supported domain, same IDs/months across methods, sequential concurrency=1 for core test, no live geocoding in core measurement. Report any optional geocoding separately. Cold start: service/model loading plus first complete response, at least 3 independent starts if resources permit. Warm: explicitly preload model, 20 warmups excluded, then 1,000 timed queries, one result per query including failures; record p50/p95/p99 using nearest-rank on successful responses and separately failure/timeout counts, total elapsed and throughput, coverage. State sample size and timeout, include all request outcomes. Proposed warm p95 SLO <=1 s at declared workload, not a guaranteed result; lock after pilot before official measurement. Do not tune workload on test outcomes. Suggestion reflects historical pickup frequency/model predictions only, not wait time, fare, availability or actual optimal service.

## 13. Protocol timing and Big Data execution

Current release: V2.0 architecture, Bootstrap V2.0.1; one physical Colab VM, three logical Hadoop workers, HDFS replication 2, block 128 MiB, YARN 24,576 MiB/6 vcores, Spark on YARN client, two executors × 2 cores × 5g memory plus 1g overhead each, driver 3g, research shuffle partitions 101, AQE enabled, Hive embedded Derby. Use actual runtime configuration and dynamic HDFS URI; do not hardcode port. No standard-RAM or Spark local assumptions; no concurrent Hive applications. Do not alter official Bootstrap fingerprint or protected files. Release/acceptance reports establish infrastructure only, not real-data performance. Logical workers share disk/CPU/RAM; no physical host fault tolerance or hard isolation demonstrated.

T4–12b: measure wall time with monotonic clock, explicit start before submit/action and stop after successful completion and required output materialization; separate submission/startup, compute/action, output commit and persistence/restore where measurable; document exact boundaries for each stage. Spark lazy transformations alone do not count as execution. Record failed/retried attempts and status, not just best times. Throughput = processed input records / elapsed seconds, bytes/s when comparable. Record input/output records, bytes, stage/job/application IDs, resource configuration, CPU/RAM/disk samples, shuffle/spill and execution metrics where available, cache state, data/config/code fingerprint and software versions. Sampled resource peaks are estimates, not hard limits. Do not double-count overlapping stages in end-to-end time. Use existing benchmark/resource_monitor APIs after reading source; no new framework in T8.

T9a Compare: same snapshot, equivalent filtering/grid/count and output schema; run MR and Spark sequentially, validate all keys/counts before comparing time. This is replication of Compare with implementation choices; not a full controlled performance claim. For T20–25 after T13, formal benchmark design uses same input format, output semantics, VM, documented effective CPU/RAM budget (not necessarily identical utilization), cold/warm conditions and trial order. Proposed fixed nested hash subsets 25/50/75/100%; target >=3 repetitions per size/engine when feasible and at least one full-run each engine; report median, variation, speedup = MR elapsed / Spark elapsed only on equivalent runs. Detailed benchmark protocol belongs to T20, not an extra T8 deliverable. Do not claim multi-physical-node scaling or superiority from synthetic smoke tests.

## 14. Reproducibility, versioning and downstream gate

Protocol v0.1 is a draft; approval creates v1.0 before official profiling. Version amendments require date, author, reason, affected rules, evidence, approval and impact on downstream artifacts; amend before applicable full-run and always before opening official test. T4 may reveal source/schema/geography facts, so a versioned clarification before T6 is allowed; T12d may set train-only pilot parameters before T11/test. Never silently change rules after viewing test metrics. If post-test methodological defect is discovered, mark affected experiment invalid and document a new independent evaluation design rather than presenting tuned test as independent. Preserve prior accepted artifacts/evidence as required; no duplicate working files without reason.

Every official artifact/run records dataset fingerprint (manifest/raw SHA256), accepted snapshot version, split assignment hash/seed, schema/rules version, feature/label spec, model configuration, code fingerprint, runtime configuration and application IDs, metrics and timing boundaries, output paths and checksum/provenance. Persist necessary artifacts from HDFS to Drive; validate metadata recovery as needed. Do not claim nonempty research recovery after complete VM loss until demonstrated.

Order from workbook: T8 → T4 → T6 → T7 → T8a (P1, dependency T8; may be scheduled independently without affecting core) → T9 → T9a → T10 → T12d → T11 → T12 → T12a → T12b → T12c (P1, if data available) → T13. No RF/new features before T13. T13 verifies all P0: full six months, compare, heatmaps, LR or explicitly adjusted baseline, evaluation, 3 million queries, suggestion and timing, plus evidence of 2015 scope or documented gaps. Freeze snapshot, split, models, code, metrics. T14–19: A2 RF same features, A3 RF + spatial-temporal features, optional LR+features ablation; compare on identical held-out test, tuning only on validation; any historical features train-only/OOF where appropriate. Temporal forecasting is a separate problem (P2), not direct comparison with paper 85%. T20–25: formal benchmark/optimization. No improvements implemented in this task.

## 15. Acceptance checklist — Task 8 only

| Requirement from workbook | Draft coverage | Status |
|---|---|---|
| Abstract/Fig 1–2/§4–6 | §2 | Documented |
| Schema | §4 | Proposed; source formats verified at T4 |
| Timezone | §4 | Proposed |
| Filtering | §5 | Proposed; no invented historical boundary |
| Duplicate | §5, §8 | Proposed |
| Grid | §6 | Proposed |
| 2015 sources | §3 | Candidate sources; actual verification T8a |
| Pickup label / dominant region | §7 | Proposed |
| Raw coordinates | §4, §6–7 | Documented |
| Split/seed | §8 | Proposed |
| Multiclass LR | §9 | Proposed; API/solver pilot T12d |
| Sparse fallback | §9 | Proposed; threshold selected train-only |
| Tie/unknown | §7, §9–12 | Proposed |
| Metrics | §10 | Proposed |
| Coverage | §10–12 | Proposed |
| Timing | §12–13 | Proposed |
| Train-only pilot | §8–9 | Documented |
| Version management | §14 | Documented |

Acceptance T8: paper evidence checked; R/I/M/PR distinguished; all workbook requirements addressed; rules approved by owner; no test-dependent decision; one official document saved in project. Current status: APPROVED, version 1.0. No Spark/MapReduce jobs, data changes, model fits or official research metrics produced by T8. Open items requiring approval: geographic handling (flag vs boundary), grouped duplicate split, LR pilot budget and parameter selection, synthetic query domain, suggestion workload/SLO; any source-dependent details follow versioned gates above. Owner approval recorded on 2026-12-07. No claim of exact replication: original feature/label detail, hyperparameters, seed, source corpus, region handling, query distribution and timing details are missing from paper.


## 16. Version 1.0 approval

- Date: 2026-12-07.
- Owner approval: CONFIRMED.
- Previous version: 0.1.
- Core research methodology: unchanged.
- Source-dependent verification: Task 4.
- Train-only parameter selection: Task 12d.
- Hive Data Analysis: Task 9a through Spark SQL
  using Hive catalog.
- Official runtime: Distributed V2.0,
  Bootstrap V2.0.1, Spark on YARN.
- Task 4 profiling does not filter or delete raw records.
- Profiling flags do not constitute rejection decisions.
- Any subsequent methodological change requires
  a documented version amendment.
