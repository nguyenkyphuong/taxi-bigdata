# Review bài báo, thiết kế baseline và cải tiến — Sun et al. (2018)

**Trạng thái quy ước (01/12/2026):** chỉ hoàn thành thu thập raw và setup môi trường. Toàn bộ quy trình nghiên cứu bắt đầu lại; kết quả profiling cũ là tài liệu tham khảo, không được tính là nghiệm thu baseline. Tài liệu này đồng bộ với `Ke_hoach_Taxi_BigData_Tai_lap_va_Cai_tien_revised.xlsx`, giữ mã task để truy vết nhưng thực hiện theo thứ tự mới.

## 1. Thông tin bài báo

- **Tên bài báo:** Big Data Trip Classification on the New York City Taxi and Uber Sensor Network
- **Tác giả:** Huiyu Sun, Siyuan Hu, Suzanne McIntosh, Yi Cao
- **Năm xuất bản:** 2018
- **Tạp chí:** Journal of Internet Technology
- **Tập, số, trang:** Volume 19, Issue 2, pp. 591–598
- **DOI:** https://doi.org/10.3966/160792642018031902027
- **Trang bài báo:** https://jit.ndhu.edu.tw/article/view/1679
- **Toàn văn PDF:** https://jit.ndhu.edu.tw/article/viewFile/1679/1687

## 2. Mục tiêu và động lực nghiên cứu

Dữ liệu chuyến đi taxi và Uber tại New York có quy mô lớn, được thu thập trong thời gian dài và chứa thông tin có thể sử dụng để phân tích hoạt động vận chuyển theo không gian và thời gian.

Nghiên cứu của Sun và cộng sự (2018) hướng đến việc khai thác dữ liệu này bằng công nghệ Big Data, xác định khu vực có hoạt động đón khách chiếm ưu thế của từng dịch vụ và phân tích sự thay đổi trong hoạt động của taxi vàng, taxi xanh và Uber.

Các tác giả xem phương tiện vận chuyển như những nút cảm biến di động. Khi chia thành phố thành các vùng không gian nhỏ, dữ liệu đón khách có thể được tổng hợp để xây dựng bản đồ hoạt động vận chuyển và xác định dịch vụ chiếm ưu thế tại từng vùng.

Động lực của nghiên cứu là chuyển dữ liệu chuyến đi quy mô lớn thành thông tin có thể sử dụng trong phân tích đô thị và gợi ý dịch vụ vận chuyển.

## 3. Bài toán nghiên cứu

Bài báo giải quyết các nhiệm vụ chính:

1. Phân tích số lượt đón khách theo khu vực và thời gian.
2. Trực quan hóa phân bố hoạt động của taxi vàng, taxi xanh và Uber.
3. Phân loại một vùng không gian theo dịch vụ có số lượt đón khách chiếm ưu thế.
4. Khai thác kết quả phân loại để phân tích sự thay đổi hoạt động của Uber và xây dựng ứng dụng gợi ý dịch vụ.

Trong bài toán phân loại, nhãn đầu ra thuộc một trong ba lớp: Yellow Taxi, Green Taxi hoặc Uber. Nhãn biểu thị dịch vụ chiếm ưu thế về số lượt đón khách trong vùng, không nhất thiết là dịch vụ duy nhất hoạt động tại đó.

**Phân biệt với đồ án:** Bài báo không xây dựng mô hình phát hiện chuyến taxi bất thường. Đây là bài toán phân loại dịch vụ theo vùng không gian, kết hợp phân tích dữ liệu vận chuyển.

## 4. Dữ liệu nghiên cứu

### 4.1. Nguồn dữ liệu

Bài báo giới thiệu kho dữ liệu Yellow Taxi tại New York từ năm 2009, Green Taxi được bổ sung từ năm 2013, và dữ liệu Uber giai đoạn 2014–2015. Phạm vi phân loại chính được công bố cụ thể là tháng 4–9/2014, không phải toàn bộ các năm kể trên.

Trong thí nghiệm phân loại (§5.3), các tác giả xây dựng sáu bộ dữ liệu theo tháng, từ tháng 4 đến tháng 9 năm 2014. Mỗi bộ dữ liệu bao gồm tọa độ đón khách của ba dịch vụ.

**Phạm vi khác của paper:** §4.1/Fig. 3–4 dùng Uber 2015 (đồ thị theo ngày/tháng từ tháng 1 đến khoảng 01/07/2015; cần xác minh khoảng ngày chính xác và dữ liệu zone). §4.2 so sánh số lượt và tỷ trọng dịch vụ 2014–2015, đồng thời Fig. 5–6 dùng một ngày tháng 4 và một ngày tháng 9/2014. Dataset hiện có chỉ đáp ứng phạm vi 2014; không dùng nó để nhận đã tái lập các biểu đồ 2015. Các phân tích 2015 là nhánh **tái lập phụ P1** (T8a, T12c), ưu tiên thử trước gate T13, không phải cải tiến và không trộn vào huấn luyện 2014. Thiếu dữ liệu thì công bố chỉ tái lập phần phân loại 2014, không nhận đã tái lập toàn bài.

### 4.2. Biểu diễn dữ liệu không gian

Các tác giả chia bản đồ thành các vùng nhỏ dựa trên tọa độ đón khách. Tọa độ vĩ độ và kinh độ được làm tròn đến ba chữ số thập phân để xác định vùng.

Theo bài báo (§5.1), cách chia này tạo ra vùng có diện tích ước tính khoảng 10.000 m². Tác giả cũng nêu khoảng 60.000 vùng cho Manhattan, nhưng con số này không nhất quán với diện tích Manhattan 59,1 triệu m² được nêu ở §4.1: phép chia xấp xỉ cho 10.000 m² cho khoảng 5.910 vùng. Giữ số liệu tác giả dưới dạng paper-reported, không ép số vùng thực nghiệm bằng 60.000. Số ô thực tế phụ thuộc miền không gian, ranh giới và dữ liệu quan sát.

Sau khi ánh xạ các điểm đón khách vào vùng, dữ liệu được sử dụng để xác định dịch vụ có số lượt đón khách chiếm ưu thế và xây dựng tập dữ liệu phân loại.

### 4.3. Phương pháp chia tập dữ liệu

Trong thí nghiệm phân loại theo tháng, tác giả nhóm các tọa độ đón khách vào từng vùng; mỗi vùng hình thành một tập dữ liệu riêng. Theo mô tả tại mục 5.3, mỗi tháng có phép chia ngẫu nhiên **80% huấn luyện / 20% kiểm thử**, Logistic Regression được huấn luyện theo vùng, sau đó accuracy của các vùng được lấy trung bình để thu được accuracy theo tháng.

**Lưu ý về khả năng tái lập:** Bài báo chưa công bố đủ chi tiết về vector đặc trưng đầu vào, định nghĩa nhãn huấn luyện ở cấp từng bản ghi, mã hóa ba lớp, cách xử lý vùng quá ít quan sát hoặc chỉ có một dịch vụ, seed chia dữ liệu và tham số mô hình. Do đó, phần triển khai của nhóm phải **công bố rõ các giả định tái lập**; không được mặc nhiên xem kết quả triển khai mới là bản sao chính xác của thí nghiệm gốc.

### 4.4. Giới hạn thông tin dữ liệu

Bài báo không cung cấp một con số tổng quát, đầy đủ về tổng số bản ghi thô trong toàn bộ dữ liệu đầu vào hoặc dung lượng dữ liệu gốc.

Thí nghiệm lấy ngẫu nhiên ba triệu điểm vị trí là một phân tích cụ thể về sự thay đổi các vùng do Uber chiếm ưu thế, không phải bằng chứng rằng toàn bộ dataset gốc chỉ có ba triệu bản ghi.

Bài báo cũng không cung cấp đầy đủ các thống kê chất lượng dữ liệu như tỷ lệ thiếu, bản ghi trùng lặp, timestamp không hợp lệ và dung lượng sau tiền xử lý.

**Nguồn dữ liệu có thể lấy lại:** Yellow/Green Taxi tháng 4–9/2014 có thể truy cập từ [NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) hoặc [NYC Open Data – Yellow](https://data.cityofnewyork.us/Transportation/2014-Yellow-Taxi-Trip-Data/gkne-dk5s), [NYC Open Data – Green](https://data.cityofnewyork.us/Transportation/2014-Green-Taxi-Trip-Data/2np7-5jsg). Uber tháng 4–9/2014 có bản công khai trong [FiveThirtyEight Uber TLC FOIL Response](https://github.com/fivethirtyeight/uber-tlc-foil-response), gồm hơn 4,5 triệu điểm đón khách trên **toàn bộ sáu tháng** (không phải 4,5 triệu/tháng). Các nguồn này giúp tái tạo phạm vi thí nghiệm, nhưng **chưa xác nhận từng bản ghi trùng tuyệt đối với dữ liệu nhóm tác giả đã dùng**.

Cần kiểm tra schema thực tế trước khi hợp nhất: dữ liệu Uber 2014 chủ yếu có thời điểm/tọa độ đón khách, không có đầy đủ các trường giá cước, quãng đường, điểm trả khách như taxi. Vì vậy, các feature so sánh cả ba dịch vụ phải lấy từ **giao các trường thực sự có** (đặc biệt là thời điểm và tọa độ đón khách).

Do đó, đồ án cần thực hiện profiling trực tiếp trên dữ liệu được tải về, ghi nhận số liệu đo được và lưu bản kê file/hash thay vì suy diễn từ mô tả của bài báo.

## 5. Kiến trúc và phương pháp

### 5.1. Kiến trúc xử lý Big Data

**Figure 1 (tr. 592) là pipeline nghiên cứu; Figure 2 (tr. 592) là thiết kế công nghệ mức cao, không phải trình tự thực thi chi tiết.**

Theo §2–3 và Figure 1, quy trình nghiên cứu gồm nạp dữ liệu vào HPC/HDFS/Hive, thực hiện Big Data analytics để tạo kết quả thống kê ban đầu, tạo heatmap, xây dựng các vùng nhỏ, phân loại bằng dữ liệu lịch sử rồi sử dụng kết quả cho trip suggestion.

| Thành phần | Abstract (tr. 591) | Figure 2 (tr. 592) |
|---|---|---|
| Spark | Data processing và classification | Data Filtering, Data Profiling, Data Analysis, Data Aggregation, MLlib Classification |
| MapReduce | Data Profiling | Data Analysis, Data Adjusting |
| Hive | Data storage | Data Analysis, Database |

Figure 2 còn có liên kết Compare giữa MapReduce và Spark, liên kết Store/Retrieve giữa Spark và Hive, và đường kết nối MapReduce–Hive. Scala code và raw data được đưa từ local filesystem vào HPC cluster. Bài báo không giải thích Compare là so kết quả, thời gian hay cả hai; không công bố benchmark có đối chứng đủ thông tin để tái lập. Abstract và Figure 2 khác nhau ở vị trí Data Profiling. Không có căn cứ khẳng định một trong hai viết nhầm hoặc suy ra MapReduce bắt buộc phải chạy trước Spark.

**Cách tái lập được chọn cho đồ án (implementation choice):** Spark là engine chính theo Figure 2, thực hiện Data Filtering, Data Profiling, Data Analysis, Data Aggregation và MLlib Classification. Hadoop MapReduce là engine độc lập, thực hiện profiling theo Abstract và Data Analysis/Data Adjusting theo Figure 2. T4 dùng Spark khảo sát toàn bộ raw và MapReduce thực hiện phép kiểm tra tương đương tối thiểu (count và các chỉ số chung đã khóa); T9a dùng hai engine trên cùng snapshot để tạo khóa vùng/tháng/dịch vụ và thống kê pickup, đối chiếu từng key. Đây là cách dung hòa Abstract và Figure 2, không khẳng định tác giả chạy đúng các script này. Hive catalog/bảng ngoại tổ chức dữ liệu HDFS và hỗ trợ phân tích qua Spark SQL. Không giả định MapReduce nằm bên trong Spark hoặc là một bước bắt buộc phải hoàn thành trước Spark. Kết quả profiling cũ chỉ tham khảo, không dùng thay bằng chứng mới. Compare thuộc nhánh tái lập; protocol benchmark định lượng có đối chứng là cải tiến.

**Giới hạn triển khai:** paper chạy HPC và sơ đồ nêu Scala; nhóm dùng PySpark/Spark local và Hadoop Streaming/YARN trên Colab một VM, Hive support với embedded Derby, không có HiveServer2 riêng. Đây là lựa chọn kỹ thuật, không phải kiến trúc phần cứng nguyên bản. Xem `environment_setup.md`, `reports/task5_acceptance.json`, `reports/spark_hive_environment.json` và output `notebooks/00_bootstrap_environment.ipynb` để biết cấu hình/bằng chứng.

**Môi trường đã nghiệm thu (không phải kết quả nghiên cứu):** Hadoop 3.4.1/Java 11; Spark/PySpark 4.0.4/Java 17; Hive Metastore 2.3.10 nhúng Derby; HDFS replication 1, YARN MapReduce, Spark local[N]. Task 5 đạt 10/10; bootstrap có output khôi phục 129 file và smoke tests trên runtime 8 CPU, RAM 50,99 GiB, Spark heap 20 GiB. Lần setup ban đầu là 2 CPU/RAM 12,67 GiB/heap 5 GiB. Không coi tài nguyên này cố định; đo lại mỗi phiên. Không nhận đã có full-data Spark ETL/Hive research tables hoặc cluster nhiều máy.

### 5.2. Thuật toán phân loại

Bài báo sử dụng Logistic Regression thông qua Spark MLlib.

Quy trình khái quát theo mô tả của bài báo:

1. Chia bản đồ thành các vùng không gian bằng cách làm tròn tọa độ đến ba chữ số thập phân.
2. Ánh xạ các điểm đón khách của Yellow/Green/Uber vào những vùng này.
3. Tạo bộ dữ liệu huấn luyện và kiểm thử theo vùng, sử dụng dữ liệu lịch sử để phân loại dịch vụ chiếm ưu thế tại vị trí được truy vấn.
4. Huấn luyện Logistic Regression qua Spark MLlib và đánh giá accuracy.
5. Tổng hợp nhãn dự đoán để phân tích khu vực hoạt động của dịch vụ.

Các tác giả sử dụng phương pháp tối ưu L-BFGS để học tham số mô hình. **Tuy nhiên**, phần mô tả và công thức của bài báo không đủ để khẳng định chính xác cách triển khai Logistic Regression **ba lớp**. Cũng cần phân biệt hai khái niệm: (a) dịch vụ thực tế của **mỗi lượt đón khách** và (b) dịch vụ **chiếm ưu thế trong một vùng**. Chúng có liên quan nhưng không phải cùng một nhãn; phần triển khai phải định nghĩa rõ đơn vị dự đoán, nhãn và phép tổng hợp.

Cần phân biệt rõ:

- HDFS là hệ thống lưu trữ phân tán.
- MapReduce là mô hình xử lý dữ liệu phân tán.
- Spark là nền tảng xử lý dữ liệu.
- Logistic Regression là thuật toán học máy.

Các thành phần này có vai trò khác nhau và không thể dùng tên thay thế cho nhau.

## 6. Kết quả thực nghiệm của bài báo

Bài báo báo cáo accuracy trung bình khoảng **85%** trên sáu bộ dữ liệu theo tháng từ tháng 4 đến tháng 9 năm 2014. Accuracy cao nhất đạt **90%** trên dữ liệu tháng 4 năm 2014. Theo mục 5.3, tác giả lấy trung bình accuracy **theo vùng** để thu được accuracy **theo tháng**; chưa có bảng đầy đủ giá trị accuracy từng tháng hay chi tiết về cách xử lý vùng không thể huấn luyện.

Trong một phân tích bổ sung, các tác giả lấy ngẫu nhiên ba triệu điểm vị trí. Khi sử dụng mô hình huấn luyện trên dữ liệu tháng 4 năm 2014, khoảng 600.000 điểm được phân loại vào vùng do Uber chiếm ưu thế. Khi sử dụng mô hình huấn luyện trên dữ liệu tháng 9 năm 2014, con số này tăng lên khoảng 800.000 điểm.

Các kết quả này được dùng để minh họa sự mở rộng của các vùng có hoạt động Uber chiếm ưu thế trong giai đoạn khảo sát.

### Giới hạn khi diễn giải kết quả

Accuracy 85%–90% là chỉ số của bài toán phân loại dịch vụ theo vùng. Nó không thể được dùng làm baseline cho bài toán phát hiện chuyến đi bất thường.

Figure 2 có liên kết Compare giữa Spark và MapReduce, nhưng bài báo không công bố benchmark đối đầu trực tiếp đủ chi tiết trên cùng tác vụ, cùng dữ liệu và cùng điều kiện tài nguyên. Vì vậy, bài báo không chứng minh Spark nhanh hơn MapReduce theo một tỷ lệ cụ thể.

## 7. Đánh giá ưu điểm và hạn chế

### 7.1. Ưu điểm

- Xây dựng pipeline khai thác dữ liệu chuyến đi quy mô lớn.
- Kết hợp HDFS, Hive, MapReduce và Spark.
- Phân tích cả không gian và thời gian.
- Kết hợp xử lý dữ liệu với một thuật toán phân loại cụ thể.
- Có kết quả thực nghiệm trên sáu bộ dữ liệu theo tháng.
- Minh họa khả năng ứng dụng kết quả phân tích trong gợi ý dịch vụ vận chuyển.

### 7.2. Hạn chế và khoảng trống có thể phát triển

**Hạn chế 1 — Chưa công bố benchmark MapReduce–Spark có đối chứng.** Figure 2 đã thể hiện Compare; hai engine có các chức năng chồng lấn nhưng bài báo không mô tả protocol so sánh. Paper không chứng minh nền tảng nào nhanh hơn trên cùng một tác vụ/dataset/cấu hình, đồng thời chưa công bố đầy đủ runtime, throughput, speedup, p95/p99 latency.

**Hạn chế 2 — Thiếu chi tiết để tái lập Logistic Regression ba lớp.** Paper mô tả huấn luyện theo vùng nhưng chưa chỉ rõ toàn bộ feature, phép gán nhãn ở cấp bản ghi, xử lý vùng thiếu lớp, siêu tham số và seed. Đây là khoảng trống về **reproducibility**, không phải bằng chứng mô hình gốc triển khai sai.

**Hạn chế 3 — Đánh giá mô hình chưa đầy đủ.** Chủ yếu dùng accuracy, trong khi số chuyến Yellow Taxi lớn hơn Green Taxi và Uber. Cần bổ sung Macro-F1, precision/recall từng lớp, confusion matrix và baseline dự đoán lớp đa số; đồng thời phân biệt trung bình **các vùng** với trung bình **các chuyến**.

**Hạn chế 4 — Phân loại chủ yếu theo không gian, chưa có đánh giá dự đoán theo thời gian ngoài mẫu.** Có thể khảo sát thêm tác động của giờ trong ngày, thứ trong tuần và thống kê lịch sử, hoặc thiết kế bài toán dự báo dịch vụ chiếm ưu thế ở thời điểm tiếp theo. Tuy nhiên, nếu đổi mục tiêu dự đoán thì **không được so sánh trực tiếp** accuracy với con số 85% của paper.

**Hạn chế 5 — Thiếu đánh giá thời gian phản hồi khi vận hành.** Mô hình gợi ý dịch vụ được giới thiệu ở mức ứng dụng; paper chưa cung cấp bộ số liệu phục vụ đánh giá p50/p95/p99 latency, tải đầu vào, độ trễ xử lý luồng, hoặc khả năng mở rộng theo kích thước cụm.

**Không nên coi "chưa phát hiện chuyến đi bất thường" là thiếu sót chính của paper.** Phát hiện bất thường là một **bài toán khác**. Đặc biệt, dữ liệu Uber 2014 thiếu những trường quan trọng của chuyến đi (chẳng hạn quãng đường/giá cước) nên việc chuyển trọng tâm sang bất thường sẽ khiến nhóm khó đối chiếu chất lượng thuật toán với baseline đã chọn.

**Lưu ý diễn giải khoa học:** Sự tăng hoạt động của Uber đồng thời với giảm thị phần Yellow Taxi không tự nó chứng minh quan hệ nhân quả; phần trình bày đồ án nên nói "mối liên hệ/biến động cùng thời kỳ" trừ khi có thiết kế kiểm định nhân quả.

## 8. Phần kế thừa và phần mở rộng của đồ án

### 8.1. Phần kế thừa — tái lập baseline (bắt buộc)

Đồ án giữ **bối cảnh, mục tiêu phân loại dịch vụ và toàn bộ phạm vi dữ liệu thí nghiệm chính** của Sun và cộng sự (2018):

1. **Dữ liệu:** ba nguồn Yellow Taxi, Green Taxi, Uber, đủ **sáu tháng từ 04/2014 đến 09/2014**. Dự kiến 18 phần dữ liệu theo cặp `(dịch vụ, tháng)`; số lượng file vật lý có thể khác vì cách nhà cung cấp đóng gói. Không lấy mẫu 3 triệu điểm để thay cho tập huấn luyện đầy đủ; thí nghiệm 3 triệu điểm trong paper chỉ phục vụ phân tích thay đổi vùng Uber.
2. **Cơ sở hạ tầng:** đưa dữ liệu thô lên Hadoop HDFS; dùng Hive Metastore/bảng ngoại và Spark SQL trên HDFS để quản lý và truy vấn; dùng Spark cho filtering, profiling, phân tích, aggregation, ánh xạ vùng và huấn luyện ML; dùng MapReduce độc lập cho profiling theo Abstract và data adjusting/analysis để đối chiếu. Khóa protocol trước khi bắt đầu công việc nghiên cứu; không mặc định kế thừa trạng thái DONE của profiling cũ. Không xem Hive là tùy chọn trong kiến trúc đồ án hiện tại.
3. **Phân vùng không gian:** làm tròn pickup latitude/longitude đến **ba chữ số thập phân** để tạo mã vùng theo paper. Ghi rõ cách làm tròn, hệ tọa độ và trường hợp biên; dùng cùng một cách cho cả ba dịch vụ.
4. **Baseline ML:** Logistic Regression trên Apache Spark, ưu tiên theo từng vùng; cách triển khai đa lớp là giả định cần khóa (paper nêu ba lớp nhưng công thức nhị phân), chia ngẫu nhiên 80/20 theo thiết kế thí nghiệm, lưu seed, tập mẫu và phiên bản thư viện. Cố gắng tái lập quy trình huấn luyện và lấy trung bình accuracy theo vùng như mục 5.3.
5. **Kết quả nền:** heatmap, tỷ lệ pickup theo dịch vụ/vùng/tháng; accuracy từng tháng; trung bình sáu tháng; báo cáo số vùng hợp lệ và bị loại. So sánh định tính với các mô tả trong paper và đối chiếu 85% trung bình/90% tháng 4.

**Phân định ba mức tái lập:**

- **Paper-reported:** số 85% và 90% do tác giả công bố, **không phải** kết quả nhóm đã tự chạy.
- **Paper-inspired reproduction:** thí nghiệm do nhóm triển khai trên sáu tháng dữ liệu tương đương, dùng giả định có tài liệu hóa ở nơi paper thiếu chi tiết.
- **Exact reproduction:** chỉ được sử dụng nếu có đủ quy trình, feature, nhãn, split, code và nguồn dữ liệu để chứng minh gần như giống nguyên bản; với tài liệu hiện có, **không nên nhận đã tái lập chính xác**.

**Rủi ro kỹ thuật quan trọng:** paper viết "mỗi vùng một classifier", nhưng có thể có vùng quá ít dữ liệu hoặc chỉ một lớp. Nhóm cần thử tái lập cách này trên dữ liệu thực và công bố số vùng không thể huấn luyện. Nếu chi phí quá lớn hoặc không thể thực hiện nhất quán, sau pilot chỉ trên train/validation và trước khi mở test, được phép xây dựng **baseline Logistic Regression toàn cục theo từng tháng** (với tọa độ/mã vùng là feature) như một *phiên bản điều chỉnh*, nhưng phải công bố đây là thay đổi phương pháp và **không so sánh đồng nhất tuyệt đối** với 85% của paper.

### 8.2. Phần mở rộng thứ nhất — cải tiến mô hình phân loại không gian–thời gian (trọng tâm ML)

**Đề xuất:** *Spatio-Temporal Feature Engineering + Random Forest Classifier* (có thể thử XGBoost phân tán khi tài nguyên cho phép). Mục đích là kiểm định xem đặc trưng không gian–thời gian và mô hình phi tuyến có cải thiện việc dự đoán lớp dịch vụ so với Logistic Regression không.

**Thiết kế theo hai nhánh để bảo đảm so sánh công bằng:**

**Nhánh A — so sánh trực tiếp trên cùng một nhiệm vụ và cùng tập kiểm thử (bắt buộc):**

- Duy trì **đơn vị dự đoán và cách xác định nhãn như baseline nhóm đã định nghĩa**. Một phương án tái lập thực dụng là: **mỗi bản ghi = một lượt đón khách; nhãn gốc = Yellow/Green/Uber của lượt đó**; sau khi mô hình dự đoán theo điểm, mới tổng hợp dự đoán trong một vùng để suy ra dịch vụ có tần suất cao nhất. Đây là một **giả định triển khai**, vì paper không mô tả nhãn cấp bản ghi đủ rõ.
- Cùng dữ liệu tháng 4–9/2014, cùng quy tắc làm sạch, cùng train/test 80/20, cùng seed, cùng phép đo accuracy theo vùng và cùng tập vùng có thể đánh giá.
- So sánh ít nhất ba cấu hình: `A1 = Logistic Regression + tọa độ` (baseline của nhóm); `A2 = Random Forest + cùng bộ feature A1` (đo đóng góp thuật toán); `A3 = Random Forest + tọa độ + giờ/thứ + các feature lịch sử hợp lệ` (đo đóng góp feature engineering). Nếu huấn luyện theo vùng như paper không khả thi, cả A1/A2/A3 phải dùng **cùng thiết kế toàn cục đã công bố**, không đổi cách đánh giá giữa chừng.
- Feature có thể gồm `pickup_latitude`, `pickup_longitude`, `hour_of_day`, `day_of_week`, `is_weekend`, `region_id`/đặc trưng vùng. Các thống kê như mật độ/tỷ lệ pickup lịch sử chỉ được tính từ **tập huấn luyện** (ưu tiên out-of-fold cho từng điểm train để tránh target encoding leakage) hoặc từ thời gian **trước thời điểm dự đoán**; không được lấy thông tin từ tập test để tạo feature cho test.
- `service_type` dùng làm nhãn, **không được đưa vào feature**. Không đưa các trường chỉ taxi có mà Uber 2014 không có vào phép so sánh chung. Nếu dùng dữ liệu đón khách cùng cửa sổ để tính sẵn nhãn "dịch vụ chiếm ưu thế", phải tránh dùng chính các số đếm đó như feature dự đoán nhãn vì sẽ gây **target leakage**.

**Nhánh B — bài toán mở rộng theo thời gian (giá trị nghiên cứu bổ sung, đo riêng):**

- Mục tiêu mới: dự đoán **dịch vụ sẽ chiếm ưu thế tại `(vùng, khung giờ kế tiếp)`** từ các lượt đón khách **đã quan sát trong quá khứ**. Đây là dự báo về phân bố dịch vụ, hữu ích hơn cho quyết định theo giờ nhưng **không giống** nhãn/vấn đề của paper.
- Vì vùng 0,001 độ có thể rất thưa trong từng giờ, khảo sát thêm độ phân giải không gian lớn hơn (ví dụ nhóm nhiều ô nhỏ thành ô lớn), cửa sổ 3–6 giờ hoặc quy tắc mức hỗ trợ tối thiểu. Báo cáo số ô-thời gian thiếu dữ liệu và cách xử lý.
- Feature: số chuyến ba dịch vụ trong những khung giờ trước, tỷ lệ thị phần quá khứ, `hour`, `day_of_week`, số chuyến ở vùng lân cận trong quá khứ. Nhãn: dịch vụ có số pickup cao nhất ở **khung giờ mục tiêu** (quy tắc hòa rõ ràng). Không sử dụng số chuyến tương lai để tạo feature.
- Tách thời gian gợi ý: tháng 4–7 train, tháng 8 validation, tháng 9 test; có thể kiểm chứng thêm bằng rolling-origin backtesting. So sánh `LR_temporal` và `RF_temporal` trên **cùng** tập dự báo, báo cáo Accuracy/Macro-F1/Recall từng lớp. **Không đem accuracy nhánh B so trực tiếp với 85% của Sun et al.**

**Tiêu chí thành công (đề xuất nghiệm thu):** mô hình cải tiến được chọn bằng validation có Δ accuracy trung bình theo vùng > 0 so với A1 trên **cùng protocol** và cùng tập test; báo thêm Macro-F1, recall từng lớp, coverage, chi phí và mọi suy giảm. Không được bỏ vùng/mẫu để làm đẹp chỉ số. Nếu không vượt A1, kết luận mục tiêu cải tiến chưa đạt; đồng thời nhóm báo cáo trung thực việc kết quả có vượt mốc bài báo công bố hay không. 85% (trung bình sáu tháng) và 90% (tháng 4) là các **mốc tham chiếu**, không phải mục tiêu có thể cam kết trước thực nghiệm; nếu protocol khác phải nêu rõ lý do không so sánh trực tiếp.

### 8.3. Phần mở rộng thứ hai — Big Data benchmark và đo độ trễ (trọng tâm hệ thống)

**Mục đích:** Bù vào khoảng trống đo lường hiệu suất của paper, đáp ứng yêu cầu **Hadoop + Spark + đo thời gian/độ trễ**.

**(a) Benchmark batch trên toàn bộ dữ liệu:**

- Chọn một tác vụ tương đương trên cùng input HDFS, ví dụ: `groupBy(month, region_id, service_type).count()` để tính số pickup theo vùng/tháng/dịch vụ.
- Cài đặt bằng **Hadoop MapReduce** và **Spark SQL**; dùng cùng điều kiện dữ liệu, phần cứng, ngân sách CPU/RAM, cách lưu kết quả; ghi rõ Spark local và MapReduce/YARN khác mô hình cấp phát; phân biệt chạy nóng/lạnh, tránh để chỉ một bên có lợi thế cache.
- Đo trên 25%, 50%, 75%, **100%** dữ liệu (mức 100% **bắt buộc**), chọn các tập con bằng quy tắc hash/seed cố định để có thể lặp lại; ít nhất ba lần/mức. Báo cáo `elapsed_seconds`, `records_per_second`, `speedup = T_MapReduce / T_Spark` trên mỗi quy mô. Đây là **protocol benchmark mở rộng của nhóm**, không phải benchmark định lượng đã được paper công bố; ý tưởng Compare đã có ở Figure 2.
- Có thể bổ sung scalability theo 1/2/3 worker (nếu triển khai được cụm nhiều node) và lưu log Spark UI/YARN/MapReduce job history. **Spark chạy ở local mode không đủ để chứng minh khả năng mở rộng cụm phân tán**; nếu dùng local phải ghi hạn chế.

**(b) Đo thời gian pipeline ML và phục vụ truy vấn (bắt buộc):**

- Đo riêng `read`, `clean`, `spatial_mapping`, `feature_generation`, `training`, `inference`, `write`, `end_to_end` bằng đồng hồ monotonic trước–sau hành động thực thi Spark. Trong Spark có lazy evaluation: phải gọi một **action** thích hợp để phép đo thực sự bao gồm công việc, không chỉ đo bước khai báo DataFrame.
- Báo cáo thêm số record trước/sau làm sạch, kích thước dữ liệu, số partition, CPU/RAM/worker, Spark/Hadoop version, số lần thử. So sánh thời gian huấn luyện và suy luận A1/A2/A3, kiểm tra đánh đổi *accuracy ↔ runtime*. Bắt đầu ghi elapsed và throughput từ T4/T6/T9a/T11/T12a, không đợi nhánh benchmark. Đo cold start riêng và warm end-to-end serving latency p50/p95/p99 trên một workload tọa độ cố định (số query, vùng, tải/concurrency, máy, phiên bản model, thời điểm bắt đầu/kết thúc). Đề xuất SLO warm p95 ≤ 1 giây cho model đã nạp, chốt sau pilot và trước đo chính thức, không phải số paper hay số đã đo. So sánh trước/sau tối ưu trên cùng workload; mục tiêu giảm p95 và đạt SLO, theo dõi p99, throughput, tỷ lệ lỗi, coverage và quality. Nếu không đạt, công bố chưa đạt. Không tính việc nạp model là warm latency; nếu có geocoding mạng thì đo riêng và end-to-end cả ứng dụng.

**(c) Structured Streaming và latency (phần tăng sức thuyết phục, ưu tiên khi đủ thời gian):**

- Phát lại các bản ghi lịch sử theo luồng thông qua **Kafka → Spark Structured Streaming**, hoặc triển khai nhẹ hơn bằng **file source → Spark Structured Streaming**. Đây là **mô phỏng dữ liệu thời gian thực từ dữ liệu cũ**, không phải nguồn sự kiện live 2014.
- Dùng model đã huấn luyện để dự đoán nhãn hoặc thống kê pickup theo vùng/khung giờ, ghi kết quả xuống storage/serving table và đưa lên dashboard. Không bắt buộc huấn luyện lại model trên từng micro-batch.
- Đóng dấu `ingest_timestamp` lúc phát lại và `output_timestamp` khi bản ghi thực sự đến nơi nhận kết quả để đo **end-to-end latency = output_timestamp − ingest_timestamp**. Báo cáo **p50, p95, p99** và throughput tại nhiều tốc độ phát thử. Phân biệt với `triggerExecution`/`durationMs` của Spark (thời gian xử lý micro-batch), vốn **không tự động bằng end-to-end latency**.
- Ghi rõ tốc độ replay (records/s), trigger interval, watermark, tỷ lệ bản ghi trễ/bị loại (nếu có), trường hợp hệ thống backlog và độ lệch đồng hồ nếu sender/receiver ở hai máy.

**Kiến trúc đề xuất cho nhánh cải tiến (chỉ sau gate T13):** tái sử dụng snapshot HDFS/Hive, split và protocol baseline đã khóa → bổ sung feature không gian–thời gian từ train → LR/RF trên cùng test → so sánh chất lượng và chi phí → benchmark batch có đối chứng → historical replay/Structured Streaming và demo nếu đủ điều kiện. Không đưa feature thời gian hoặc RF vào baseline gốc.

## 9. Thiết kế baseline và tiêu chí đánh giá

### 9.1. Bộ dữ liệu và quy trình tái lập

| Thành phần | Quy định bắt buộc | Chứng cứ bàn giao |
|---|---|---|
| Nguồn | Yellow, Green, Uber: đủ sáu tháng 04–09/2014 | `data_manifest.csv` gồm URL, tên file, số byte, checksum |
| Phạm vi | Dùng **100% các bản ghi hợp lệ** của sáu tháng; không lấy mẫu thay bài chạy chính | row count theo tháng/dịch vụ; số dòng bị loại theo nguyên nhân |
| Quy tắc làm sạch | Kiểm tra null, lat/lon ngoài NYC, timestamp sai, bản ghi trùng; nêu ngưỡng rõ | `data_quality_report.md/json` |
| Phân vùng | Lat/lon làm tròn 3 chữ số sau dấu phẩy như paper | code + ví dụ mapping; số vùng theo tháng |
| Train/test | Random 80/20 cho nhánh so sánh paper; seed và mã vùng cố định | tập ID train/test hoặc manifest và seed |
| Train/test theo thời gian | Nếu làm nhánh dự báo: Apr–Jul / Aug / Sep; không random trộn tương lai vào quá khứ | cấu hình + số mẫu train/val/test |
| Nhãn | Định nghĩa chính xác **nhãn cấp chuyến** và **dịch vụ chiếm ưu thế cấp vùng**; quy tắc hòa | `label_definition.md` |
| Feature | Đặc trưng khả dụng cho cả ba dịch vụ, xây dựng không dùng test/tương lai | `feature_schema.md` và kiểm tra leakage |
| Hạ tầng | HDFS, Spark, Hive catalog, MapReduce/YARN; đối chiếu tác vụ chung theo Figure 2 | cấu hình runtime, phiên bản, tài nguyên và log |

**Điểm cần chốt trước khi viết code:** Paper không cho công thức đầy đủ từ tọa độ → nhãn huấn luyện → Logistic Regression → nhãn vùng. Nhóm cần ghi một **spec tái lập** ngắn, mô tả hàng dữ liệu, nhãn, feature và cách lấy trung bình accuracy. Mọi model được so sánh trong nhánh A phải dùng chung spec này.

### 9.2. Ma trận thí nghiệm Machine Learning

| Mã | Mô hình | Feature | Cách đánh giá | Vai trò |
|---|---|---|---|---|
| P | Logistic Regression paper | Chưa được công bố đủ chi tiết | 85% trung bình, 90% tháng 4 (paper-reported) | Mốc tham chiếu lịch sử, **không phải kết quả tự chạy** |
| A1 | Logistic Regression (PySpark ML) | Lat/lon, xử lý không gian tối giản theo spec nhóm | Sáu tháng, 80/20, cùng tập test | Baseline tái lập có công bố giả định |
| A2 | Random Forest (PySpark ML) | **Giống A1** | Sáu tháng, **cùng split và metric với A1** | Đánh giá lợi ích đổi thuật toán |
| A3 | Random Forest (PySpark ML) | A2 + giờ, thứ, cuối tuần, các đặc trưng lịch sử không leakage | Sáu tháng, **cùng split và metric** | Đánh giá lợi ích thêm feature |
| B1 | Logistic Regression | Feature lịch sử cho `(vùng, khung giờ)` | Temporal holdout riêng | Baseline dự báo thời gian mở rộng |
| B2 | Random Forest | Giống B1 | Temporal holdout riêng | Cải tiến dự báo thời gian; **không so 85%** |

**Mỗi thí nghiệm ML cần báo cáo:**

- Accuracy **từng tháng**; trung bình sáu tháng; chênh lệch so với A1 bằng **điểm phần trăm**.
- **Macro-F1**, weighted-F1, precision/recall từng lớp và confusion matrix để không che giấu việc lớp Yellow Taxi quá lớn.
- Accuracy **trung bình theo vùng** (theo paper) và accuracy **trên toàn bộ bản ghi** (có trọng số theo quy mô vùng); hai cách tính có thể khác nhau.
- Số vùng/record đủ điều kiện đánh giá; cách xử lý vùng chỉ có một lớp hoặc rất ít điểm; kết quả của majority-class baseline.
- Thời gian train, inference, tổng thời gian pipeline, tài nguyên tiêu thụ; nhiều lần chạy với seed được lưu.

**Đối chứng bổ sung:** B = Logistic Regression + feature mới giống A3 để tách đóng góp feature khỏi thuật toán (P1); B không thay A1. Chỉ chọn model/siêu tham số bằng train/validation, khóa trước khi mở test. Nhánh B1/B2 dự báo thời gian là một bài toán riêng, không dùng kết quả để chứng minh vượt paper.

**Cách phát biểu kết quả đúng:** Chỉ khi cùng task/nhãn/đơn vị đo, phạm vi sáu tháng, phương pháp chia và cách tổng hợp accuracy đủ tương đương mới được tuyên bố "vượt accuracy của paper". Nếu không, chỉ nên nói **"A2/A3 cải thiện so với baseline A1 do nhóm tái lập"**, kèm mức 85%/90% để tham chiếu, không gán quan hệ thắng thua trực tiếp.

### 9.3. Ma trận thí nghiệm hệ thống

| Bài test | Input | Biến so sánh | Chỉ số đầu ra |
|---|---|---|---|
| T1 – Batch engine | Dữ liệu đủ sáu tháng | Hadoop MapReduce vs Spark SQL trên **cùng group-by** | Runtime, records/s, speedup |
| T2 – Data scalability | 25/50/75/100% dữ liệu, **không thay kết quả chính full-data** | Quy mô dữ liệu | Runtime, throughput, đường tăng chi phí |
| T3 – Cluster scalability | Toàn bộ dữ liệu | Số worker/cores cố định theo từng cấu hình | Runtime, speedup, scaling efficiency |
| T4 – ML trade-off | Cùng sáu tháng/split | LR vs RF, feature cơ bản vs feature mở rộng | Accuracy/Macro-F1 vs train/inference time |
| T6 – Serving latency (P0) | Cùng bộ tọa độ truy vấn/tải/máy | Baseline trước và sau tối ưu; cold/warm tách riêng | p50/p95/p99, error rate, throughput, coverage; SLO đạt/chưa đạt |
| T5 – Streaming replay (P1) | Luồng dữ liệu lịch sử được phát lại | Tốc độ đầu vào/trigger interval | p50/p95/p99 latency, throughput, backlog |

**Công thức và cách đo:**

- `Accuracy = số dự đoán đúng / số quan sát kiểm thử` (áp dụng ở **cùng đơn vị đánh giá**).
- `Macro-F1 = (F1_Yellow + F1_Green + F1_Uber) / 3`.
- `Throughput = số bản ghi xử lý thành công / số giây thực thi`.
- `Speedup_batch = T_MapReduce / T_Spark` (chỉ trên **cùng task và điều kiện**).
- `Scaling_efficiency = (T_1 / T_p) / p` khi so sánh `p` worker cùng loại với 1 worker.
- `End-to-end latency = thời điểm output được nhận − thời điểm input được bơm vào hệ thống replay`.
- `P95 latency`: 95% quan sát có latency **không lớn hơn** giá trị này.

Để kết quả tin cậy, đặt mục tiêu chạy tối thiểu ba lần/mức, bắt buộc ít nhất một full-run mỗi engine trên cùng điều kiện; nếu thiếu lần lặp, ghi số lần và giới hạn. Báo cáo **median** và độ biến thiên khi có lặp; ghi rõ các lần warm-up/cache, đặt tên cột đơn vị (`seconds`, `records/s`, `milliseconds`) và lưu raw log. Không suy diễn độ trễ thực tế ở năm 2014 từ hiệu giữa timestamp lịch sử với đồng hồ hiện tại.

### 9.4. Tiêu chí đạt yêu cầu của giảng viên (giữ từ kế hoạch gốc)

| Yêu cầu giảng viên | Cách chứng minh trên đồ án |
|---|---|
| 1. Hadoop, Spark, ML | Data nằm trong HDFS, chạy Spark ETL/Spark ML; có job/log/screenshot cluster; benchmark thêm MapReduce |
| 2. Baseline là paper | Review có dẫn chính xác; code LR tái lập với spec giả định rõ; trích 85% và 90% đúng ngữ cảnh |
| 3. Thuật toán vượt paper, chạy đủ dữ liệu | Chạy **đủ sáu tháng, cả ba dịch vụ**; so A1/A2/A3 cùng protocol; kiểm tra mốc 85%/90% **nếu thật sự đủ điều kiện so sánh**; không cam kết kết quả chưa đo |
| 4. Hay, có tính thời đại | Phân loại dịch vụ theo thời gian, heatmap động, streaming/replay, dashboard; mô tả rõ giá trị vận hành, không gọi dữ liệu 2014 là "real-time data" |
| 5. Đo thời gian và độ trễ | Thời gian từng bước batch/ML ngay từ baseline, throughput, speedup; đo serving end-to-end p50/p95/p99 bắt buộc, SLO warm p95 đề xuất ≤1s và trước/sau tối ưu; nếu có streaming thì đo latency riêng |

### 9.5. Quy trình thực hiện chính thức từ trạng thái môi trường đã hoàn thành

Bảng kế hoạch mới giữ 37 mã task để truy vết nội dung gốc nhưng **đổi thứ tự thực hiện**. Chỉ T1–3 (raw) và T5 (môi trường) được ghi DONE. T4 cũ không được tính là hoàn thành pipeline mới. Thứ tự bên dưới là thiết kế triển khai từ Figure 1, Figure 2 và §4–6; không phải thứ tự từng lệnh do tác giả công bố.

```text
ĐÃ CÓ: raw 04–09/2014 + Hadoop/HDFS/YARN + Spark/Hive + bootstrap
                               |
                T8: khóa protocol tái lập (P0)
                               |
               HDFS raw / manifest (Drive lưu bền)
                    /                          \
           Spark                            MapReduce/YARN
      Profiling (Fig 2)              Profiling (Abstract)
      Filtering / Analysis           Data Adjusting / Analysis
      Aggregation                    đối chiếu count/keys
                    \                          /
                     Compare (T4, T9a)
                               |
                 HDFS Parquet + Hive catalog (T6–7)
                               |
              Grid / thống kê pickup / heatmaps (T9/9a)
                               |
              Split 80/20 → pilot train-only → LR theo vùng
                          (T10, T12d, T11)
                               |
         Accuracy theo vùng/tháng (T12) + 3M query (T12a)
            + Trip suggestion & serving latency (T12b)
                               |
        T13: GATE baseline 2014 (nhánh 2015 T8a/T12c nếu đủ)
                               |
           CẢI TIẾN ML: A2 / A3 / ablation (T14–19)
                               |
         BENCHMARK & TỐI ƯU: full-data, runtime, latency (T20–25)
                               |
             DEMO / REPLAY tùy chọn / NGHIỆM THU (T26–31)
```

Sơ đồ rút gọn: T4 kiểm tra raw bằng cả hai engine; T6–7 tạo snapshot chuẩn hóa trước T9; T9a chạy Compare trên snapshot đó. Hai nhánh không phải tuần tự và MapReduce không nằm trong Spark. Hive catalog dùng để lưu metadata/truy vấn dữ liệu HDFS trong các stage nghiên cứu.

| Thứ tự / Task | Công việc chính | Điều kiện nghiệm thu |
|---|---|---|
| T1–3, T5 | Raw và setup môi trường (DONE) | 129 CSV, 94.958.638 records, 13,55 GB; Task 5 10/10, bootstrap; hồ sơ nguồn Uber xác nhận T4 |
| T8 | Khóa protocol trước nghiên cứu | Quy tắc schema, timezone, lọc, duplicate, nhãn, feature, split, fallback, tie, metric, workload và timing; version trước test |
| T4 | Spark Data Profiling + MapReduce theo Abstract | Chạy raw toàn bộ; thống kê theo 18 cặp tháng/dịch vụ; đối chiếu chỉ số chung, lưu nguồn/hash; không dựa vào profiling cũ để đánh dấu DONE |
| T6 | Spark Filtering & chuẩn hóa | Giữ lat/lon gốc, stable ID, provenance; accepted + rejected = raw, lý do loại rõ; đo action; Parquet phân vùng month/service |
| T7 | Chốt snapshot HDFS/Hive | Đủ 18 cặp; query Hive catalog/Spark SQL; lưu manifest, DDL, checkpoint; tất cả accepted vào nghiên cứu |
| T8a (P1, có thể song song) | Xác minh dữ liệu 2015 | Nguồn riêng, vùng/zone lookup và mẫu số; không trộn training 2014 |
| T9 | Spatial grid 3 chữ số | Region khác zone; rounding rule, số ô quan sát, support, tie; không ép 60.000 |
| T9a | §4.2 heatmap, pickup analysis, Figure 2 Compare | 4 heatmap Yellow/Uber Manhattan April/September; cùng ngày quy tắc/extent/scale. Spark và MR tạo cùng key và count từ snapshot, kiểm tra khớp, đo thời gian |
| T10 | Split 80/20 theo tháng | Stable ID, seed, test cố định; không dùng test cho feature/tuning |
| T12d | Pilot LR theo vùng trước full-run | Chỉ train/validation; feasibility, fallback cho vùng một lớp/thưa; nếu global, khóa thay đổi trước test |
| T11 | A1 Logistic Regression theo vùng | 6 tháng, toàn bộ accepted vào split; Spark MLlib, feature tọa độ gốc, nhãn pickup là giả định; log fit/predict/coverage |
| T12 | Đánh giá paper-like | Mean accuracy vùng → tháng → sáu tháng; thêm pickup accuracy, macro-F1, confusion, majority train-only, dominant-region agreement và coverage |
| T12a | 3 triệu điểm April/September (P0) | Cùng query points và seed; đếm ~600k→800k là mốc paper; báo vào/ra Uber, unknown và runtime |
| T12b | Trip suggestion (P0) | Vị trí → điểm lân cận → classifier → majority; test tọa độ, unknown/tie, cold/warm p50/p95/p99 |
| T12c (P1) | Fig 3–4, thị phần 2014–2015 | Chỉ chạy khi đủ nguồn và mẫu số; nếu thiếu, ghi rõ phần chưa tái lập |
| T13 | GATE baseline | Hoàn thành tất cả P0, snapshot/split/model/metric/log; không bắt buộc đạt đúng 85%; ghi phần 2015 chưa tái lập; không RF trước gate |
| T14–18 | Cải tiến cùng nhiệm vụ | A2 RF cùng feature, A3 RF+feature, B LR+feature nếu có; tuning validation; test chung; báo Δ accuracy, Macro-F1/recall/coverage/runtime |
| T19 (P2) | Dự báo thời gian ngoài mẫu | Nhiệm vụ mới, đánh giá riêng; không so trực tiếp với paper |
| T20–25 | Benchmark và tối ưu hệ thống | Dùng lại Compare task; full-run mỗi engine, 25/50/75/100%, đo action, median/lặp, p95/SLO, tài nguyên, output equivalence |
| T26–28 | Replay/demo | P1; nếu thực hiện streaming đo end-to-end latency riêng; dashboard dùng model/artifacts đã khóa |
| T29–31 | Nghiệm thu và báo cáo | Full-data evidence, các con số đo thực, kết luận đạt/chưa đạt yêu cầu giảng viên; không cần rerun nếu checkpoint/log đầy đủ |

### 9.6. Đặc tả baseline khả thi — lựa chọn triển khai cần khóa tại T8

Paper không công bố đủ để exact reproduction, vì vậy đây là **spec đề xuất**, không phải tuyên bố tác giả làm đúng như vậy.

- Một observation là một pickup, `y` là dịch vụ thực tế của pickup, `X = [pickup_latitude, pickup_longitude]` **tọa độ gốc**. `region_id` = làm tròn hai tọa độ 3 chữ số với quy tắc nửa bước được công bố. Với mô hình riêng từng vùng, không dùng tọa độ đã làm tròn làm feature duy nhất vì chúng là hằng số trong vùng. Không đưa giờ/thứ/feature lịch sử/RF vào A1.
- Chia random 80/20 theo tháng, lưu stable ID và seed; group theo region để train/test. Multinomial Logistic Regression Spark MLlib (family, regularization, maxIter, tol và optimizer thực tế ghi rõ; paper nêu L-BFGS). Nếu một lớp/thiếu support thì fallback majority chỉ từ train; nếu không có train thì unknown. Chốt ngưỡng support trên train/validation trước khi mở test; báo tất cả vùng/mẫu, failed fit, fallback, unknown. Nếu không thể fit vùng trên tài nguyên hiện có, dùng global LR theo tháng **phiên bản điều chỉnh**, báo rõ sai khác; không nhận là bản tái lập đúng kiến trúc vùng.
- Metric chính: `acc(m,r)=correct_test(m,r)/n_test(m,r)`; `acc(m)=mean_r acc(m,r)` trên vùng có test, bao gồm dự đoán fallback; unknown tính không đúng trong metric toàn bộ và báo coverage riêng. `acc_6m=mean_m acc(m)` trên sáu tháng. Báo metric vùng có model riêng như phân tích phụ, không bỏ vùng để nâng điểm. Accuracy theo pickup = tổng correct/tổng test; không so trực tiếp với mean vùng. Macro-F1/recall/precision ba lớp có quy tắc zero support công bố; majority train-only toàn cục và theo vùng là đối chứng, không thay baseline paper.
- Nhãn dominant region khác nhãn pickup: thống kê thực tế trên test chỉ dùng **đánh giá**; dự đoán dominant region từ tổng hợp dự đoán điểm hoặc xác suất theo quy tắc đã khóa. Báo agreement theo region (tập vùng có support, tie/unknown công bố) riêng với accuracy pickup trung bình vùng. Với truy vấn vị trí, chọn điểm lân cận theo quy tắc seed/radius/n đã khóa, dùng cùng model và majority. Không dùng số đếm test như feature hoặc nhãn huấn luyện.
- 3 triệu điểm là query points dùng chung cho April/September, không phải training. Khóa miền và phân phối lấy mẫu, seed, cách xử lý điểm ngoài vùng/unknown; đếm chuyển vào/ra Uber và phần giao. Chênh ròng 200.000 không tự chứng minh đúng 200.000 điểm chuyển từ taxi sang Uber. Ví dụ tọa độ thứ ba của paper (40.0500, -69.0500) nằm ngoài miền NYC thông thường; giữ nguyên trích dẫn, không bịa kết quả kiểm chứng.
- Chính sách GPS/duplicate là implementation choice, không phải quy tắc paper. Kiểm tra timezone, không tự loại mọi bản ghi giống nhau; báo phân tích độ nhạy nếu ảnh hưởng kết quả. Giữ raw nguyên trạng. Dùng tất cả accepted trong cả sáu tháng; nếu thiếu tài nguyên, xử lý tuần tự theo tháng và theo nhóm vùng, không dùng sample thay full-data. Báo raw coverage, accepted coverage và model coverage; không biết số dòng chính xác của tác giả nên không được suy ra tỷ lệ trùng corpus.

### 9.7. Bốn tiêu chí nghiệm thu theo yêu cầu giảng viên

| Yêu cầu | Mốc bắt buộc | Bằng chứng / cách kết luận |
|---|---|---|
| Baseline là bài báo | T13 | Paper-reported P (85%/90%) riêng với A1; 6 tháng, 80/20, grid, LR, metric, heatmap, 3M, suggestion, Compare, hạn chế 2015/giả định. |
| Chạy đủ/gần đủ dữ liệu tác giả | T7/T11/T24/T29 | 129 CSV, 94.958.638 raw; 18 cặp; 100% raw đã thu thập được đưa qua ETL và 100% accepted vào split; full-run mỗi engine; reject/coverage báo thật. Paper không cho exact corpus count. |
| Thuật toán cao hơn baseline | T18 | Model cải tiến chọn bằng validation, Δ mean region accuracy > 0 so A1 trên cùng test; Macro-F1/recall/coverage và trade-off. Đối chiếu 85%/90% nếu đủ tương đương. Không đạt thì ghi chưa đạt, không chỉnh test. |
| Đo thời gian và độ trễ thấp | T4–12b, T20–25 | Runtime/throughput từng stage, fit/predict/end-to-end, speedup trên cùng task, p50/p95/p99 serving cold/warm. SLO đề xuất warm p95 ≤1s ở tải khóa trước đo; mục tiêu giảm p95 so baseline và đạt SLO. Streaming nếu có đo riêng. |

**Điểm bắt đầu:** mở `notebooks/00_bootstrap_environment.ipynb` nếu runtime reset; kiểm tra khôi phục HDFS/Spark/Hive, sau đó làm **T8** (protocol), không nhảy vào T6 hoặc RF. Giữ các file môi trường/log lịch sử, raw và profiling cũ; không coi chúng là kết quả nghiên cứu mới. Các mốc thời gian cũ không được tự gia hạn hay xem là cam kết. File kế hoạch mới chỉ giữ phụ thuộc, chưa đặt ngày mới.

## 10. Kết luận

Sun và cộng sự (2018) là một baseline phù hợp cho **phân loại dịch vụ có hoạt động đón khách chiếm ưu thế theo không gian** trên dữ liệu Yellow Taxi, Green Taxi và Uber. Paper cung cấp phạm vi thí nghiệm rõ ràng ở mức sáu bộ dữ liệu theo tháng 04–09/2014, Logistic Regression qua Spark MLlib, chia dữ liệu 80/20, và accuracy được báo cáo khoảng 85% trung bình/90% cao nhất. Tuy nhiên, thiếu một số chi tiết cần để tái lập hoàn toàn phép gán nhãn, feature và huấn luyện theo vùng.

Vì vậy, đồ án nên triển khai ba lớp kết quả tách biệt:

1. **Tái lập có kiểm soát**: thu thập đủ sáu tháng dữ liệu của ba dịch vụ, dựng HDFS–Hive–Spark và MapReduce/YARN, thực hiện phân tích pickup, heatmap, phân vùng và Logistic Regression, ghi rõ giả định và sai khác so với paper.
2. **Cải tiến có đối chứng**: dùng Random Forest và đặc trưng không gian–thời gian để đánh giá cùng baseline trên cùng dữ liệu, cùng split và cùng metric; đưa các con số vượt paper ra kết luận **chỉ khi thực nghiệm chứng minh**.
3. **Đánh giá hệ thống**: benchmark MapReduce–Spark trên cùng task và quy mô, đo throughput/runtime, đo latency serving p50/p95/p99 bắt buộc, tối ưu có đối chứng; mở rộng Structured Streaming nếu đủ thời gian và tài nguyên.

**Định hướng ưu tiên:** lựa chọn phương án *"Spatio-Temporal Classification + Full-Data Spark/Hadoop Benchmark"*, thay vì chuyển sang phát hiện bất thường. Hướng này có liên hệ trực tiếp với paper, đáp ứng đồng thời các tiêu chí ML/Big Data và cung cấp một luận điểm mở rộng có thể đo lường, kiểm chứng và bảo vệ trước giảng viên.

## Tài liệu tham khảo

1. Sun, H., Hu, S., McIntosh, S., & Cao, Y. (2018). *Big Data Trip Classification on the New York City Taxi and Uber Sensor Network*. Journal of Internet Technology, 19(2), 591–598. https://doi.org/10.3966/160792642018031902027. **Các kết quả 85%/90% và mô tả phương pháp được trích từ nguồn này.**
2. New York City Taxi & Limousine Commission. *TLC Trip Record Data*. https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page.
3. NYC Open Data. *2014 Yellow Taxi Trip Data*. https://data.cityofnewyork.us/Transportation/2014-Yellow-Taxi-Trip-Data/gkne-dk5s.
4. NYC Open Data. *2014 Green Taxi Trip Data*. https://data.cityofnewyork.us/Transportation/2014-Green-Taxi-Trip-Data/2np7-5jsg.
5. FiveThirtyEight. *Uber TLC FOIL Response*. https://github.com/fivethirtyeight/uber-tlc-foil-response.
6. Apache Spark. *RandomForestClassifier* (API). https://spark.apache.org/docs/latest/api/java/org/apache/spark/ml/classification/RandomForestClassifier.html.
7. Apache Spark. *Structured Streaming Programming Guide*. https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html.

> **Phạm vi xác minh (01/12/2026):** Đối chiếu bản PDF trong `docs/1679-1779-1-SM.pdf`, kế hoạch 37 task, cấu hình, các báo cáo môi trường và output notebook trong ZIP dự án. Các phần 8–9 là thiết kế triển khai; Chỉ thu thập raw và Task 5 setup/khôi phục môi trường được tính là hoàn thành. Các phép profiling lịch sử chỉ là tham khảo; các thí nghiệm baseline/cải tiến mới chưa chạy. Mọi chỉ số ML và benchmark ngoài mốc paper-reported cần đo thực tế.