# Các quyết định thiết kế

Trạng thái: hướng của mục 1–4 **đã được duyệt** ngày 26/12/2026; mục 5–10 là lựa chọn kỹ thuật kèm theo. Mọi ngưỡng vẫn là tạm thời. Số liệu lấy từ 10 giờ dữ liệu thật đêm 25–26/12/2026, chi tiết ở [thiet-ke.md](thiet-ke.md).

## 1. Tốc độ và vị trí quyết định, navStat chỉ là gợi ý
- **Đã chọn:** cập và rời dựa vào tốc độ, vị trí. navStat chỉ dùng ở một chỗ: bằng 1 thì nghiêng về neo.
- **Phương án khác:** (a) tin navStat 1/5; (b) bỏ hẳn navStat.
- **Lý do:** navStat do thuyền viên nhập tay, hay quên. Bỏ hẳn thì không phân biệt được tàu neo sát cảng, vì trong 2 phút tàu neo cũng gần như đứng yên.
- **Căn cứ:** 83/111 lần dừng ổn định ≥30 phút không bật navStat 5. Viking Grace giữ navStat 0 suốt 10 giờ. 92% cửa sổ 2 phút của tàu neo nằm trong 25 m.
- **Xem lại khi:** có nhiều mốc `FIANK` hơn để đo riêng quy tắc neo.

## 2. Theo dõi rộng, chỉ cảnh báo tàu có trong port-calls
- **Đã chọn:** theo dõi tàu có trong port-calls, cộng tàu loại 60–89 có IMO; cảnh báo chỉ cho nhóm đầu. Lọc ở tầng xử lý, dữ liệu gốc giữ nguyên.
- **Phương án khác:** (a) chỉ lọc theo loại 60–89 và IMO; (b) theo dõi mọi tàu.
- **Lý do:** (a) bỏ mất tàu có lượt ghé thật; (b) đầy phà nội địa, tàu kéo, tàu hoa tiêu.
- **Căn cứ:** lọc theo loại làm mất 10 tàu có port-calls và có AIS, trong đó Zeus of Finland (loại 52) có ATD ngay trong khoảng thu. 30/41 lần cập/rời thừa ở cảng Phần Lan là của tàu ngoài port-calls.
- **Xem lại khi:** muốn theo dõi cả phà nội địa, hoặc khi chuyển sang API v2.

## 3. "Cập" là lúc tàu vào chỗ ổn định, có đính chính
- **Đã chọn:** báo cập ngay khi tàu ở yên 2 phút; nếu trong 30 phút tàu nhích sang chỗ khác thì đính chính thời điểm.
- **Phương án khác:** (a) lấy lúc tốc độ vừa về 0; (b) chờ 10 phút cho chắc; (c) lấy lúc navStat sang 5.
- **Lý do:** (a) báo sớm khi tàu dừng tạm; (b) bỏ sót phà ghé 4–7 phút và báo chậm; (c) nhiều tàu không bao giờ bật.
- **Căn cứ:** đính chính đưa Baltic Enabler từ lệch 20 phút xuống dưới 5 phút. Cửa sổ 10 phút bỏ sót 3 lần cập và 3 lần rời. Lợi ích của đính chính mới thấy rõ ở **một** tàu.
- **Xem lại khi:** dữ liệu mới cho thấy đính chính quá nhiều lần hoặc không giúp gì.

## 4. Đóng băng ngưỡng, thu thêm 24 giờ ngày thường
- **Đã chọn:** giữ nguyên `Config` trong `rules/detector.py`, thu dữ liệu mới rồi đo một lần.
- **Phương án khác:** (a) chỉnh tiếp trên dữ liệu đang có; (b) chấp nhận ngưỡng và dựng streaming luôn.
- **Lý do:** chỉnh và đo trên cùng dữ liệu thì con số luôn đẹp hơn thực tế.
- **Căn cứ:** chỉ có 27 mốc cập/rời bến và 3 mốc neo, vào đêm Giáng sinh.
- **Đã đo một phần (30/12/2026):** 3,4 giờ dữ liệu mới, tìm được 8/8 lần cập và 12/12 lần rời, nhưng chỉ 3/8 lần cập lệch không quá 5 phút. Mẫu còn nhỏ nên chưa đổi ngưỡng.
- **Xem lại khi:** đã đo trên 24 giờ ngày thường. Nếu chỉnh ngưỡng sau đó thì cần thêm một lần thu khác để kiểm tra.

## 5. Ghép tàu theo IMO trước, MMSI sau
- **Đã chọn:** tra IMO ra MMSI đang phát; không có thì dùng MMSI trong port-calls.
- **Phương án khác:** ghép thẳng theo MMSI, chỉ dùng IMO khi thiếu (bản nháp đầu).
- **Lý do:** số IMO gắn với thân tàu, còn MMSI đổi khi tàu đổi cờ và port-calls có khi vẫn giữ số cũ.
- **Căn cứ:** 22 tàu có MMSI khác nhau giữa hai nguồn. Tỷ lệ khớp tàu nằm cảng tăng từ 54/64 lên 63/63; hai mốc của Nina và Compadre dùng lại được.
- **Xem lại khi:** gặp tàu có IMO sai hoặc bằng 0.

## 6. Cửa sổ "ở yên" tính theo thời gian
- **Đã chọn:** đoạn tin gần nhất dài ít nhất 2 phút, tâm là trung vị, mọi vị trí trong 25 m.
- **Phương án khác:** N tin gần nhất; tâm là trung bình cộng.
- **Lý do:** cùng một số tin có thể dài 1 phút hoặc 30 phút tùy navStat. Trung bình bị một vị trí lệch kéo đi.
- **Căn cứ:** khoảng cách tin trung vị là 10 giây với navStat 0 và 180 giây với navStat 5. Cửa sổ 1–5 phút cho cùng số lần đúng, nên chọn 2 phút để báo sớm.
- **Xem lại khi:** quá nhiều lần báo cập phải đính chính.

## 7. Bỏ vị trí nhảy bất thường
- **Đã chọn:** bỏ vị trí đòi hỏi tốc độ trên 60 kn và xa hơn 1 km; ổn định 10 phút thì bắt đầu lại, không phát sự kiện.
- **Phương án khác:** không lọc; vẽ sẵn vùng cấm quanh điểm giả đã biết.
- **Lý do:** không lọc thì có thể sinh sự kiện rời/cập giả; vùng cấm chỉ đúng cho đúng điểm đó.
- **Căn cứ:** 10 tàu báo 2.448 tin quanh cùng một điểm trong đất liền. Khi thử trên dữ liệu này, bộ lọc chỉ bớt 2 sự kiện và **không** làm đổi kết quả đối chiếu.
- **Xem lại khi:** tàu có port-calls bắt đầu bị ảnh hưởng.

## 8. Khu cảng thiếu tọa độ
- **Đã chọn:** khu cảng trong 2 km → tọa độ cảng trong 5 km → "không xác định cảng", luôn phát sự kiện.
- **Phương án khác:** bỏ qua khu thiếu tọa độ; tự nhập tọa độ bằng tay; suy tọa độ từ chỗ đậu thật.
- **Lý do:** bỏ im lặng thì không ai biết đang thiếu; nhập tay khó kiểm chứng.
- **Căn cứ:** 84/261 khu thiếu tọa độ, 73 khu lùi được về cảng. 4/32 mốc bị ảnh hưởng, 3 trong đó là khu neo `FIANK`.
- **Xem lại khi:** có đủ lần cập để suy tọa độ bến từ dữ liệu.

## 9. Đánh giá bằng ghép một-một
- **Đã chọn:** chạy trọn bộ quy tắc, ghép một-một trong ±60 phút, báo cả bỏ sót và phần thừa. Mốc không quan sát được bị loại trước khi ghép.
- **Phương án khác:** với mỗi mốc, chọn lần dừng gần nhất (bản nháp đầu).
- **Lý do:** chọn gần nhất thì luôn tìm được gì đó và không thấy báo nhầm.
- **Căn cứ:** cách cũ báo rời neo lệch 4 và 37 phút; chạy trọn bộ thì là 52 và 41 phút. Khi chưa loại trước, một lần đổi bến của Viking Glory bị ghép nhầm thành lần cập.
- **Xem lại khi:** một tàu có nhiều lượt cập trong vòng 1 giờ.

## 10. Viết quy tắc bằng Python thuần trước
- **Đã chọn:** `rules/detector.py` không phụ thuộc Spark, mỗi tàu một trạng thái, nhớ tối đa 30 phút vị trí.
- **Phương án khác:** viết thẳng trong Spark; viết bằng SQL theo lô.
- **Lý do:** test chạy trong vài giây và quy tắc được kiểm chứng trước khi thêm hạ tầng. Trạng thái nhỏ theo từng tàu hợp với xử lý có trạng thái của Spark sau này.
- **Căn cứ:** đọc và chạy lại 10 giờ dữ liệu hết khoảng 7 giây trên một máy.
- **Xem lại khi:** bắt đầu dựng streaming và cần chia tải theo tàu.

## 11. Hạ tầng: Docker Compose trên máy cá nhân
Mục 11–17 do Claude đề xuất và dùng để dựng ngày 26/12/2026, khi chủ dự án yêu cầu triển khai tiếp; chủ dự án chưa xem lại từng mục. Chi tiết ở [thiet-ke-streaming.md](thiet-ke-streaming.md).
- **Đề xuất:** Docker Compose; Kafka một node chế độ KRaft; Spark chạy `local`. Máy hiện chưa có Docker nên tạm chạy Kafka trực tiếp bằng `streaming/kafka-local.sh`.
- **Phương án khác:** dịch vụ cloud; Kubernetes; cụm nhiều node.
- **Lý do:** không tốn tiền, ai cũng dựng lại được từ repo. Lưu lượng nhỏ nên nhiều node chỉ thêm việc vận hành.
- **Căn cứ:** trung bình 29 tin/giây, p99 41 tin/giây, khoảng 0,8 GB dữ liệu thô chưa nén mỗi ngày. Máy có 16 luồng CPU, 14 GB RAM (khoảng 9 GB còn dùng được).
- **Đánh đổi:** một node không có dự phòng; máy tắt là mất dữ liệu trong lúc tắt.
- **Xem lại khi:** cần chạy 24/7 hoặc RAM không đủ.

## 12. Phiên bản: Spark 4.1.4, Iceberg 1.12.0, Kafka 4.3.2
- **Đề xuất:** Spark 4.1.4 (Scala 2.13, Java 17, Python 3.10+), `iceberg-spark-runtime-4.1_2.13:1.12.0`, `spark-sql-kafka-0-10_2.13:4.1.4`, broker Kafka 4.3.2.
- **Phương án khác:** Spark 4.3.0 mới nhất; Spark 3.5.
- **Lý do:** Iceberg quyết định trần phiên bản Spark. Spark 3.5 không có `transformWithState`, thứ cần cho timer. Kafka 4.3.2 là bản vá thứ hai của nhánh 4.3, còn 4.4.0 là bản đầu của nhánh mới.
- **Căn cứ:** Iceberg 1.12.0 hỗ trợ Spark 3.5, 4.0 và 4.1, chưa có bản cho 4.2 hay 4.3. Tài liệu Spark yêu cầu broker từ 0.10 trở lên.
- **Đã kiểm chứng:** bộ phiên bản này chạy được cùng nhau trên dữ liệu thật.
- **Xem lại khi:** Iceberg có bản cho Spark mới hơn.

## 13. Một toán tử có trạng thái cho cả sự kiện và cảnh báo
- **Đề xuất:** `transformWithState` theo tàu, nhận chung tin AIS và port-calls, timer theo thời gian sự kiện.
- **Phương án khác:** (a) hai job, job cảnh báo dùng timer theo giờ máy; (b) Airflow quét bảng vài phút một lần; (c) viết dịch vụ Python riêng, không dùng Spark.
- **Lý do:** thời gian sự kiện được đẩy bởi mọi tàu, nên tàu im lặng vẫn tới hạn cảnh báo; nguồn mất hẳn thì đồng hồ dừng, không báo trễ sai hàng loạt; phát lại dữ liệu cũ cho cùng kết quả.
- **Đánh đổi:** một toán tử ôm nhiều việc hơn. Với lưu lượng này (c) đơn giản hơn; chọn Spark vì đây còn là dự án để học và trình bày xử lý luồng.
- **Đã kiểm chứng:** timer chạy đúng cho tàu im lặng.
- **Xem lại khi:** một toán tử không kịp xử lý.

## 14. Đính chính bằng `event_id` và `revision`
- **Đề xuất:** đính chính giữ nguyên `event_id`, tăng `revision`; lịch sử chỉ ghi thêm, bảng hiện tại ghi đè theo `event_id`.
- **Phương án khác:** (a) đợi hết 30 phút đính chính rồi mới phát; (b) phát một sự kiện hủy rồi một sự kiện mới.
- **Lý do:** (a) làm cảnh báo chậm 30 phút; (b) buộc mọi nơi nhận phải tự ghép cặp.
- **Căn cứ:** Baltic Enabler đính chính 7 lần trong một lần cập.
- **Xem lại khi:** nơi nhận chỉ cần giá trị cuối cùng.

## 15. Cảnh báo: báo ít nhưng đúng
- **Đề xuất:** báo sau ETA/ETD 30 phút; tàu chưa từng có AIS thì chỉ ghi bảng; mốc quá hạn từ trước khi biết thì bỏ qua; nơi nhận là bảng và Grafana trước.
- **Phương án khác:** báo ngay khi quá giờ; báo cả tàu không có dữ liệu; gửi Telegram từ đầu.
- **Lý do:** nhiều tàu trong port-calls ở ngoài vùng phủ AIS, báo hết thì người nhận sẽ bỏ qua mọi cảnh báo.
- **Căn cứ:** mô phỏng hai lần thu cho 7 cảnh báo: 5 đúng, 1 chưa xác nhận được, 1 sai đã sửa (Arktis). Mẫu quá nhỏ để kết luận.
- **Xem lại khi:** có 24 giờ dữ liệu mới.

## 16. Một topic đầu vào, một phân vùng
- **Chọn:** gộp vị trí và lượt ghé vào `vessel.input` với một phân vùng; bộ đẩy đọc theo file gốc.
- **Phương án khác:** hai topic, nhiều phân vùng như bản nháp đầu; bộ thu gửi thẳng vào Kafka.
- **Lý do:** watermark tính chung cho cả job. Khi đọc bù, phân vùng chạy nhanh hơn sẽ làm tin của phân vùng kia thành trễ và bị bỏ. Đọc theo file thì Kafka hỏng cũng không ảnh hưởng việc thu.
- **Căn cứ:** 29 tin/giây; phát lại 10 giờ mất dưới 30 giây.
- **Đánh đổi:** không mở rộng được bằng cách thêm phân vùng; chậm thêm khoảng 10 giây.
- **Xem lại khi:** lưu lượng tăng hàng trăm lần.

## 17. DuckDB cho dbt, PostgreSQL cho Grafana
- **Chọn:** dbt chạy trên DuckDB, đọc kết quả của `rules.evaluate`; Grafana đọc PostgreSQL.
- **Phương án khác:** viết lại phần ghép một-một bằng SQL; dbt chạy trên Spark và Iceberg; Grafana đọc thẳng DuckDB.
- **Lý do:** ghép một-một đã có và đã test bằng Python, viết lại bằng SQL là có hai bản dễ lệch nhau. DuckDB không cần dịch vụ chạy nền. Grafana có sẵn kết nối PostgreSQL, còn DuckDB chỉ cho một tiến trình ghi.
- **Đánh đổi:** Iceberg hiện chỉ dùng để lưu, chưa có bước nào đọc lại.
- **Xem lại khi:** dữ liệu quá lớn để tính lại 3 ngày mỗi đêm trên một máy.
