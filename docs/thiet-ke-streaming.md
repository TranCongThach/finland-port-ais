# Thiết kế phần streaming

**Trạng thái: bản nháp.** Đã có phần Python thuần: `rules/stream.py`, `rules/alerts.py` và bộ phát lại `rules/replay.py`; chưa có code Kafka/Spark và chưa cài gì. Hạ tầng và phiên bản là đề xuất, chủ dự án chưa chốt; lý do ở mục 11–14 của [quyet-dinh.md](quyet-dinh.md). Quy tắc và ngưỡng neo/cập/rời ở [thiet-ke.md](thiet-ke.md), phần này không thay đổi chúng.

![Luồng streaming dự kiến](img/streaming.svg)

## 1. Mục tiêu
1. Báo tàu cập, rời, neo trong vòng vài phút, và báo tàu trễ so với ETA/ETD.
2. Giữ đủ dữ liệu gốc để tính lại từ đầu bất cứ lúc nào.
3. Chạy lại cùng dữ liệu thì ra cùng sự kiện. **Tiêu chí nghiệm thu chính:** phát lại 10 giờ đã thu qua Kafka và Spark phải cho đúng các bản ghi mà `rules.replay` cho. Không được phát dồn một luồng trước, vì watermark và timer sẽ khác lúc chạy thật.

## 2. Quy mô
| | Giá trị đo được |
|---|---|
| Lưu lượng trung bình / p99 mỗi giây | 29 / 41 tin |
| Cao nhất trong một giây | 785 tin (sau 27 giây nguồn im lặng) |
| Dung lượng thô, chưa nén | 325 byte/tin, khoảng 0,8 GB/ngày |
| Vị trí phải nhớ cho mỗi tàu | trung vị 11, nhiều nhất 897 |
| Tổng vị trí nếu mọi tàu cùng ở mức cao nhất | khoảng 40.000 (683 tàu) |

## 3. Kafka

| Topic | Khóa | Nội dung | Phân vùng | Giữ |
|---|---|---|---|---|
| `ais.location` | MMSI | tin gốc kèm `recv_ts` | 4 | 7 ngày |
| `ais.metadata` | MMSI | tên, IMO, loại tàu | 1 | chỉ giữ bản mới nhất (compact) |
| `portcalls` | MMSI đang phát | một lượt ghé kèm `fetched_at` | 1 | 7 ngày |
| `vessel.events` | `event_id` | sự kiện và đính chính | 1 | 30 ngày |
| `vessel.alerts` | `alert_id` | cảnh báo | 1 | 30 ngày |
| `ais.invalid` | không có | tin không đọc được, kèm lý do | 1 | 7 ngày |

- **Khóa theo MMSI** để mọi tin của một tàu nằm chung phân vùng, giữ được thứ tự.
- **Ghép IMO sang MMSI làm ở bộ thu** (phần cần thêm), vì nó thấy cả metadata lẫn port-calls. Lượt ghé không tìm ra MMSI vẫn được gửi với khóa `imo:<số>`, và đếm lại thay vì bỏ.
- Bộ thu vẫn ghi file gốc như hiện nay. Kafka hỏng thì không mất dữ liệu, và có thể phát lại từ file.
- Producer bật `enable.idempotence` và `acks=all`.

## 4. Thứ tự và tin trễ
`VesselTracker.feed()` bỏ tin có `time` nhỏ hơn tin trước, nên thứ tự quyết định kết quả.

1. Trong mỗi micro-batch, sắp tin của một tàu theo `(time, offset Kafka)` rồi mới đưa vào `feed()`. Cùng `time` thì offset lớn hơn đến sau và thay tin trước, đúng với quy tắc hiện có.
2. Tin tới muộn, sang batch sau và có `time` nhỏ hơn tin đã xử lý, thì **không** dùng cho sự kiện trực tiếp. Tin đó vẫn nằm trong bảng gốc và được đếm ở chỉ số `late_fixes`.
3. Mỗi đêm tính lại từ bảng gốc với thứ tự đầy đủ. Khác biệt so với kết quả trực tiếp được ghi vào bảng đối soát.

Trong 957.747 tin đã thu không có tin nào sai thứ tự và tin trễ nhất là 27 giây, nên không cần giữ tin lại để chờ. Chờ sẽ làm mọi cảnh báo chậm đi chỉ để phòng một việc chưa từng thấy. Nếu `late_fixes` vượt 0,1% thì xem lại (tạm thời).

**Watermark 2 phút** (tạm thời) đặt **sau khi** gộp hai luồng, để port-calls thưa tin không giữ đồng hồ lại. Tin có `time` vượt quá giờ nhận 60 giây bị đưa vào `ais.invalid`, vì một đồng hồ sai trên tàu có thể đẩy watermark đi trước cả hệ thống.

## 5. Toán tử có trạng thái
Dùng `transformWithState` (giao diện Row, khóa là MMSI, `TimeMode` theo thời gian sự kiện). Tài liệu Spark khuyên dùng giao diện này khi có nhiều khóa.

```
mỗi micro-batch, với mỗi tàu:
  đọc trạng thái → dựng lại VesselTracker
  sắp các dòng theo (time, offset)
  dòng AIS       → feed() → sự kiện
  dòng port-call → cập nhật lượt ghé, đặt lại timer ETA/ETD
  ghi trạng thái, trả ra sự kiện và cảnh báo
khi timer tới hạn:
  kiểm tra tàu đã cập/rời chưa → cảnh báo nếu chưa
```

`rules/detector.py` được dùng nguyên trạng. Phần bọc Spark chỉ chuyển đổi dữ liệu, không chứa quy tắc nào, nên quy tắc vẫn test được mà không cần Spark. Lớp `Pipeline` trong `rules/replay.py` là bản mô phỏng bằng Python của toán tử này.

### Lưu và khôi phục trạng thái
| Biến trạng thái | Kiểu | Nội dung |
|---|---|---|
| `tracker` | ValueState | trạng thái `VesselTracker` dạng JSON, kèm `state_version` và mã băm của `Config` |
| `open_calls` | MapState | `portCallId` → ETA, ETD, ATA, ATD, cảng, `fetched_at` |
| `alerts_sent` | MapState | `alert_id` → thời điểm đã gửi |

- `to_state()`/`from_state()` đã có. Lưu rồi khôi phục qua JSON cho đúng các sự kiện như chạy liền mạch: thử trên 683 tàu với 60 tin mỗi lần lưu, và trên 57 tàu với lưu sau **mỗi** tin. Trạng thái lớn nhất của một tàu khoảng 56 KB.
- Trạng thái nằm trong RocksDB và được checkpoint cùng offset Kafka và timer. Khởi động lại thì tiếp tục từ batch cuối đã hoàn tất.
- Dùng JSON vì trạng thái là của riêng dự án: thêm trường mới chỉ cần giá trị mặc định. Nhược điểm là mỗi lần có tin phải ghi lại cả danh sách vị trí của tàu đó.
- **Khi đổi `Config` hoặc quy tắc:** mã băm khác thì job dừng và báo lỗi, không chạy tiếp với trạng thái cũ. Phải dùng checkpoint mới và phát lại từ Kafka.
- Khởi động lạnh: tàu đang đậu sẵn mang `start_known = false`, không sinh cảnh báo cập.
- Trạng thái của tàu không có tin trong 7 ngày được xóa (tạm thời).

## 6. Sự kiện và đính chính
`rules.evaluate` hiện dùng `out.pop()` để thay lần báo cập cũ. Streaming không rút lại được tin đã gửi, nên mỗi sự kiện có mã cố định:

| Trường | Ý nghĩa |
|---|---|
| `event_id` | `{mmsi}-{kind}-{event_time của lần báo đầu}`; đính chính giữ nguyên mã này |
| `revision` | 0 cho lần đầu, tăng 1 mỗi lần đính chính |
| `event_time`, `detected_time` | như trong `rules/detector.py` |
| `stay_id` | với sự kiện rời: `event_id` của lần cập/neo tương ứng, trống nếu không rõ |
| `locode`, `area`, `lat`, `lon`, `start_known`, `uncertain` | như trong `rules/detector.py` |
| `config_hash` | biết sự kiện sinh ra từ bộ ngưỡng nào |

- Phần bọc nhớ `event_id` của lần cập đang giữ. `Event.revises` trống thì tạo mã mới; có giá trị thì dùng lại mã cũ và tăng `revision`.
- Mã chỉ phụ thuộc dữ liệu, nên phát lại từ cùng điểm bắt đầu cho cùng mã.
- **Không báo hai lần:** thông báo cập chỉ gửi ở `revision = 0`. Đính chính chỉ sửa thời điểm trong bảng.
- Spark ghi ra Kafka theo kiểu **ít nhất một lần**, nên có thể có bản trùng. Nơi nhận bỏ trùng theo `(event_id, revision)` hoặc `alert_id`.

## 7. Cảnh báo trễ
Bộ quy tắc chỉ chạy khi có tin, nên cảnh báo trễ cần timer:

| Cảnh báo | Timer đặt lúc | Gửi khi |
|---|---|---|
| `late_arrival` | ETA + 30 phút | chưa có sự kiện cập ở cảng đó cho lượt ghé này |
| `late_departure` | ETD + 30 phút | tàu vẫn đang cập |

- `alert_id` là `{portCallId}-{loại}-{ETA hoặc ETD}`. ETA đổi thì hủy timer cũ, đặt timer mới, và có thể sinh cảnh báo mới.
- Tàu **chưa từng** có tin AIS khi timer tới hạn: ghi trạng thái **"không có dữ liệu"** vào bảng, không gửi đi, vì nhiều tàu trong port-calls ở ngoài vùng phủ.
- Khi timer tới hạn mà tàu im lặng quá 30 phút: gửi với trạng thái **"mất tín hiệu"**, không khẳng định là trễ.
- Khi cả nguồn AIS mất: watermark đứng yên, timer không chạy, nên không có hàng loạt cảnh báo sai. Việc mất nguồn được báo riêng qua `last_alive` của bộ thu.
- Lượt ghé đã có ATA/ATD, hoặc thiếu ETA/ETD, thì không đặt timer.
- Đổi bến trong cùng một lượt ghé không tính là rời.
- Phà ghé cùng cảng nhiều lần trong ngày: mỗi lần cập được gắn với lượt ghé có ETA gần nhất.
- Mốc đã quá hạn từ trước khi hệ thống biết tới lượt ghé thì không báo muộn.
- Lượt ghé có thể gắn vào MMSI cũ khi hệ thống chưa nhận metadata của tàu. Khi biết MMSI đúng thì phải chuyển lượt ghé sang.
- Sự kiện neo mang cờ `experimental = true` và không dùng để cảnh báo.
- Nơi nhận: bảng và Grafana trước; Telegram để sau, tùy chọn. Topic `vessel.alerts` vẫn giữ để thêm nơi nhận mà không sửa job.
- Mọi ngưỡng trong `AlertConfig` là **tạm thời**.

Logic nằm trong `rules/alerts.py`, test được không cần Spark. Mô phỏng trên 10 giờ dữ liệu, với port-calls đúng như hệ thống biết ở từng thời điểm, cho **5 cảnh báo**:

| Cảnh báo | Tàu, cảng | Mốc (UTC) | Bản port-calls sau đó |
|---|---|---|---|
| trễ rời | Eira, FIRAA | ETD 17:30 | ATD 18:00, sát ngưỡng |
| trễ rời | Finnmill, FIHEL | ETD 19:00 | chưa có ATD, AIS vẫn thấy ở bến |
| trễ cập | Luxomar, FIRAU | ETA 19:20 | ATA 20:40 |
| trễ cập | Compadre, FIOUL | ETA 22:00 | chưa có ATA, tàu đang neo |
| trễ cập | Doggersbank, FIRAU | ETA 22:00 | chưa có ATA, tàu còn ở Uusikaupunki |

Cả 5 đều hợp với dữ liệu, nhưng mẫu quá nhỏ và chưa đếm được những lần trễ bị bỏ sót.

**Phải thử trước khi viết tiếp:** timer có chạy cho một tàu không có tin mới hay không, chỉ nhờ watermark do tàu khác đẩy. Nếu không, lùi về phương án timer theo giờ máy.

## 8. Iceberg

| Bảng | Ghi bởi | Kiểu ghi | Phân vùng |
|---|---|---|---|
| `bronze.ais_location` | Spark, mỗi phút | ghi thêm | ngày của `recv_ts` |
| `bronze.port_calls` | Spark, mỗi phút | ghi thêm, giữ mọi `fetched_at` | ngày của `fetched_at` |
| `silver.event_history` | Spark, mỗi phút | ghi thêm mọi `revision` | tháng của `event_time` |
| `silver.events` | dbt, mỗi đêm | bản có `revision` lớn nhất của mỗi `event_id` | tháng của `event_time` |
| `silver.alerts` | Spark, mỗi phút | ghi thêm | tháng |
| `gold.reconciliation` | dbt, mỗi đêm | ghép sự kiện với ATA/ATD | tháng |

- Iceberg khuyên khoảng ghi tối thiểu 1 phút, nên job ghi bảng chạy **tách** khỏi job phát hiện (10 giây một lần, tạm thời). Cảnh báo không phải chờ Iceberg.
- Ghi thêm ở tầng bronze và silver để tránh `MERGE` trong luồng. Kết quả luồng đọc từ Kafka có thể trùng, nên dbt bỏ trùng theo `(event_id, revision)`.
- Mỗi đêm gộp file nhỏ và xóa snapshot cũ.
- Catalog: JDBC trên PostgreSQL, dùng chung với Airflow. Grafana đọc các bảng phục vụ trong PostgreSQL: job ghi bảng cập nhật sự kiện và cảnh báo mỗi phút (ghi đè theo mã nên bản trùng không gây hại), dbt cập nhật kết quả đối soát mỗi đêm.
- `bronze.port_calls` giữ mọi lần tải để tính được **"lúc đó hệ thống biết gì"**. Đây là cách sửa hạn chế của lần đánh giá hiện tại, vốn dùng bản port-calls tải sau.

## 9. Đối soát mỗi đêm
1. Tải lại port-calls của 3 ngày gần nhất.
2. Chạy lại `rules` trên `bronze.ais_location`, so với sự kiện trực tiếp: phải trùng nhau trừ phần do tin trễ.
3. Ghép một-một với ATA/ATD như `rules.evaluate`, theo từng loại, kể cả sự kiện thừa và "không xác định cảng".
4. dbt test: `event_id` không trùng, `detected_time ≥ event_time`, mỗi lần rời có tối đa một lần cập tương ứng.

## 10. Hạ tầng đề xuất
| Thành phần | Phiên bản | RAM dự trù |
|---|---|---|
| Kafka, một node KRaft | 4.3.2 | 1 GB |
| Spark `local` | 4.1.4, Java 17 | 3 GB |
| Iceberg | 1.12.0 (`iceberg-spark-runtime-4.1_2.13`) | trong Spark |
| PostgreSQL, Grafana | chọn khi dựng | 1 GB |
| Airflow | chọn khi dựng, chỉ bật khi cần | 2 GB |

RAM là **ước lượng, chưa đo**. Máy có 14 GB, lúc kiểm tra còn dùng được khoảng 9 GB.

- **Máy chưa có Docker và Java.** Dùng Docker thì không cần cài Java riêng.
- Phân vùng `/`, nơi Docker lưu mặc định, chỉ còn 14 GB; `/home` còn 49 GB. Riêng ảnh Spark đã khoảng 0,8 GB **khi nén**. Nên đặt thư mục dữ liệu của Docker trên `/home`.
- Không đặt checkpoint, dữ liệu Kafka hay Iceberg trên ổ dự án, vì đó là NTFS. Dùng volume của Docker.

## 11. Thứ tự làm
| Bước | Việc | Xong khi |
|---|---|---|
| 1 (xong) | `to_state()`/`from_state()`, phần bọc `event_id`/`revision`, Python thuần | lưu và khôi phục sau mỗi tin vẫn cho cùng sự kiện |
| 2 | Docker Compose với Kafka; đẩy dữ liệu từ `rules.replay.merged()`, vốn trộn AIS và port-calls theo giờ nhận và chỉnh được tốc độ | số tin trong Kafka bằng số tin trong file |
| 3 | Job phát hiện bằng Spark | trùng từng `(event_id, revision)` với `rules.replay --json` trên 10 giờ, và báo `late_fixes` |
| 4 | Thử tắt đột ngột rồi chạy lại | không mất, không trùng sau khi bỏ trùng theo mã |
| 5 | Timer và cảnh báo trễ trên Spark (logic đã có) | thử được cả ca tàu im lặng và ca nguồn mất |
| 6 | Iceberg, sau đó Airflow và dbt | đối soát đêm chạy được |

Bước 1 và 2 không phụ thuộc ngưỡng. Ngưỡng trong `Config` vẫn đóng băng cho tới khi đo trên 24 giờ dữ liệu mới.

## 12. Chưa rõ
1. Timer theo thời gian sự kiện với tàu im lặng (mục 7).
2. `transformWithState` xử lý thế nào với dòng cũ hơn watermark.
3. Chọn adapter dbt nào để đọc ghi Iceberg mà không phải chạy thêm dịch vụ nặng.

## Tài liệu tham khảo
- [Spark 4.1.4: transformWithState](https://spark.apache.org/docs/4.1.4/streaming/structured-streaming-transform-with-state.html)
- [Spark 4.1.4: tích hợp Kafka](https://spark.apache.org/docs/4.1.4/streaming/structured-streaming-kafka-integration.html)
- [Iceberg: Structured Streaming](https://iceberg.apache.org/docs/latest/spark-structured-streaming/)
- [Iceberg: phiên bản engine được hỗ trợ](https://iceberg.apache.org/multi-engine-support/)
