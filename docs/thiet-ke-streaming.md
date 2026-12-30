# Thiết kế phần streaming

**Trạng thái:** Kafka, job Spark và phần ghi Iceberg đã chạy trên dữ liệu thật (`streaming/`, kết quả ở mục 11). Đối soát mỗi đêm (`reconcile/`), PostgreSQL và Grafana (`dashboard/`) cũng đã chạy. Lý do lựa chọn ở mục 11–17 của [quyet-dinh.md](quyet-dinh.md). Quy tắc và ngưỡng neo/cập/rời ở [thiet-ke.md](thiet-ke.md), phần này không thay đổi chúng.

![Luồng streaming](img/streaming.svg)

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

| Topic | Khóa | Nội dung | Giữ |
|---|---|---|---|
| `vessel.input` | MMSI | tin đầu vào theo tàu: `fix` (vị trí), `call` (lượt ghé), `drop` (bỏ lượt ghé gắn nhầm tàu) | 7 ngày |
| `vessel.events` | `event_id` | sự kiện và đính chính | 30 ngày |
| `vessel.alerts` | `alert_id` | cảnh báo | 30 ngày |
| `vessel.metrics` | MMSI hoặc `job` | số tin trễ | 7 ngày |

- **Một topic đầu vào, một phân vùng**, thay cho `ais.location` và `portcalls` tách riêng như bản nháp. Vị trí và lượt ghé phải giữ đúng thứ tự với nhau: khi đọc bù, topic nào chạy trước sẽ đẩy watermark lên và làm tin của topic kia thành trễ. Một phân vùng đủ cho 29 tin/giây.
- **Ghép IMO sang MMSI làm trước Kafka** (`CallRouter`), vì ở đó thấy mọi tàu. Lượt ghé không rõ tàu được đếm.
- Bộ đẩy đọc theo file gốc đang được ghi (`--follow`), nên bản gốc luôn có trước. Đổi lại, dữ liệu vào Kafka chậm thêm khoảng 10 giây.
- Bộ đẩy bị ngắt rồi chạy lại thì đọc tin cuối trong Kafka và tiếp từ đó.
- Producer bật `enable.idempotence` và `acks=all`.

## 4. Thứ tự và tin trễ
`VesselTracker.feed()` bỏ tin có `time` nhỏ hơn tin trước, nên thứ tự quyết định kết quả.

1. Trong mỗi micro-batch, sắp tin của một tàu theo `(time, offset Kafka)` rồi mới đưa vào `feed()`. Cùng `time` thì offset lớn hơn đến sau và thay tin trước, đúng với quy tắc hiện có.
2. Tin tới muộn, sang batch sau và có `time` nhỏ hơn tin đã xử lý, thì **không** dùng cho sự kiện trực tiếp. Tin đó vẫn nằm trong bảng gốc và được đếm ở chỉ số `late_fixes`.
3. Mỗi đêm tính lại từ `data/` với thứ tự đầy đủ rồi so với ATA/ATD (mục 9). Chưa có bước tự so kết quả này với kết quả trực tiếp; muốn so thì chạy `streaming.check`.

Trong 957.747 tin đã thu không có tin nào sai thứ tự và tin trễ nhất là 27 giây, nên không cần giữ tin lại để chờ. Chờ sẽ làm mọi cảnh báo chậm đi chỉ để phòng một việc chưa từng thấy. Nếu `late_fixes` vượt 0,1% thì xem lại (tạm thời).

**Watermark 2 phút** (tạm thời) đặt **sau khi** gộp hai luồng, để port-calls thưa tin không giữ đồng hồ lại. Tin có `time` vượt quá giờ nhận 60 giây hoặc thiếu trường bị bỏ và đếm, vì một đồng hồ sai trên tàu có thể đẩy watermark đi trước cả hệ thống.

Lượt ghé mang thời gian của tin AIS mới nhất, **không** mang giờ nhận. Nếu dùng giờ nhận thì khi mất AIS mà REST vẫn chạy, watermark vẫn đi tiếp và sinh loạt cảnh báo "mất tín hiệu" sai.

Spark tự bỏ tin trễ hơn watermark trước khi tới toán tử, nên phải đếm riêng qua `numRowsDroppedByWatermark`. Bản mô phỏng bỏ các tin này theo cùng cách.

## 5. Toán tử có trạng thái
Dùng `transformWithState` (giao diện Row, khóa là MMSI, `TimeMode` theo thời gian sự kiện). Tài liệu Spark khuyên dùng giao diện này khi có nhiều khóa.

```
mỗi micro-batch, với mỗi tàu:
  đọc trạng thái → dựng lại VesselTracker
  sắp các dòng theo (time, offset)
  tin "fix"         → feed() → sự kiện
  tin "call", "drop" → cập nhật hoặc bỏ lượt ghé, đặt lại timer ETA/ETD
  ghi trạng thái, trả ra sự kiện và cảnh báo
khi timer tới hạn:
  kiểm tra tàu đã cập/rời chưa → cảnh báo nếu chưa
```

`rules/detector.py` được dùng nguyên trạng. Phần bọc Spark chỉ chuyển đổi dữ liệu, không chứa quy tắc nào, nên quy tắc vẫn test được mà không cần Spark. Bản mô phỏng (`Pipeline` trong `rules/replay.py`) và job Spark (`streaming/detect.py`) dùng chung `CallRouter` và `VesselJob` trong `rules/job.py`.

### Lưu và khôi phục trạng thái
Mỗi tàu có một `ValueState` gồm hai trường: trạng thái `VesselJob` dạng JSON (quy tắc, lượt ghé, cảnh báo đã xử lý, mã băm của `Config`) và timer đang đặt.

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
- Lượt ghé đã có ATA mà tàu cập **sau** ETD thì chỉ coi là chưa rời nếu ngay trước đó tàu cũng đậu ở cảng này (đổi bến). Nếu không thì đó là chuyến mới mà port-calls chưa kịp ghi.
- Mốc đã quá hạn từ trước khi hệ thống biết tới lượt ghé thì không báo muộn.
- Lượt ghé có thể gắn vào MMSI cũ khi hệ thống chưa nhận metadata của tàu. Khi biết MMSI đúng thì phải chuyển lượt ghé sang.
- Sự kiện neo mang cờ `experimental = true` và không dùng để cảnh báo.
- Nơi nhận: bảng và Grafana trước; Telegram để sau, tùy chọn. Topic `vessel.alerts` vẫn giữ để thêm nơi nhận mà không sửa job.
- Mọi ngưỡng trong `AlertConfig` là **tạm thời**.

Logic nằm trong `rules/alerts.py`, test được không cần Spark. Mô phỏng trên 10 giờ dữ liệu, với port-calls đúng như hệ thống biết ở từng thời điểm, cho **5 cảnh báo**:

| Cảnh báo | Tàu, cảng | Mốc (UTC) | Port-calls ngày 30/12 |
|---|---|---|---|
| trễ rời | Eira, FIRAA | ETD 17:30 | ATD 18:00, sát ngưỡng |
| trễ rời | Finnmill, FIHEL | ETD 19:00 | vẫn chưa có ATD; AIS đêm đó thấy tàu ở bến |
| trễ cập | Luxomar, FIRAU | ETA 19:20 | ATA 20:40 |
| trễ cập | Compadre, FIOUL | ETA 22:00 | ATA 28/12 12:45 |
| trễ cập | Doggersbank, FIRAU | ETA 22:00 | ATA 27/12 11:25 |

Trong 5 cảnh báo, 4 đã được xác nhận là trễ thật, còn Finnmill chưa xác nhận được.

Trên lần thu ngày 26/12 có thêm 2 cảnh báo: Saltstraum trễ cập `FISKV` là đúng (ETA 06:00, ATA 13:45), còn Arktis trễ rời `FIVEI` là **sai**. Arktis rời lúc 07:11, cập một bến khác cách đó 3 km lúc 07:33, và lần cập này bị gắn vào lượt ghé cũ vì port-calls chưa có lượt kế tiếp. Lỗi đã sửa, có test, và 5 cảnh báo ở trên không đổi. Mẫu vẫn quá nhỏ, chưa đếm được những lần trễ bị bỏ sót.

**Đã thử trên Spark:** timer chạy cho tàu không có tin mới, nhờ watermark do tàu khác đẩy, và không báo lại lần hai. Spark dùng watermark của batch **trước**, nên cảnh báo chậm hơn bản mô phỏng khoảng một batch.

**Khi đọc bù** với batch lớn, tàu có thể đã cập hoặc rời trong lúc chờ. Khi đó cảnh báo cũ không được gửi nữa. Đây là chủ ý: báo một việc đã xong chỉ gây nhiễu.

## 8. Iceberg

Đã có (`streaming/lake.py`), phân vùng theo ngày ghi vào Kafka:

| Bảng | Nội dung |
|---|---|
| `port_ais.input` | mọi tin đầu vào |
| `port_ais.events` | mọi `revision` của sự kiện |
| `port_ais.alerts` | cảnh báo |

Chưa có: bảng sự kiện mới nhất, và bảng port-calls theo từng lần tải.

- Iceberg khuyên khoảng ghi tối thiểu 1 phút, nên job ghi bảng chạy **tách** khỏi job phát hiện (10 giây một lần, tạm thời). Cảnh báo không phải chờ Iceberg.
- Chỉ ghi thêm để tránh `MERGE` trong luồng. Kết quả luồng đọc từ Kafka có thể trùng, nên khi đọc phải bỏ trùng theo `(event_id, revision)`; `streaming.lake` có sẵn hàm `latest_events()`. dbt không đọc Iceberg.
- Ghi mỗi phút sinh nhiều file nhỏ, nên `streaming.lake` gộp file và xóa snapshot quá 1 ngày lúc khởi động và mỗi 24 giờ. Việc dọn nằm trong cùng tiến trình với việc ghi vì danh mục kiểu thư mục không an toàn khi hai tiến trình cùng ghi; file khóa chặn trường hợp đó.
- Catalog hiện là kiểu thư mục, đủ cho một máy. Khi có Airflow cùng ghi thì chuyển sang JDBC trên PostgreSQL. Grafana đọc PostgreSQL: `dashboard.serve` chép sự kiện và cảnh báo từ Kafka, lưu offset trong cùng giao dịch với dữ liệu nên bị ngắt không mất và không lặp; kết quả đối soát được chép lại mỗi khi dbt dựng xong.
- `port_ais.input` giữ mọi thay đổi của lượt ghé để tính được **"lúc đó hệ thống biết gì"**. Đây là cách sửa hạn chế của lần đánh giá hiện tại, vốn dùng bản port-calls tải sau.

## 9. Đối soát mỗi đêm
Đã có trong `reconcile/`, chạy bằng DAG `doi_soat_moi_dem`:

1. `survey.fetch_calls` tải lại port-calls.
2. `reconcile.export` chạy lại quy tắc trên dữ liệu gốc của 3 ngày gần nhất, ghép một-một bằng chính `rules.evaluate`, ghi mỗi ngày một file. Tính lại 3 ngày vì ATA/ATD hay được nhập muộn. File của ngày cũ hơn được giữ nguyên.
3. dbt dựng `fct_reconciliation` (từng mốc, từng sự kiện thừa) và `daily_quality` (theo ngày, theo loại), rồi kiểm tra: mã không trùng, `detected_time ≥ event_time`, mỗi sự kiện chỉ ghép một mốc và lệch không quá 60 phút.

Dùng DuckDB vì không cần chạy thêm dịch vụ nào. **Chưa có:** bước tự so kết quả trực tiếp với kết quả tính lại; hiện làm tay bằng `streaming.check`.

## 10. Hạ tầng
| Thành phần | Phiên bản | RAM dự trù |
|---|---|---|
| Kafka, một node KRaft | 4.3.2 | 1 GB |
| Spark `local` | 4.1.4, Java 17 | 3 GB |
| Iceberg | 1.12.0 (`iceberg-spark-runtime-4.1_2.13`) | trong Spark |
| PostgreSQL, Grafana | 18.7, 13.4.1 | 1 GB |
| Airflow | 3.4.1, chỉ bật khi cần | 2 GB |
| dbt | 1.12 với DuckDB 2.0 | dưới 1 GB |

RAM là **ước lượng**, trừ khi ghi khác. Bộ phiên bản Kafka, Spark và Iceberg trên **đã chạy được cùng nhau**.

- Máy chưa có Docker, nên Kafka và Java chạy từ bản tải chính thức qua `streaming/kafka-local.sh`. `compose.yml` được thử trong CI trên GitHub, chưa thử trên máy này.
- Dữ liệu Kafka, checkpoint và Iceberg nằm ở `~/.cache/finland-port-ais`, không đặt trên ổ dự án vì đó là NTFS.
- Nếu dùng Docker: phân vùng `/` chỉ còn 14 GB nên phải chuyển dữ liệu Docker sang `/home`.

## 11. Kết quả
| Bước | Trạng thái | Kết quả trên 10 giờ dữ liệu thật |
|---|---|---|
| Đẩy vào Kafka | xong | 957.747 tin vị trí, bằng số tin trong file |
| Job Spark | xong | 885/885 bản ghi sự kiện trùng khớp từng trường với bản Python; 0 tin trễ |
| Cảnh báo | xong | 5/5 với batch 2.500 tin; 4/5 với 6.000 và 3/5 với 40.000, do đọc bù (mục 7) |
| `kill -9` 4 lần giữa batch | xong | 19 sự kiện gửi lặp; bỏ trùng theo mã thì không thiếu, không thừa |
| Ghi Iceberg | xong | 968.560 dòng, bằng số tin trong Kafka: 957.747 tin vị trí và 10.813 tin lượt ghé; chạy lại không ghi trùng |
| Chạy trực tiếp 15 phút, 26/12 | xong | 24.844 tin, `kill -9` bộ đẩy giữa chừng: không thiếu, không lặp; đủ 262 sự kiện. Từ lúc quy tắc đủ dữ liệu tới lúc sự kiện có trong Kafka: trung vị 17 giây, p95 21 giây |
| Airflow và dbt | xong, chưa bật lịch | 9/9 kiểm tra dbt đạt; ngày 25/12: cập 13/13, rời 14/14 |
| Grafana | xong | 865 sự kiện, 5 cảnh báo; nạp lặp không làm đổi bảng |

Lặp lại được bằng `streaming.publish`, `streaming.detect --once` và `streaming.check`; CI chạy một bản nhỏ với dữ liệu giả ở mỗi lần push. Kết quả này chứng minh **Spark tính giống bản Python**, không chứng minh quy tắc đúng. Ngưỡng trong `Config` vẫn đóng băng cho tới khi đo trên 24 giờ dữ liệu mới.

## 12. Chưa rõ
1. Chạy liên tục nhiều ngày: kích thước trạng thái, việc dọn Iceberg sau nhiều ngày.
2. Đối soát hiện đọc từ `data/`; có nên chuyển sang đọc `port_ais.input` trong Iceberg không.

## Tài liệu tham khảo
- [Spark 4.1.4: transformWithState](https://spark.apache.org/docs/4.1.4/streaming/structured-streaming-transform-with-state.html)
- [Spark 4.1.4: tích hợp Kafka](https://spark.apache.org/docs/4.1.4/streaming/structured-streaming-kafka-integration.html)
- [Iceberg: Structured Streaming](https://iceberg.apache.org/docs/latest/spark-structured-streaming/)
- [Iceberg: phiên bản engine được hỗ trợ](https://iceberg.apache.org/multi-engine-support/)
