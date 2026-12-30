# Theo dõi tàu neo, cập và rời cảng Phần Lan

Nhận biết tàu **thả neo, cập cảng và rời cảng** từ tín hiệu AIS trực tiếp, cảnh báo khi tàu trễ, rồi mỗi đêm đối soát với giờ đến và giờ rời thực tế (ATA/ATD) do cảng công bố. Toàn bộ là dữ liệu thật từ [Digitraffic Marine](https://www.digitraffic.fi/en/marine-traffic/), không cần API key.

## Kết quả

So sự kiện do quy tắc tìm ra với ATA/ATD, trên dữ liệu thật:

| Dữ liệu | | Tìm được | Lệch không quá 5 phút | Lệch không quá 10 phút |
|---|---|---|---|---|
| **Mới**, không dùng để chọn ngưỡng: 3,4 giờ ngày 26/12/2026 | Cập bến | 8/8 | 3 | 6 |
| | Rời bến | 12/12 | 10 | 12 |
| Đã dùng để chọn ngưỡng: 10 giờ đêm 25/12/2026 | Cập bến | 13/13 | 9 | 11 |
| | Rời bến | 14/14 | 14 | 14 |

Chỉ tính các mốc có đủ dữ liệu AIS để quan sát. Trên dữ liệu mới, quy tắc vẫn không bỏ sót nhưng giờ cập lệch nhiều hơn. Cả hai mẫu đều nhỏ và rơi vào ngày lễ, nên còn phải đo trên 24 giờ ngày thường. Cách đo, các sự kiện thừa và phần rời neo (kém hơn) ở [docs/thiet-ke.md](docs/thiet-ke.md).

## Tiến độ

| Bước | Nội dung | Trạng thái |
|---|---|---|
| 1 | Thu dữ liệu gốc, đo chất lượng | Xong: 10 giờ, 957.747 tin vị trí, 683 tàu, 0 lần mất kết nối |
| 2 | Quy tắc nhận biết neo/cập/rời, dựa trên dữ liệu bước 1 | Có bản Python thuần và [thiết kế](docs/thiet-ke.md), [lý do lựa chọn](docs/quyet-dinh.md); ngưỡng còn tạm thời; đã đo trên 3,4 giờ dữ liệu mới, còn thiếu 24 giờ ngày thường |
| 3 | Kafka → Spark Structured Streaming → Iceberg, cảnh báo | Chạy được trên một máy, xem [thiết kế và kết quả](docs/thiet-ke-streaming.md): phát lại 10 giờ dữ liệu thật, Spark cho 885/885 bản ghi trùng khớp với bản Python; bị tắt ngang thì vẫn đủ sau khi bỏ trùng theo mã. Số này cho thấy Spark tính đúng như bản Python, không phải độ chính xác của quy tắc |
| 4 | Airflow + dbt đối soát mỗi đêm | Chạy được trên một máy: `reconcile/`, bảng `daily_quality` cho ngày 25/12 khớp với `rules.evaluate`. Đã chạy thử qua Airflow, chưa bật lịch hằng đêm |
| 5 | CI trên GitHub Actions | Xong: ruff, pytest, và một lượt Kafka + Spark thật với dữ liệu giả |
| 6 | Grafana | Xong: `dashboard/` |

Làm tiếp dự án: xem [docs/huong-dan-tiep.md](docs/huong-dan-tiep.md).

![Dashboard Grafana với 10 giờ dữ liệu thật](docs/img/dashboard.png)

Dữ liệu thật từ 15:00 ngày 25/12 đến 02:00 ngày 26/12/2026 (UTC). "Lần cập" gồm cả phà, tàu hoa tiêu và tàu nhỏ không có trong port-calls. Nền bản đồ © OpenStreetMap contributors, © CARTO.

## Luồng xử lý

![Kiến trúc tổng thể](docs/img/kien-truc.svg)

1. **Nguồn AIS (MQTT):** tàu phát vị trí, tốc độ, trạng thái hành trình; Digitraffic đẩy từng tin về ngay.
2. **Nguồn port-calls (REST):** danh sách lượt ghé cảng, có ETA/ETD (dự kiến) và ATA/ATD (thực tế). Tải lại mỗi 10 phút.
3. **`survey.collect`:** nhận cả hai nguồn, gắn thời điểm nhận và lưu nguyên bản, không sửa nội dung.
4. **`survey.report`:** đọc lại dữ liệu gốc để đếm tin, tàu, tin trễ/trùng/sai thứ tự và tỉ lệ khớp tàu giữa hai nguồn.
5. **`streaming.publish`:** đọc theo file gốc, gắn mỗi lượt ghé vào đúng tàu rồi đẩy vào Kafka.
6. **`streaming.detect`:** Spark giữ trạng thái từng tàu, phát ra sự kiện neo/cập/rời và cảnh báo tàu trễ. Tàu mất tín hiệu vẫn tới giờ hẹn nhờ timer theo thời gian dữ liệu.
7. **`streaming.lake`:** ghi mọi tin, sự kiện và cảnh báo vào Iceberg.
8. **`reconcile/`:** Airflow chạy mỗi đêm: tải ATA/ATD mới, so với sự kiện của 3 ngày gần nhất, dựng bảng và kiểm tra bằng dbt (DuckDB).
9. **`dashboard/`:** chép sự kiện, cảnh báo và kết quả đối soát vào PostgreSQL cho Grafana.

![Luồng streaming](docs/img/streaming.svg)

### Bên trong bộ thu

![Vòng đời kết nối của bộ thu](docs/img/bo-thu.svg)

Digitraffic gửi đều topic `vessels-v2/status`, nên 60 giây im lặng nghĩa là kết nối đã treo. Mọi khoảng mất dữ liệu đều được ghi lại, để sau này không nhầm "không có tàu" với "không thu được".

### Quy tắc neo, cập và rời

![Trạng thái của mỗi tàu](docs/img/quy-tac.svg)

Mỗi sự kiện có hai mốc thời gian: lúc việc xảy ra (so với ATA/ATD) và lúc hệ thống đủ dữ liệu để biết (đo cảnh báo chậm bao lâu).

### Dữ liệu lưu ở đâu

Mỗi lần thu là một thư mục `data/<thời_điểm_UTC>/` (không đưa lên GitHub):

| File | Nội dung |
|---|---|
| `ais/*.ndjson.gz` | Mỗi dòng một tin: `recv_ts`, `topic` (chứa MMSI), `payload` gốc |
| `port_calls/*.json.gz` | Phản hồi REST gốc của từng lần tải |
| `reference/*.json.gz` | Danh sách tàu và cảng, tải một lần |
| `gaps.ndjson` | Các khoảng mất dữ liệu: bắt đầu, kết thúc, lý do |
| `events.ndjson`, `heartbeat.json`, `run.json` | Nhật ký, mốc còn sống gần nhất, cấu hình lần thu |

## Chạy thử

Cần Linux hoặc macOS và [uv](https://docs.astral.sh/uv/). Kho mã không kèm dữ liệu, nên phải thu trước; `<lần_thu>` là tên thư mục vừa được tạo trong `data/`, ví dụ `20261225T155703Z`.

```bash
uv sync
.venv/bin/python -m survey.collect --minutes 5             # thu thử 5 phút
.venv/bin/python -m survey.report data/<lần_thu>           # xem báo cáo

.venv/bin/python -m survey.collect --hours 24              # thu 24 giờ, máy không được ngủ
.venv/bin/python -m survey.collect --resume data/<lần_thu> # thu tiếp nếu bị ngắt

.venv/bin/python -m survey.fetch_calls --days 8            # tải port-calls mới vào work/
.venv/bin/python -m rules.evaluate work/port_calls/<file>.json.gz data/<lần_thu>  # so quy tắc với ATA/ATD
.venv/bin/python -m rules.replay data/<lần_thu>            # phát lại, chạy thử cả cảnh báo trễ
```

### Chạy cả luồng streaming

Cần khoảng 6 GB RAM còn trống và 6 GB đĩa, tính cả thư viện và dashboard. Có Docker thì dùng `docker compose up -d --wait` thay cho các lệnh `start` của `kafka-local.sh` và `dashboard/local.sh`. Spark vẫn chạy ngoài Docker và cần Java 17: đặt `JAVA_HOME`, hoặc cứ chạy `streaming/kafka-local.sh install`.

```bash
uv sync --all-groups
streaming/kafka-local.sh install                           # tải Java 17 và Kafka vào ~/.cache, Linux x86-64
streaming/kafka-local.sh start

# phát lại một lần thu, rồi so Spark với bản Python
.venv/bin/python -m streaming.publish data/<lần_thu> --suffix .thu
.venv/bin/python -m streaming.detect --ports data/<lần_thu>/reference/ports.json.gz --suffix .thu --max-offsets 2500 --once
.venv/bin/python -m streaming.check data/<lần_thu> --suffix .thu

# trực tiếp: mỗi lệnh một cửa sổ, trong lúc survey.collect đang chạy
.venv/bin/python -m streaming.publish data/<lần_thu> --follow
.venv/bin/python -m streaming.detect --ports data/<lần_thu>/reference/ports.json.gz
.venv/bin/python -m streaming.lake
```

### Dashboard

```bash
dashboard/local.sh install                                 # tải PostgreSQL và Grafana vào ~/.cache
dashboard/local.sh start                                   # http://127.0.0.1:3000
.venv/bin/python -m dashboard.serve --reference data/<lần_thu>/reference   # xem bản chạy thử: thêm --suffix .thu --reset
```

### Đối soát mỗi đêm

```bash
uv sync --all-groups
.venv/bin/python -m survey.fetch_calls --days 5            # tải ATA/ATD mới
.venv/bin/python -m reconcile.export --days 3              # so với sự kiện, ghi work/reconcile/
.venv/bin/dbt build --project-dir reconcile/dbt --profiles-dir reconcile/dbt

reconcile/airflow-local.sh install                         # hoặc để Airflow chạy cả ba bước
reconcile/airflow-local.sh once                            # chạy một lần
reconcile/airflow-local.sh start                           # giao diện web và lịch 02:00 UTC mỗi đêm
```

Kiểm tra code: `.venv/bin/ruff check .` và `.venv/bin/python -m pytest -q`.

## Giới hạn của dữ liệu

- Chỉ có tàu lớp A; tàu cá đã bị Digitraffic lọc bỏ.
- ATA/ATD thường được nhập sau sự kiện, hay làm tròn và đôi khi sai, nên là mốc đối chiếu chứ không phải đáp án tuyệt đối.
- Một số lượt ghé thiếu MMSI hoặc ghi MMSI cũ, nên ghép với AIS qua số IMO trước.
- Một số tàu báo vị trí sai hàng trăm km, giống nhiễu GPS; quy tắc bỏ qua các vị trí này.
- API `port-calls` v1 ngừng sau 01/07/2027, thay bằng `port-call/v2/visits`.

## Cấu trúc

```
survey/      thu dữ liệu và báo cáo
rules/       quy tắc neo/cập/rời, cảnh báo trễ, phần so với ATA/ATD; Python thuần
streaming/   Kafka, Spark, Iceberg
reconcile/   đối soát mỗi đêm: Airflow, dbt
dashboard/   PostgreSQL, Grafana
compose.yml  Kafka, PostgreSQL, Grafana chạy bằng Docker
tests/       kiểm thử
docs/        sơ đồ, tài liệu thiết kế
.claude/     skill và hook cho Claude Code
CLAUDE.md    quy tắc dự án cho Claude Code
```

## Nguồn dữ liệu

Source: Fintraffic / digitraffic.fi, license [CC 4.0 BY](https://creativecommons.org/licenses/by/4.0/)
