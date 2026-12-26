# Theo dõi tàu neo, cập và rời cảng Phần Lan

Nhận biết tàu **thả neo, cập cảng và rời cảng** từ tín hiệu AIS trực tiếp, cảnh báo khi tàu trễ, rồi mỗi đêm đối soát với giờ đến và giờ rời thực tế (ATA/ATD) do cảng công bố. Toàn bộ là dữ liệu thật từ [Digitraffic Marine](https://www.digitraffic.fi/en/marine-traffic/), không cần API key.

## Tiến độ

| Bước | Nội dung | Trạng thái |
|---|---|---|
| 1 | Thu dữ liệu gốc, đo chất lượng | Xong: 10 giờ, 957.747 tin vị trí, 683 tàu, 0 lần mất kết nối |
| 2 | Quy tắc nhận biết neo/cập/rời, dựa trên dữ liệu bước 1 | Có bản Python thuần và [thiết kế](docs/thiet-ke.md), [lý do lựa chọn](docs/quyet-dinh.md); ngưỡng còn tạm thời, cần đo trên dữ liệu mới |
| 3 | Kafka → Spark Structured Streaming → Iceberg, cảnh báo | Có [bản nháp thiết kế](docs/thiet-ke-streaming.md) và phần Python thuần (mã sự kiện, lưu trạng thái, cảnh báo trễ, phát lại); **chưa có Kafka/Spark/Iceberg** |
| 4 | Airflow + dbt đối soát mỗi đêm | Chưa làm |
| 5 | Grafana, CI/CD | Chưa làm |

Làm tiếp dự án: xem [docs/huong-dan-tiep.md](docs/huong-dan-tiep.md).

## Luồng xử lý

![Kiến trúc tổng thể](docs/img/kien-truc.svg)

Nét liền là phần đã chạy được, nét đứt là phần dự kiến.

1. **Nguồn AIS (MQTT):** tàu phát vị trí, tốc độ, trạng thái hành trình; Digitraffic đẩy từng tin về ngay.
2. **Nguồn port-calls (REST):** danh sách lượt ghé cảng, có ETA/ETD (dự kiến) và ATA/ATD (thực tế). Tải lại mỗi 10 phút.
3. **`survey.collect`:** nhận cả hai nguồn, gắn thời điểm nhận và lưu nguyên bản, không sửa nội dung.
4. **`survey.report`:** đọc lại dữ liệu gốc để đếm tin, tàu, tin trễ/trùng/sai thứ tự và tỉ lệ khớp tàu giữa hai nguồn.
5. **Dự kiến:** Spark lọc trùng, xử lý tin trễ và phát ra sự kiện neo/cập/rời. Sự kiện dùng để cảnh báo ngay, và mỗi đêm được so với ATA/ATD.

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

Cần Linux hoặc macOS và [uv](https://docs.astral.sh/uv/).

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
rules/       quy tắc neo/cập/rời và phần so với ATA/ATD
tests/       kiểm thử
docs/        sơ đồ, tài liệu thiết kế
.claude/     skill và hook cho Claude Code
CLAUDE.md    quy tắc dự án cho Claude Code
```

## Nguồn dữ liệu

Source: Fintraffic / digitraffic.fi, license [CC 4.0 BY](https://creativecommons.org/licenses/by/4.0/)
