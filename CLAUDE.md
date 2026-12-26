# Theo dõi tàu neo/cập/rời cảng Phần Lan

Dự án cá nhân Data Engineer. Trả lời người dùng bằng tiếng Việt.

## Quy tắc
- Chỉ dùng dữ liệu thật. Dữ liệu giả chỉ được có trong `tests/`, ghi vào thư mục tạm.
- `data/` là dữ liệu gốc, chỉ ghi thêm: không sửa, không xóa khi chưa hỏi.
- Không dùng AISStream (đóng cửa 31/12/2026) hay AISHub.
- Header `Digitraffic-User` không chứa thông tin cá nhân.
- Xong phần nào (test qua) thì commit và push phần đó lên `main`. Repo công khai: không đưa `data/`, khóa hay thông tin cá nhân lên.
- Dữ liệu theo CC BY 4.0; nơi hiển thị phải ghi "Source: Fintraffic / digitraffic.fi, license CC 4.0 BY".

## Kiến trúc
- `survey/`: thu, lưu gốc, đo chất lượng. `rules/`: quy tắc, cảnh báo, mô phỏng; Python thuần, không phụ thuộc Spark.
- `streaming/`: `publish` (file gốc -> Kafka), `detect` (Spark), `lake` (Iceberg), `check` (so với bản Python). Mọi quy tắc nằm ở `rules/job.py`, không viết quy tắc trong `streaming/`.
- `reconcile/`: `export` (dùng lại `rules.evaluate`), dbt trên DuckDB, DAG Airflow. Kết quả ở `work/reconcile/`.
- `dashboard/`: `serve` (Kafka -> PostgreSQL), dashboard Grafana dựng sẵn từ file JSON.
- Mọi dịch vụ chạy từ `~/.cache/finland-port-ais` (chưa có Docker trên máy); `compose.yml` được kiểm tra trong CI.

## Lệnh
- `uv sync` · `.venv/bin/ruff check .` · `.venv/bin/python -m pytest -q`
- Thu và báo cáo: xem skill `khao-sat-ais`.
- Streaming: `uv sync --all-groups`, `streaming/kafka-local.sh start`, `KAFKA_TEST=1 .venv/bin/python -m pytest -q -n0 tests/test_streaming.py tests/test_dashboard.py` (cần thêm `dashboard/local.sh start`). `tests/test_lake.py` chạy như vậy nhưng ở tiến trình riêng.
- Đối soát: `uv sync --all-groups`, `reconcile/airflow-local.sh once`.
- Hook tự chạy ruff và pytest sau khi sửa `.py` bằng Edit/Write; sửa qua Bash thì phải tự chạy.

## Đặc điểm nguồn dữ liệu
- MQTT `location`: `time` là **giây**; `metadata`: `timestamp` là **mili giây**. MMSI chỉ có trong topic. Tin không được retain nên không có trạng thái ban đầu.
- Digitraffic chỉ phát tàu lớp A và đã lọc bỏ tàu cá (loại 30).
- `vessels-v2/status` đến đều, dùng để phát hiện kết nối treo. Giới hạn 5 kết nối MQTT/phút/IP.
- REST bắt buộc gzip (thiếu thì lỗi 406).
- `port-calls` v1 **bị gỡ sau 01/07/2027**, thay bằng `/api/port-call/v2/visits` (không có MMSI, chỉ có `vesselId` trông như số IMO).
- Mặc định `port-calls` chỉ trả bản ghi **cập nhật** trong 24 giờ qua; `from` lọc theo thời điểm cập nhật.
- ATA/ATD do đại lý hoặc cảng nhập tay: thường tới sau sự kiện (trung vị khoảng 35 phút, có khi nhiều giờ), hay làm tròn 5 phút, có giá trị sai (từng thấy ATA năm 2074). Là mốc đối chiếu, không phải chân lý tuyệt đối.
- Một số lượt ghé thiếu MMSI; ghép qua IMO bằng `metadata` hoặc `ais/v1/vessels`.
