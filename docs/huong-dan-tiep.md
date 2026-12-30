# Hướng dẫn làm tiếp

Dành cho chủ dự án, tự làm được mà không cần Claude. Viết ngày 26/12/2026, cập nhật số đo ngày 30/12/2026.
Mọi lệnh chạy trong thư mục dự án. Các lệnh đã được chạy thử, trừ phần cài Docker ở mục 3 vì máy chưa có Docker.

## 0. Sao lưu dữ liệu

`data/` không có trên GitHub và không thu lại được. Đến 30/12/2026, cả 6 lần thu đã có bản sao ở `~/AIS_data_backup`. Sau mỗi lần thu mới, sao lưu riêng thư mục đó rồi so lại:

```bash
cp -r data/<lần_thu> ~/AIS_data_backup/
diff -r data ~/AIS_data_backup && echo "Khớp hết"
```

## 1. Thu dữ liệu mới và đo quy tắc

### Thu 24 giờ
Chọn ngày thường, tốt nhất là từ thứ Ba đến thứ Năm, sau ngày 06/01 (Phần Lan nghỉ lễ). Cắm sạc, có mạng, không gập máy.

```bash
systemd-inhibit --what=sleep:idle .venv/bin/python -m survey.collect --hours 24
```

- Không đóng cửa sổ terminal. Khi xong, màn hình hiện `Xong, ... tin.`
- Bị ngắt giữa chừng (tắt máy, lỡ đóng terminal) thì thu tiếp vào đúng thư mục đó trước khi hết 24 giờ; phần bị mất sẽ được ghi vào `gaps.ndjson`:

```bash
systemd-inhibit --what=sleep:idle .venv/bin/python -m survey.collect --resume data/<lần_thu>
```

### Xem chất lượng dữ liệu
```bash
.venv/bin/python -m survey.report data/<lần_thu>
```

Lần thu 25–26/12 để so: không mất kết nối, trễ hơn 5 giây 0,06%, trùng 0,04%, sai thứ tự 0.

### Đo quy tắc
**Đợi 2–3 ngày sau khi thu xong**, vì ATA/ATD thường được nhập muộn. Rồi tải port-calls mới và đo:

```bash
.venv/bin/python -m survey.fetch_calls --days 8
ls work/port_calls/                                   # lấy tên file mới nhất
.venv/bin/python -m rules.evaluate work/port_calls/<file_mới_nhất>.json.gz data/<lần_thu>
.venv/bin/python -m rules.replay data/<lần_thu>       # chạy thử cả cảnh báo trễ
```

`--days` phải đủ dài để bao trùm ngày thu. Nên lưu kết quả lại: thêm `| tee ket-qua-24h.txt` vào cuối lệnh `rules.evaluate`.

### Đọc kết quả thế nào

| Từ | Nghĩa |
|---|---|
| đúng | có sự kiện cùng tàu, cùng loại, cách ATA/ATD không quá 60 phút, ghép một-một |
| bỏ sót | có ATA/ATD, có đủ dữ liệu AIS, nhưng quy tắc không thấy |
| loại | không thể thấy được: không có AIS, tàu đậu sẵn từ trước, hoặc sát lúc dừng thu |
| thừa | có sự kiện mà không có ATA/ATD. **Chưa chắc là sai:** phà nội địa không khai, cảng ngoài Phần Lan, đổi bến trong cảng, hoặc mốc chưa được nhập |
| lệch | giờ của quy tắc trừ giờ được ghi; số âm là AIS thấy trước |

Nhìn trước hết vào ba con số: tỷ lệ `đúng / (đúng + bỏ sót)`, số lần lệch ≤5 phút, và dòng "thừa, có cảng, tàu có trong port-calls".

| | 25–26/12, 10 giờ | 26/12, 3,4 giờ | 24 giờ ngày thường |
|---|---|---|---|
| Cập: đúng / bỏ sót | 13 / 0 | 8 / 0 | |
| Cập: lệch ≤5 / ≤10 phút | 9 / 11 | 3 / 6 | |
| Rời bến: đúng / bỏ sót | 14 / 0 | 12 / 0 | |
| Rời bến: lệch ≤5 phút | 14 | 10 | |
| Thừa ở cảng, tàu có trong port-calls: cập / rời | 5 / 6 | 5 / 3 | |

### Nguyên tắc: đo trước, chỉnh sau
1. **Không sửa `Config` trong `rules/detector.py` và `AlertConfig` trong `rules/alerts.py` trước khi đo.** Ngưỡng hiện tại được chọn trên chính 10 giờ đầu, nên con số ở cột đầu đẹp hơn thực tế.
2. Kết quả mới kém hơn là chuyện bình thường. Ghi đúng con số đó vào README và CV.
3. Muốn chỉnh ngưỡng sau khi đo thì được, nhưng phải thu thêm một lần nữa để kiểm tra. Không báo cáo con số đo trên dữ liệu đã dùng để chỉnh.

## 2. Tiến độ và việc còn lại

**Đã có:** bộ thu, báo cáo chất lượng, quy tắc neo/cập/rời, đánh giá một-một, cảnh báo trễ, Kafka, job Spark, ghi Iceberg, đối soát bằng dbt và Airflow, Grafana, CI.

| Thứ tự | Việc | Xong khi |
|---|---|---|
| 1 | Sao lưu `data/` | **xong ngày 30/12** cho 6 lần thu đang có |
| 2 | Thu 24 giờ ngày thường, đo quy tắc | điền xong bảng ở mục 1, ghi số thật vào README |
| 3 | Chạy trực tiếp cả luồng trong 24 giờ đó (lệnh ở mục 3) | `streaming.check` trên lần thu mới: không thiếu, không thừa sự kiện |
| 4 | Bật đối soát mỗi đêm: `reconcile/airflow-local.sh start`, mở http://127.0.0.1:8080 và bật DAG `doi_soat_moi_dem`; máy phải mở lúc 02:00 UTC (9 giờ sáng Việt Nam) | lần chạy theo lịch có dấu xanh |

Dừng ở việc 2 đã là một dự án streaming trọn vẹn để đưa vào CV.

Sau mỗi việc:
```bash
.venv/bin/ruff check . && .venv/bin/python -m pytest -q
git status                                   # không được thấy data/, work/ hay .env
git add <file> && git commit -m "..." && git push
```

## 3. Kafka, Spark và Iceberg

### Không cần Docker (đã chạy thử)
Các lệnh ở mục "Chạy cả luồng streaming" trong [README](../README.md). Lưu ý:

- Dữ liệu Kafka, checkpoint và Iceberg nằm ở `~/.cache/finland-port-ais`. **Đừng xóa khi job đang chạy.**
- `--suffix .thu` tách lần chạy thử khỏi dữ liệu thật. Muốn thử lại từ đầu thì đổi sang hậu tố khác.
- Xóa hay đổi tên thư mục checkpoint thì `streaming.lake` dừng và báo lỗi, vì chạy tiếp sẽ ghi trùng.
- Bộ đẩy chỉ tiếp chỗ cũ khi có `--follow`. Không có `--follow` thì chạy hai lần là gửi hai lần.
- `streaming.check` có thể thiếu cảnh báo nếu `--max-offsets` lớn. Thiếu **sự kiện** mới là lỗi.
- Đổi ngưỡng trong `Config` hoặc `AlertConfig` thì job báo lỗi và dừng: phải chạy lại với checkpoint mới.
- Dừng dịch vụ: `streaming/kafka-local.sh stop` và `dashboard/local.sh stop`. Khởi động lại máy thì phải `start` lại.
- Dashboard mặc định xem 24 giờ gần nhất. Xem dữ liệu cũ thì đổi khoảng thời gian ở góc trên bên phải.
- Muốn làm sạch dashboard: dừng dịch vụ rồi xóa `~/.cache/finland-port-ais/pg-data`; dữ liệu nạp lại được từ Kafka.

### Chạy trực tiếp trong lúc thu 24 giờ
Bật bộ thu trước (mục 1), đợi vài phút, rồi mở mỗi lệnh `.venv/bin/python` dưới đây ở một cửa sổ. Hậu tố `.24h` là mới nên không lẫn với các lần chạy thử; lần sau dùng hậu tố khác.

```bash
uv sync --all-groups
streaming/kafka-local.sh start
dashboard/local.sh start

.venv/bin/python -m streaming.publish data/<lần_thu> --follow --suffix .24h
.venv/bin/python -m streaming.detect --ports data/<lần_thu>/reference/ports.json.gz --suffix .24h --max-offsets 2500
.venv/bin/python -m streaming.lake --suffix .24h
.venv/bin/python -m dashboard.serve --reference data/<lần_thu>/reference --suffix .24h --reset
```

Lệnh nào bị ngắt thì chạy lại đúng lệnh đó, trừ `dashboard.serve` thì bỏ `--reset`. Thu xong, đợi `streaming.publish` tự dừng rồi thêm hai phút, sau đó:

```bash
.venv/bin/python -m streaming.check data/<lần_thu> --suffix .24h      # thiếu 0, thừa 0 sự kiện là đạt
.venv/bin/python -m streaming.lake --suffix .24h --count
```

Bấm Ctrl-C để dừng ba lệnh còn lại. Cách này mới được thử 15 phút, chưa thử 24 giờ.

### Dùng Docker (chưa chạy thử trên máy này)
`compose.yml` đã được thử trên GitHub Actions. Cách cài theo tài liệu [Docker cho Ubuntu](https://docs.docker.com/engine/install/ubuntu/) và [thư mục dữ liệu Docker](https://docs.docker.com/engine/daemon/). Nếu khác với tài liệu hiện hành thì làm theo tài liệu.

### Cài Docker
```bash
sudo apt update
sudo apt install ca-certificates curl
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc
sudo tee /etc/apt/sources.list.d/docker.sources <<EOF
Types: deb
URIs: https://download.docker.com/linux/ubuntu
Suites: $(. /etc/os-release && echo "${UBUNTU_CODENAME:-$VERSION_CODENAME}")
Components: stable
Architectures: $(dpkg --print-architecture)
Signed-By: /etc/apt/keyrings/docker.asc
EOF
sudo apt update
sudo apt install docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
```

### Chuyển dữ liệu Docker sang /home
Làm ngay sau khi cài, **trước khi tải ảnh nào**. Ổ `/` chỉ còn khoảng 14 GB, `/home` còn 49 GB. Phải đổi **hai** chỗ: từ Docker 29, ảnh nằm trong thư mục của containerd, nên chỉ đổi `data-root` là chưa đủ.

```bash
sudo systemctl stop docker docker.socket containerd
sudo mkdir -p /home/docker-data /home/containerd-data
ls /etc/docker/daemon.json                   # nếu đã có thì sửa tay, đừng ghi đè
echo '{ "data-root": "/home/docker-data" }' | sudo tee /etc/docker/daemon.json
sudo nano /etc/containerd/config.toml        # thêm hoặc sửa dòng ở đầu file: root = "/home/containerd-data"
sudo systemctl start containerd docker
```

Kiểm tra:
```bash
sudo docker info | grep "Docker Root Dir"    # phải là /home/docker-data
sudo docker run --rm hello-world
sudo du -sh /home/containerd-data            # phải lớn hơn 0
```

Lệnh `docker` cần `sudo`. Thêm mình vào nhóm `docker` thì tiện hơn, nhưng nhóm này có quyền ngang quản trị máy.

### Chạy bằng Docker
Dừng bản không dùng Docker trước, vì cả hai dùng chung cổng 9092, 5433 và 3000.

```bash
streaming/kafka-local.sh stop; dashboard/local.sh stop
sudo docker compose up -d --wait
streaming/kafka-local.sh install  # chỉ để có Java 17 cho Spark, không cần start
sudo docker compose down          # dừng, giữ dữ liệu; thêm -v là xóa hết
```

Container khác trong cùng compose gọi Kafka ở `kafka:19092`, không phải `localhost:9092`.

### Phiên bản
Spark 4.1.4, Iceberg 1.12.0, Kafka 4.3.2, Java 17: đã chạy được cùng nhau. Đừng dùng Spark 4.2 hay 4.3 khi Iceberg chưa có bản tương ứng.

## 4. Câu hỏi phỏng vấn hay gặp

Các phép thử dưới đây do Claude chạy. **Hãy tự chạy lại trước khi phỏng vấn**, ít nhất là phát lại, `streaming.check` và `kill -9` job Spark, để kể được điều chính mình thấy.

Nói đúng phần đã làm. Với phần chưa làm, nói "đã thiết kế, chưa xây".

**Dự án làm gì?**
Nhận tín hiệu AIS trực tiếp của tàu quanh Phần Lan, nhận ra tàu cập và rời cảng sau khoảng 2 phút, rồi so với giờ thực tế do cảng và đại lý ghi. Dữ liệu đi qua Kafka, Spark Structured Streaming rồi vào Iceberg, chạy trên một máy. Airflow và dbt so lại với ATA/ATD (mới chạy thử, chưa bật lịch hằng đêm), Grafana để xem. Hệ thống mới chạy trực tiếp 15 phút và phát lại 10 giờ, chưa chạy liên tục nhiều ngày.

**Kết quả ra sao?**
Trên 10 giờ dữ liệu, 957.747 tin: tìm được 13/13 lần cập và 14/14 lần rời quan sát được; 9/13 lần cập và 14/14 lần rời lệch không quá 5 phút. Ngưỡng được chọn trên chính dữ liệu đó, nên tôi đo lại trên 3,4 giờ dữ liệu mới mà không đổi ngưỡng: vẫn đủ 8/8 lần cập và 12/12 lần rời, nhưng chỉ 3/8 lần cập và 10/12 lần rời lệch không quá 5 phút. Nói luôn hạn chế: cả hai mẫu đều nhỏ và rơi vào ngày lễ. *(Có số đo mới thì thay vào đây.)*

**Sao không dùng luôn navStat, vốn có sẵn trạng thái buộc bờ?**
Vì thuyền viên nhập tay và hay quên: 83/111 lần dừng ổn định không bật "buộc bờ". Tôi dùng tốc độ và vị trí, navStat chỉ là gợi ý.

**Khó nhất là gì?**
Dữ liệu thật không như tài liệu. MMSI trong port-calls đã cũ ở 22 tàu; ghép theo IMO thì tỷ lệ khớp tàu nằm cảng tăng từ 54/64 lên 63/63. Có 10 tàu báo vị trí ở cùng một điểm trong đất liền, giống nhiễu GPS.

**Đánh giá thế nào cho khách quan?**
Bản đầu chọn lần dừng gần mốc nhất, cách này luôn tìm được gì đó. Sau đó đổi sang chạy trọn bộ quy tắc rồi ghép một-một, đếm cả bỏ sót và phần thừa. Kết quả rời neo xấu đi từ 4 và 37 phút thành 52 và 41 phút, và tài liệu giữ con số xấu.

**ATA/ATD có phải đáp án đúng không?**
Không. Nó được nhập tay, hay làm tròn 5 phút và nhập muộn. Có tàu đã nằm yên ở bến hơn 30 phút trước giờ ATA. Đó là mốc đối chiếu.

**Vì sao mỗi sự kiện có hai mốc thời gian?**
Một mốc là lúc việc xảy ra, dùng để so với ATA/ATD. Một mốc là lúc hệ thống biết, dùng để đo cảnh báo chậm bao lâu. Gộp làm một thì sẽ tưởng hệ thống nhanh hơn thực tế.

**Tin tới trễ hoặc sai thứ tự thì sao?**
Trong mỗi batch thì sắp theo thời gian. Tin trễ qua batch thì không dùng cho sự kiện trực tiếp nhưng vẫn được lưu và đếm; đối soát mỗi đêm tính lại từ dữ liệu gốc. Tôi không giữ tin lại để chờ, vì đo được 0 tin sai thứ tự và trễ nhất là 27 giây.

**Đã gửi sự kiện rồi mà phát hiện sai thì sao?**
Sự kiện có `event_id` cố định và `revision` tăng dần. Đính chính giữ nguyên mã, nơi nhận lấy bản có `revision` lớn nhất và không báo lại lần hai.

**Làm sao đảm bảo không trùng, không mất?**
Spark nhớ offset và trạng thái trong checkpoint, ghi ra Kafka ít nhất một lần, nơi nhận bỏ trùng theo `(event_id, revision)`. Trong dự án, job bị `kill -9` 4 lần đúng lúc batch đang ghi dở: 19 sự kiện bị gửi lặp, nhưng sau khi bỏ trùng thì đủ 885/885, không thiếu và không sai.

**Tàu mất tín hiệu thì cảnh báo trễ hoạt động thế nào?**
Giờ hẹn chạy theo thời gian dữ liệu, do mọi tàu cùng đẩy, nên tàu im lặng vẫn tới hạn và được ghi là "mất tín hiệu". Nếu cả nguồn mất thì thời gian đứng yên, không có cảnh báo sai hàng loạt. Dự án từng có một lỗi ở đây: lượt ghé mang giờ nhận nên vẫn đẩy thời gian đi khi AIS mất; đã sửa để chỉ tin AIS mới đẩy thời gian.

**29 tin mỗi giây thì cần gì Kafka và Spark?**
Nói thẳng: với lưu lượng này một chương trình Python là đủ. Tôi chọn Kafka và Spark để học và trình bày xử lý luồng có trạng thái. Quy tắc được viết tách khỏi Spark, nên có thể chạy theo cách nào cũng được, và nhờ vậy tôi so được hai bản với nhau.

**Làm sao biết job Spark đúng?**
Phát lại 10 giờ dữ liệu thật qua Kafka rồi so từng trường của 885 bản ghi với bản Python thuần: trùng hết. Điều này chỉ chứng minh Spark tính giống bản Python; quy tắc đúng hay không thì phải so với ATA/ATD.

**Vì sao chỉ một phân vùng Kafka?**
Vì watermark tính chung cho cả job. Nếu tách nhiều phân vùng thì khi đọc bù, phân vùng chạy nhanh làm tin của phân vùng chậm thành trễ và bị bỏ. 29 tin/giây thì một phân vùng là đủ.

**Claude đã làm phần nào?**
Trả lời thật: dùng Claude Code để viết phần lớn mã và tài liệu; đề tài và nguồn dữ liệu cũng do Claude đề xuất; mình đặt yêu cầu (chỉ dùng dữ liệu thật, phạm vi, các bước) và duyệt hướng làm. Vì vậy trước khi phỏng vấn hãy đọc kỹ `rules/detector.py` và tự giải thích được từng bước.

## 5. Tìm gì ở đâu

| Cần | Xem |
|---|---|
| Quy tắc, ngưỡng, số liệu | [thiet-ke.md](thiet-ke.md) |
| Vì sao chọn cách này | [quyet-dinh.md](quyet-dinh.md) |
| Kafka, Spark, Iceberg, cảnh báo | [thiet-ke-streaming.md](thiet-ke-streaming.md) |
| Đặc điểm nguồn dữ liệu | [CLAUDE.md](../CLAUDE.md) |
| Ví dụ từng tình huống | `tests/test_rules.py`, `tests/test_alerts.py` |

API `port-calls` v1 ngừng sau 01/07/2027. Sau ngày đó `survey.collect` và `survey.fetch_calls` phải chuyển sang `port-call/v2/visits`.
