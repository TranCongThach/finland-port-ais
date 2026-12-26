# Thiết kế quy tắc nhận biết neo, cập và rời cảng

**Trạng thái: bản nháp, chờ duyệt.** Chưa có code Kafka/Spark. Mọi ngưỡng trong tài liệu này là **tạm thời**: chúng được chọn và thử trên cùng một lần thu 10 giờ, vào đêm Giáng sinh, nên chưa được kiểm chứng độc lập.

Dữ liệu: 25/12/2026 15:57 → 26/12/2026 02:00 (giờ UTC), gộp hai lần thu, đã bỏ phần chồng nhau. ATA/ATD lấy từ bản port-calls tải lúc 02:01 UTC ngày 26/12.
Source: Fintraffic / digitraffic.fi, license CC 4.0 BY.

## 1. Chất lượng dữ liệu

| Chỉ số | Kết quả |
|---|---|
| Tin vị trí (`location`) | 957.747 |
| Tin thông tin tàu (`metadata`) | 68.464 |
| Tàu có vị trí | 683 |
| Mất kết nối | 0 lần |
| Im lặng dài nhất | 27 giây, lúc 20:20 UTC; tin của đoạn này vẫn đến, chỉ muộn |
| Độ trễ trung vị / p99 / lớn nhất | 0,6 / 1,1 / 27,4 giây |
| Tin trễ hơn 5 giây | 606 (0,06%) |
| Tin trễ hơn 60 giây | 0 |
| Tin trùng y hệt | 355 (0,04%) |
| Cùng tàu, cùng `time`, khác nội dung | 1.099 (0,11%) |
| Tin sai thứ tự trong cùng một tàu | 0 |

Số tin theo giờ nhận:

| Giờ UTC | Số tin | Số tàu |
|---|---|---|
| 15 (chỉ từ 15:57) | 4.823 | 541 |
| 16 | 98.591 | 622 |
| 17 | 94.544 | 588 |
| 18 | 95.290 | 575 |
| 19 | 97.022 | 571 |
| 20 | 94.785 | 562 |
| 21 | 95.019 | 562 |
| 22 | 95.324 | 560 |
| 23 | 94.722 | 561 |
| 00 | 94.196 | 557 |
| 01 | 93.423 | 555 |

(8 tin cuối rơi vào giờ 02.)

Khớp tàu giữa port-calls (891 lượt ghé, 8 ngày) và AIS:

| Nhóm | Khớp |
|---|---|
| Mọi tàu xác định được MMSI | 116/252 (46%); số còn lại phần lớn không ở trong vùng phủ lúc thu |
| Tàu đang nằm cảng (đã có ATA, chưa có ATD) | 54/64 (84%) |

100 lượt ghé thiếu MMSI được tìm ra qua số IMO; 62 lượt không xác định được.

## 2. Mốc ATA/ATD dùng để đối chiếu

| | ATA | ATD |
|---|---|---|
| Có trong khoảng thu | 15 | 16 |
| Loại: tàu không có tin AIS nào | 1 (Compadre) | 1 (Nina) |
| Loại: tàu đã dừng sẵn khi bắt đầu thu, không thấy lúc cập | 1 (Viking Glory) | 0 |
| **Dùng được** | **13** | **15** |
| Trong đó là cập/rời bến | 13 | 13 |
| Trong đó là rời khu neo | 0 | 2 (Luxomar, Doggersbank) |

- Cảng `FIANK` trong port-calls là **khu neo**, không phải bến. ATD ở đó nghĩa là rời neo, phải tách khỏi rời bến.
- 22/31 mốc tròn 5 phút, nên sai lệch vài phút là bình thường.
- Mốc được nhập muộn: trung vị 11 phút, p90 81 phút, lâu nhất 138 phút. Các mốc của khoảng thu này vẫn có thể được bổ sung sau.

## 3. Năm tàu tiêu biểu

Giờ UTC. Tốc độ tính bằng hải lý/giờ (kn). navStat: 0 đang chạy, 1 neo, 5 buộc bờ.

### MyStar, phà Helsinki: trường hợp chuẩn
| Lúc | Tốc độ | navStat | Vị trí |
|---|---|---|---|
| ATA −30 phút | 22,1 | 0 | cách bến 12,4 km |
| ATA −5 phút | 3,7 | 0 | cách bến 275 m |
| **ATA 16:32** | 0,0 | 0, sang 5 lúc 16:33 | tại bến, dao động 1 m |
| **ATD 17:14** | 0,1 | đã về 0 từ 17:10 | tại bến |
| ATD +2 phút | 6,0 | 0 | cách bến 187 m |

AIS thấy dừng lúc 16:30 và rời lúc 17:14.

### Viking Grace, phà Turku – Långnäs: navStat không dùng được
- Turku: ATA 17:30, AIS dừng 17:29. ATD 18:50, AIS rời 18:53.
- Långnäs: ATA 23:03, ATD 23:07. AIS dừng 23:00 → 23:07, **chỉ 7 phút**.
- navStat là 0 suốt 10 giờ, kể cả khi buộc bờ.

### Doggersbank, tàu hàng: neo rồi vào Uusikaupunki
- Neo ngoài khơi với navStat 1; vị trí trôi trong bán kính 212 m.
- navStat về 0 lúc 17:48, tàu rời điểm neo khoảng 17:53, đi chậm quanh đó tới khoảng 18:20 rồi mới chạy hẳn. ATD khu neo ghi 18:30, muộn hơn AIS 37 phút.
- Cập Yara: tốc độ xuống dưới 0,5 kn lúc 20:08, ATA 20:15, navStat 5 lúc 20:17.

### Luxomar, tàu hàng: neo rồi vào Rauma
- navStat về 0 lúc 16:33 nhưng tàu còn quanh quẩn 0,3–2 kn tới gần 18:00. ATD khu neo ghi 17:30, đúng lúc tàu đang trôi chậm.
- Tàu vào bến khoảng 20:09 và nằm yên trong vòng vài mét. ATA ghi 20:40, muộn khoảng 30 phút. Vị trí AIS cho thấy tàu đã ở bến, nên đây là chênh lệch về cách ghi nhận.
- navStat chỉ sang 5 lúc 01:23, tức sau hơn 5 giờ.

### Baltic Enabler, tàu hàng Pietarsaari: dừng rồi mới vào chỗ
- Tốc độ xuống 0,2 kn lúc 18:34 nhưng tàu còn cách chỗ cuối 193 m, đang xoay (hướng mũi từ 185° sang 357°).
- Vào đúng chỗ lúc khoảng 18:52. ATA 18:55, navStat 5 lúc 19:01.
- Chỉ nhìn tốc độ thì lệch 20 phút; thêm điều kiện vị trí ổn định thì còn 3 phút.

## 4. Quy tắc đề xuất

**Nguyên tắc: tốc độ và vị trí quyết định, navStat chỉ là gợi ý.** Trong 111 lần dừng ≥30 phút ở vị trí ổn định, 83 lần tàu không bật navStat 5.

### Chuẩn bị dữ liệu
1. Bỏ tin trùng y hệt. Cùng (MMSI, `time`) mà khác nội dung thì giữ tin nhận sau.
2. Coi là thiếu giá trị: `sog` ≥ 102, `heading` = 511, `cog` = 360. Tin thiếu tốc độ không làm đổi trạng thái.
3. Chỉ theo dõi tàu có số IMO, loại 60–89 (khách, hàng, dầu). Lý do ở mục 5.

### Trạng thái của mỗi tàu

| Sự kiện | Điều kiện | Thời điểm ghi nhận |
|---|---|---|
| **Dừng** | tốc độ ≤ 0,5 kn liên tục ≥ 2 phút | chưa phát sự kiện, chuyển sang xét neo/cập |
| **Cập** | đang dừng, ở yên trong bán kính 25 m, và cách khu cảng ≤ 2 km | tin đầu tiên sau khi tàu vào chỗ ổn định |
| **Neo** | đang dừng ≥ 30 phút, và trôi quá 15 m quanh tâm hoặc navStat = 1; không thỏa điều kiện cập | lúc bắt đầu dừng |
| **Rời bến / rời neo** | tốc độ ≥ 2 kn, hoặc cách chỗ dừng > 150 m với tốc độ > 0,5 kn, kéo dài ≥ 1 phút | tin cuối cùng còn ≤ 0,5 kn |

- Tàu đã dừng sẵn khi bắt đầu nhận dữ liệu: ghi "đang dừng, không rõ lúc cập", không phát sự kiện cập.
- Mất tín hiệu quá 30 phút: giữ trạng thái cũ và đánh dấu "không chắc", không suy ra là đã rời.
- Đổi bến trong cùng cảng (Viking Glory làm vậy lúc 16:28) tạo ra rời + cập mới. Khi đối soát phải gộp theo lượt ghé.

### Ngưỡng tạm thời và căn cứ

| Ngưỡng (tạm thời) | Giá trị | Căn cứ |
|---|---|---|
| Tốc độ dừng | 0,5 kn | thử 0,3 cho kết quả tương đương, 1,0 kém hơn |
| Thời gian dừng tối thiểu | 2 phút | 1–5 phút tìm đủ mọi mốc; 10 phút bỏ sót 6 mốc của phà ghé ngắn |
| Tốc độ rời | 2 kn trong 1 phút | chưa thử giá trị khác |
| Khoảng cách rời | 150 m | chưa thử giá trị khác |
| Vị trí ổn định | 25 m | ATA lệch ≤5 phút: 9/13 (không có điều kiện này: 8/13) |
| Bán kính tách neo và cập | 15 m (p95) | trên ngưỡng: 95/105 lần dừng navStat 1; dưới ngưỡng: 258/265 lần dừng navStat 5 |
| Khoảng cách tới khu cảng | 2 km | tọa độ khu cảng lệch bến thật tới 1,1 km |
| Thời gian xác nhận neo | 30 phút | chỉ mới đo trên các lần dừng ≥30 phút |
| Mất tín hiệu | 30 phút | chưa thử |
| Chờ tin trễ (watermark) | 2 phút | tin trễ nhất đo được là 27 giây |
| Ghép sự kiện với ATA/ATD | ±60 phút | lệch lớn nhất đo được là 37 phút |

Bán kính 15 m được so với navStat, mà navStat cũng do thuyền viên nhập tay nên không phải đáp án chắc chắn.

## 5. Kết quả thử

| Mốc | Số lượng | Lệch trung vị | Lệch ≤5 phút | Lệch ≤10 phút |
|---|---|---|---|---|
| Cập, theo vị trí ổn định | 13 | −2,3 phút | 9 | 11 |
| Rời bến | 13 | +0,1 phút | 13 | 13 |
| Rời neo | 2 | −3,7 và −36,6 phút | 1 | 1 |

Số âm nghĩa là AIS thấy trước mốc được ghi. Đây là phép đo cho phần **dừng, vào chỗ và rời**, chọn lần dừng gần mốc nhất. Bộ quy tắc đầy đủ ở mục 4 (kèm lọc khu cảng, loại tàu và neo) chưa được chạy trọn vẹn từ đầu tới cuối.

**Nhận nhầm.** Có 65 lần dừng ổn định trong vòng 2 km quanh khu cảng, chỉ 12 lần có ATA tương ứng. Phần lớn trong 53 lần còn lại là phà nội vùng (`L-317` 19 lần, `SUOKKI` 11 lần), tàu kéo và tàu hoa tiêu, vốn không khai port-calls. Vì vậy cần bộ lọc loại tàu. Lọc theo IMO và loại vẫn sót vài phà nội địa (`KOKAR`, `SUOMENLINNA II`, `SKIFTET`), nên cảnh báo chỉ nên phát cho tàu đang có lượt ghé trong port-calls.

## 6. Cảnh báo trễ và đối soát (đề xuất, chưa thử)

- **Trễ cập:** quá ETA 30 phút mà chưa có sự kiện cập (tạm thời).
- **Trễ rời:** quá ETD 30 phút mà tàu vẫn dừng (tạm thời).
- **Đối soát:** ATA/ATD có thể được nhập sau nhiều giờ, nên mỗi đêm chạy lại 3 ngày gần nhất (tạm thời).
- Ghép theo MMSI, thiếu thì theo IMO; sau đó theo cảng và mốc gần nhất. `FIANK` so với sự kiện neo, các cảng khác so với sự kiện cập/rời.
- Chênh lệch lớn được ghi lại để xem xét, không tự coi là AIS sai: ở Luxomar, ATA ghi muộn hơn lúc tàu thực sự nằm ở bến.

## 7. Còn thiếu

1. Chỉ có 13 lần cập, 13 lần rời bến, 2 lần rời neo và **không có mốc bắt đầu neo nào** để đối chiếu. Quy tắc neo là phần yếu nhất.
2. Đêm Giáng sinh vắng tàu và nhiều phà. Nên thu thêm ít nhất 24 giờ ngày thường, **giữ nguyên ngưỡng** rồi mới đo, để biết quy tắc có đúng trên dữ liệu mới không.
3. Chỉ 177/261 khu cảng có tọa độ. `FIANK` không có vị trí cố định.
4. `port-calls` v1 bị gỡ sau 01/07/2027; bản v2 không có MMSI nên phải ghép qua IMO.

## 8. Cần duyệt

1. Dùng tốc độ và vị trí làm chính, navStat chỉ là gợi ý?
2. Chỉ theo dõi tàu khách, hàng, dầu có số IMO, và chỉ cảnh báo tàu có trong port-calls?
3. Mốc "cập" là lúc tàu vào chỗ ổn định, dù có thể sớm hơn ATA?
4. Thu thêm 24 giờ ngày thường trước khi chốt ngưỡng?
