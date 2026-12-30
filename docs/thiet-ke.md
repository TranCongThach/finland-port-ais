# Thiết kế quy tắc nhận biết neo, cập và rời cảng

**Trạng thái: hướng thiết kế đã duyệt, ngưỡng còn tạm thời.** Quy tắc đã có bản Python thuần trong `rules/`, chưa có code Kafka/Spark. Lý do của từng lựa chọn nằm ở [quyet-dinh.md](quyet-dinh.md). Mọi ngưỡng trong tài liệu này là **tạm thời**: chúng được chọn và thử trên cùng một lần thu 10 giờ, vào đêm Giáng sinh, nên chưa được kiểm chứng độc lập.

Dữ liệu: 25/12/2026 15:57 → 26/12/2026 02:00 (giờ UTC), gộp hai lần thu, đã bỏ phần chồng nhau. ATA/ATD lấy từ bản port-calls tải khoảng 03:00 UTC ngày 26/12.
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

Khớp tàu giữa port-calls (893 lượt ghé, khoảng 8 ngày) và AIS:

| Nhóm | Khớp |
|---|---|
| Mọi tàu xác định được MMSI | 136/252 (54%) |
| Tàu đang nằm cảng (đã có ATA, chưa có ATD) | 63/63 |

62 lượt ghé không xác định được MMSI.

**MMSI trong port-calls có khi đã cũ.** 22 tàu có MMSI khác với số đang phát, dù cùng số IMO. Vì vậy phải ghép theo IMO trước, MMSI sau. Bản nháp đầu ghép theo MMSI nên chỉ khớp 54/64 tàu nằm cảng.

**Có vị trí sai do nhiễu.** 10 tàu báo tổng cộng 2.448 tin ở quanh một điểm trong đất liền (57,67°N, 32,53°E), có tàu "nhảy" hàng trăm km trong vài giây. Kiểu này giống nhiễu hoặc giả GPS, nguyên nhân chưa được xác minh. Trong khoảng thu, không tàu nào trong số này có port-calls.

## 2. Mốc ATA/ATD dùng để đối chiếu

| | ATA | ATD |
|---|---|---|
| Có trong khoảng thu | 15 | 17 |
| Loại: tàu đã dừng sẵn khi bắt đầu thu | 1 (Viking Glory) | 0 |
| Loại: sát lúc kết thúc thu | 0 | 1 (Zeus of Finland) |
| **Dùng được** | **14** | **16** |
| Trong đó là cập/rời bến | 13 | 14 |
| Trong đó là tới/rời khu neo | 1 (Compadre) | 2 (Luxomar, Doggersbank) |

- Mốc bị loại chỉ dựa vào dữ liệu và loại **trước khi** ghép, nên kết quả của quy tắc không làm đổi mẫu số.
- Cảng `FIANK` trong port-calls là **khu neo**, không phải bến, nên phải tách riêng.
- Trong 31 mốc của lần tải đầu, 22 mốc tròn 5 phút, nên sai lệch vài phút là bình thường. Độ trễ nhập: trung vị 11 phút, p90 81 phút, lâu nhất 138 phút.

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
- Tàu vào bến khoảng 20:06 và nằm yên trong vòng vài mét. ATA ghi 20:40, muộn hơn 30 phút. Vị trí AIS cho thấy tàu đã ở bến, nên đây là chênh lệch về cách ghi nhận.
- navStat chỉ sang 5 lúc 01:23, tức sau hơn 5 giờ.

### Baltic Enabler, tàu hàng Pietarsaari: dừng rồi mới vào chỗ
- Tốc độ xuống 0,2 kn lúc 18:34 nhưng tàu còn cách chỗ cuối 193 m, đang xoay (hướng mũi từ 185° sang 357°).
- Tàu nằm tạm khoảng 10 phút rồi nhích vào chỗ cuối lúc khoảng 18:50. ATA 18:55, navStat 5 lúc 19:01.
- Chỉ nhìn lần dừng đầu thì lệch 20 phút; có bước đính chính thì còn dưới 5 phút.

## 4. Quy tắc đề xuất

**Nguyên tắc: tốc độ và vị trí quyết định, navStat chỉ là gợi ý.** Trong 111 lần dừng ≥30 phút ở vị trí ổn định, 83 lần tàu không bật navStat 5.

### Chuẩn bị dữ liệu
1. Cùng (MMSI, `time`) thì giữ tin nhận sau. Tin có `time` lùi lại thì bỏ.
2. `sog` ≥ 102 là thiếu tốc độ, bỏ qua tin đó.
3. Vị trí đòi hỏi tốc độ trên 60 kn và xa hơn 1 km là vị trí sai, bỏ qua. Nếu vị trí mới ổn định suốt 10 phút thì bắt đầu lại từ đó, không phát sự kiện cập hay rời.
4. Theo dõi tàu có trong port-calls, cộng với tàu loại 60–89 có số IMO. **Chỉ cảnh báo tàu có trong port-calls.** Dữ liệu gốc vẫn giữ đủ mọi tàu.

### Hai mốc thời gian của mỗi sự kiện
- `event_time`: lúc việc xảy ra. Dùng để so với ATA/ATD.
- `detected_time`: lúc nhận được tin làm đủ điều kiện kết luận. Dùng để đo cảnh báo chậm bao lâu, không được dùng thay `event_time`.

### "Ở yên trong 25 m"
Tính theo **thời gian**, không theo số tin, vì tàu phát tin thưa hẳn đi khi đậu:

| Tàu đang đứng yên, navStat | Khoảng cách giữa hai tin: trung vị | p95 | p99 |
|---|---|---|---|
| 0 (nhiều phà không đổi navStat) | 10 giây | 20 giây | 30 giây |
| 5 (buộc bờ) | 180 giây | 306 giây | 361 giây |
| 1 (neo) | 180 giây | 360 giây | 895 giây |

- Cửa sổ là đoạn tin gần nhất dài **ít nhất 2 phút**. Tàu phát 10 giây/tin thì gồm khoảng 13 tin; tàu phát 3 phút/tin thì hai tin là đủ.
- Tâm là trung vị vĩ độ và trung vị kinh độ trong cửa sổ, để một vị trí lệch không kéo tâm đi.
- Ở yên nghĩa là **mọi** vị trí trong cửa sổ cách tâm không quá 25 m.
- 92% cửa sổ 2 phút của tàu **neo** cũng thỏa điều kiện này. Nó chỉ cho biết tàu ở yên, không phân biệt được neo với cập.

### Sự kiện

![Trạng thái của mỗi tàu](img/quy-tac.svg)

| Sự kiện | Điều kiện | `event_time` |
|---|---|---|
| **Dừng** (nội bộ) | tốc độ ≤ 0,5 kn liên tục ≥ 2 phút | không phát sự kiện |
| **Cập** | đang dừng, ở yên, xác định được cảng, navStat khác 1 | tin đầu tiên kể từ khi tàu ở yên quanh chỗ đó |
| **Cập, đính chính** | trong 30 phút sau khi báo cập, tàu ở yên tại chỗ khác cách hơn 25 m mà chưa rời | thay cho lần báo trước |
| **Neo** | dừng ≥ 30 phút và (navStat = 1 hoặc bán kính p95 > 15 m) | lúc bắt đầu dừng |
| **Cập, không xác định cảng** | dừng ≥ 30 phút, ở yên, bán kính ≤ 15 m, không có cảng nào gần | lúc bắt đầu dừng |
| **Rời bến / rời neo** | tốc độ ≥ 2 kn, hoặc cách chỗ đậu > 150 m với tốc độ > 0,5 kn, kéo dài ≥ 1 phút | tin cuối cùng còn ≤ 0,5 kn |

- Tàu đã dừng sẵn khi bắt đầu nhận dữ liệu: sự kiện mang `start_known = false`, không dùng để đối soát lúc cập.
- Mất tín hiệu quá 30 phút: giữ trạng thái cũ, sự kiện kế tiếp mang `uncertain = true`. Nếu tàu hiện lại cách chỗ cũ hơn 1 km thì báo rời, và coi lần dừng mới là không rõ lúc bắt đầu.
- Đính chính có thể lặp lại nhiều lần khi tàu nhích chậm (Baltic Enabler: 7 lần). Phía nhận phải ghi đè theo lượt cập, không gửi cảnh báo mới.

### Xác định cảng
1. Khu cảng có tọa độ gần nhất, trong vòng 2 km.
2. Không có thì lùi về tọa độ của cảng, trong vòng 5 km.
3. Vẫn không có thì ghi **"không xác định cảng"** và vẫn phát sự kiện.

84/261 khu cảng không có tọa độ. 73 khu lùi được về tọa độ cảng; 11 khu còn lại thuộc `FIHEL`, `FIHKO`, `FIINK`, `FIISN`, `FISAL`.
Trong 32 mốc, 4 mốc bị ảnh hưởng: 3 mốc ở `FIANK` (khu neo, không có vị trí cố định, nên luôn là "không xác định cảng") và 1 mốc ở `FISKV/OIL` (vẫn ra đúng cảng nhờ khu bên cạnh cách 0,7 km). Không mốc nào cần tới bước 2, nên ngưỡng 5 km chưa được kiểm chứng bằng ATA/ATD.

### Độ nhạy của ngưỡng (tất cả là tạm thời)
Đổi từng ngưỡng một, giữ nguyên các ngưỡng khác:

| Ngưỡng | Đang dùng | Đã thử | Ảnh hưởng tới cập/rời bến |
|---|---|---|---|
| Cửa sổ ở yên | 2 phút | 1, 4, 5 phút | số đúng không đổi, phát hiện chậm thêm tương ứng |
| | | 10 phút | bỏ sót 3 lần cập, 3 lần rời của phà ghé ngắn (thử trước khi có đính chính) |
| Bán kính ở yên | 25 m | 15 / 50 m | không đổi / kém hơn 1 lần ở mức ≤5 phút |
| Tốc độ dừng | 0,5 kn | 0,3 / 1,0 | khác 1–2 lần; 1,0 tốt hơn cho rời neo nhưng chỉ có 2 mốc |
| Thời gian dừng | 2 phút | 1, 5 phút | số đúng không đổi |
| Tốc độ rời | 2 kn | 1, 3 | không đổi |
| Khoảng cách rời | 150 m | 50, 300 m | gần như không đổi; 300 m tốt hơn cho rời neo |
| Thời gian rời | 1 phút | 0,5 và 3 phút | không đổi |
| Khoảng cách khu cảng | 2 km | 1, 3 km | không đổi |
| Bán kính neo | 15 m | 10, 30 m | không đổi |
| Đính chính | 30 phút | tắt | tắt thì ≤5 phút giảm từ 9 xuống 8 |
| Thời gian xác nhận neo, mất tín hiệu, tốc độ nhảy vị trí | 30 phút, 30 phút, 60 kn | chưa quét | |
| Ghép với ATA/ATD | ±60 phút | chưa quét | lệch lớn nhất ghép được là 52 phút |

Tôi **không** đổi ngưỡng theo bảng này, vì chọn theo vài mốc của cùng một đêm thì dễ khớp ngẫu nhiên.

## 5. Kết quả khi chạy trọn bộ quy tắc

Chạy lại: `.venv/bin/python -m rules.evaluate <port-calls.json.gz> data/<lần_thu> ...`

Theo dõi 369 tàu, phát 359 sự kiện (đã gộp đính chính), trong đó 134 sự kiện biết được lúc bắt đầu. Ghép **một-một** với ATA/ATD cùng tàu, cùng loại, trong ±60 phút: ưu tiên nhiều cặp nhất rồi tới tổng độ lệch nhỏ nhất.

| Loại | Mốc dùng được | Đúng | Bỏ sót | Lệch trung vị | ≤5 phút | ≤10 phút | Phát hiện sau (trung vị) |
|---|---|---|---|---|---|---|---|
| Cập | 13 | 13 | 0 | −2,3 phút | 9 | 11 | 2,0 phút |
| Rời bến | 14 | 14 | 0 | +0,1 phút | 14 | 14 | 2,3 phút |
| Tới khu neo | 1 | 1 | 0 | +48 phút | 0 | 0 | 30 phút |
| Rời khu neo | 2 | 2 | 0 | −52 và −41 phút | 0 | 0 | 4,0 phút |

Số âm nghĩa là AIS thấy trước mốc được ghi. Cả 27 lần cập/rời bến đều ra đúng mã cảng. "Đúng" ở khu neo chỉ có nghĩa là nằm trong ±60 phút; lệch 40–50 phút là **chưa dùng được**.

### Sự kiện thừa: không có mốc tương ứng

| | Cập | Rời bến | Neo | Rời neo |
|---|---|---|---|---|
| Có cảng, tàu có trong port-calls | 5 | 6 | 0 | 0 |
| Có cảng, tàu khác | 16 | 14 | 0 | 0 |
| Không xác định cảng, tàu có trong port-calls | 3 | 2 | 7 | 5 |
| Không xác định cảng, tàu khác | 9 | 1 | 14 | 22 |

Tổng cộng 104 sự kiện thừa trên 134 sự kiện biết được lúc bắt đầu. "Thừa" chưa chắc là sai: port-calls không ghi mọi lần dừng.

- **Có cảng, tàu khác (30):** gần như đều là phà nội địa (`STELLA`, `SUOMENLINNA II`, `SKARVEN`, `KOKAR`...), vốn không khai port-calls.
- **Có cảng, tàu có trong port-calls (11):** đã xem từng ca. 5 ca là đổi bến trong cùng cảng khi lượt ghé còn mở (Viking Glory 4, Genca 1). 6 ca có vẻ là cập/rời thật mà bản port-calls chưa ghi mốc, ví dụ Finneco II rời 17:59 với ETD 18:00. Phải tải lại port-calls sau vài ngày mới kết luận được.
- **Không xác định cảng, cập/rời (15):** nhiều ca ở cảng ngoài Phần Lan, ví dụ các phà Megastar, MyStar và Viking XPRS ở Tallinn. Danh mục cảng chỉ có Phần Lan nên đây là kết quả đúng ý, và không cảnh báo.
- **Neo và rời neo (48):** không có nguồn nào để đối chiếu, nên **chưa biết bao nhiêu là đúng**.

Tập tàu theo dõi lấy từ bản port-calls tải **sau** lần thu. Khi chạy thật, hệ thống chỉ biết port-calls ở thời điểm đó, nên kết quả thật có thể kém hơn.

### Đo trên dữ liệu mới, 30/12/2026

Lần thu `20261226T060125Z`: 06:01 → 09:26 UTC ngày 26/12, 357.678 tin vị trí, 686 tàu, không mất kết nối (dừng sớm 34 phút so với dự định). Ngưỡng giữ nguyên, port-calls tải ngày 30/12.

| Loại | Mốc dùng được | Đúng | Bỏ sót | Lệch trung vị | ≤5 phút | ≤10 phút | Đúng cảng | Thừa ở cảng, tàu có trong port-calls |
|---|---|---|---|---|---|---|---|---|
| Cập | 8 | 8 | 0 | −5,5 phút | 3 | 6 | 8 | 5 |
| Rời bến | 12 | 12 | 0 | +0,9 phút | 10 | 12 | 11 | 3 |

Không có mốc khu neo nào, nên quy tắc neo vẫn chưa được kiểm chứng. Đã xem từng ca đáng chú ý:

- **UBC Tampa, cập, −15 phút:** AIS cho thấy tàu nằm yên từ khoảng 06:36, ATA ghi 06:50.
- **Finncanopus, cập, −13 phút:** tàu nhích chậm dưới 0,5 kn trong hơn 15 phút, tới khoảng 07:13 mới yên hẳn. Quy tắc báo 07:05, tức là hơi sớm.
- **Arktis, rời, sai cảng:** khu cảng gần nhất thuộc `FIKEM`, port-calls ghi `FIVEI`. Hai cảng nằm sát nhau.

**Đo lại 10 giờ đêm 25/12 với port-calls mới:** cập 15/15 (11 lần ≤5 phút), rời bến 18/18 (18 lần ≤5 phút). Cả 6 sự kiện thừa từng đoán là cập/rời thật nay đều có ATA/ATD; 5 ca còn lại là đổi bến trong cảng.

## 6. Cảnh báo trễ và đối soát (đề xuất, chưa thử)

- **Trễ cập:** quá ETA 30 phút mà chưa có sự kiện cập (tạm thời).
- **Trễ rời:** quá ETD 30 phút mà tàu vẫn dừng (tạm thời).
- **Đối soát:** ATA/ATD có thể được nhập sau nhiều giờ, nên mỗi đêm chạy lại 3 ngày gần nhất (tạm thời).
- Ghép tàu theo IMO trước, MMSI sau; rồi ghép một-một như mục 5. `FIANK` so với sự kiện neo, các cảng khác so với sự kiện cập/rời.
- Đổi bến trong cùng một lượt ghé không được tính là cập hay rời mới.
- Chênh lệch lớn được ghi lại để xem xét, không tự coi là AIS sai: ở Luxomar, ATA ghi muộn hơn lúc tàu thực sự nằm ở bến.

## 7. Còn thiếu

1. Ngưỡng được chọn và đo trên cùng 10 giờ dữ liệu, chỉ có 27 mốc cập/rời bến, nhiều phà. Dữ liệu mới ngày 26/12 xác nhận là lạc quan: lệch giờ cập lớn hơn. Lần đo đó cũng chỉ có 20 mốc.
2. **Neo là phần yếu nhất:** 3 mốc, lệch 41–52 phút. Tàu có thể trôi chậm rất lâu trước khi rời hẳn, và chưa rõ đại lý ghi mốc nào.
3. Quy tắc không phân biệt được tàu neo sát cảng với tàu cập bến khi navStat 1 không bật, hoặc bật muộn hơn 2 phút sau khi dừng.
4. Tàu neo xoay quanh mỏ neo quá 150 m có thể bị báo rời neo rồi neo lại. Doggersbank từng trôi trong bán kính 212 m. Chưa sửa vì ngưỡng đang đóng băng.
5. Cần thu thêm 24 giờ ngày thường với **ngưỡng đóng băng** như hiện tại rồi mới đo.
6. `port-calls` v1 bị gỡ sau 01/07/2027; bản v2 không có MMSI, nhưng ghép theo IMO vẫn dùng được.

## 8. Đã duyệt ngày 26/12/2026

1. Tốc độ và vị trí quyết định, navStat chỉ là gợi ý.
2. Chỉ cảnh báo tàu có trong port-calls.
3. "Cập" là lúc tàu vào chỗ ổn định.
4. Đóng băng ngưỡng, thu thêm 24 giờ ngày thường rồi mới đo lại.
