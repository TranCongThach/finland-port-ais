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
- **Căn cứ:** lọc theo loại làm mất 10 tàu có port-calls và có AIS, trong đó Zeus of Finland (loại 52) có ATD ngay trong khoảng thu. 30/41 sự kiện không có mốc là của tàu ngoài port-calls.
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
- **Xem lại khi:** đã đo trên dữ liệu mới. Nếu chỉnh ngưỡng sau đó thì cần thêm một lần thu khác để kiểm tra.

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
- **Căn cứ:** 10 tàu báo 2.448 tin quanh cùng một điểm trong đất liền. Trên dữ liệu này bộ lọc chỉ bớt 2 sự kiện và **không** làm đổi kết quả đối chiếu.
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
