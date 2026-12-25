---
name: khao-sat-ais
description: Chạy, theo dõi, thu tiếp và báo cáo một lần thu thử AIS + port-calls từ Digitraffic. Dùng khi người dùng muốn thu dữ liệu, hỏi lần thu đang chạy tới đâu, bị ngắt giữa chừng, hoặc muốn xem số tin, tàu, tin trễ/trùng và tỉ lệ khớp MMSI.
---

1. **Trước khi thu:** `pgrep -af survey.collect`. Không chạy hai lần thu cùng lúc (Digitraffic giới hạn 5 kết nối MQTT/phút/IP).
2. **Thu:** gọi thẳng `.venv/bin/python -m survey.collect --hours 24` (thử: `--minutes 5`), không qua `uv run`: kill `uv run` có thể để sót tiến trình con. Máy phải không ngủ; dùng `systemd-inhibit --what=sleep:idle` phía trước.
3. **Theo dõi:** đọc `events.ndjson`, `gaps.ndjson` và tuổi của `heartbeat.json` (quá 60 giây là tiến trình đã chết).
4. **Bị ngắt:** `--resume data/<lần_thu>`. Thời điểm kết thúc giữ nguyên, khoảng mất được ghi vào `gaps.ndjson`.
5. **Báo cáo:** `.venv/bin/python -m survey.report data/<lần_thu>`.

Khi diễn giải:
- Nêu khoảng mất dữ liệu trước mọi con số khác.
- Tỉ lệ khớp MMSI cần xem theo nhóm "đang nằm cảng"; nhóm tất cả lượt ghé gồm cả tàu đã rời hoặc chưa tới.
- Lần thu vài phút không đủ để kết luận về tin trễ, trùng hay ATA/ATD.
