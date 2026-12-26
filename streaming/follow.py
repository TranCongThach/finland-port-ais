"""Đọc theo một lần thu đang chạy: AIS và port-calls trộn theo giờ nhận. Chỉ đọc, không đụng vào bộ thu."""
import json
import sys
import time
import zlib
from datetime import datetime
from pathlib import Path

from rules.replay import changed_calls
from survey.report import parse_line

HOLD_S = 10             # chờ để file port-calls cùng lúc kịp xuất hiện
END_WAIT_S = 30         # chờ thêm sau giờ kết thúc để bộ thu đóng file


class GzipTail:
    """Đọc dần một file gzip đang được ghi."""

    def __init__(self, path: Path):
        self.path, self.pos, self.z, self.rest, self.broken = path, 0, zlib.decompressobj(31), b"", False

    def lines(self) -> list[str]:
        if self.broken:
            return []
        with open(self.path, "rb") as f:
            f.seek(self.pos)
            data = f.read()
        self.pos += len(data)
        text = self.rest
        try:
            for i in range(0, len(data), 4096):         # từng khúc nhỏ để giữ được phần trước chỗ hỏng
                text += self.z.decompress(data[i:i + 4096])
        except zlib.error:
            self.broken = True
            print(f"Cảnh báo: {self.path.name} bị hỏng, dùng phần đọc được.", file=sys.stderr)
        *done, self.rest = text.split(b"\n")
        return [x.decode("utf-8", "replace") for x in done]


def follow(run: Path, clock=time.time, sleep=time.sleep):
    """Sinh (giờ nhận, loại, mmsi, nội dung) giống rules.replay.merged, tới khi lần thu hết giờ.

    Bộ thu chỉ xả file khi có tin mới, nên nguồn im lặng thì vài tin cuối còn nằm trong bộ nhớ của nó.
    Vì vậy chỉ phát tới giờ nhận AIS mới nhất đã đọc được, nếu không lượt ghé sẽ vượt lên trước các tin đó.
    """
    ends_at = datetime.fromisoformat(json.loads((run / "run.json").read_text(encoding="utf-8"))["ends_at"]).timestamp()
    tails, calls_read, known, waiting, newest = {}, set(), {}, [], 0.0
    while True:
        t = clock()
        for p in sorted((run / "ais").glob("*.ndjson.gz")):
            for line in tails.setdefault(p.name, GzipTail(p)).lines():
                recv, mmsi, kind, body = parse_line(line)
                newest = max(newest, recv.timestamp()) if recv else newest
                if kind in ("location", "metadata"):
                    waiting.append((recv.timestamp(), kind, mmsi, body))
        for p in sorted((run / "port_calls").glob("*.json.gz")):
            if p.name not in calls_read:
                calls_read.add(p.name)
                waiting += changed_calls(p, known)
        done = t > ends_at + END_WAIT_S
        waiting.sort(key=lambda m: m[0])
        n = len(waiting) if done else sum(m[0] <= min(t - HOLD_S, newest) for m in waiting)
        yield from waiting[:n]
        waiting = waiting[n:]
        if done:
            return
        sleep(1)
