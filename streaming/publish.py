"""Phát lại các lần thu vào Kafka, trộn AIS và port-calls theo giờ nhận. Chỉ đọc data/.

    .venv/bin/python -m streaming.publish data/<lần_thu> [...] [--speed 60]
"""
import argparse
import json
from collections import Counter
from pathlib import Path

from confluent_kafka import Producer

from rules.job import CallRouter
from rules.replay import load_reference, merged
from streaming.topics import BOOTSTRAP, INPUT, create_topics


def publish(runs: list[Path], bootstrap: str = BOOTSTRAP, speed: float | None = None, suffix: str = "") -> Counter:
    """Trả về số tin đã được Kafka xác nhận theo loại; lỗi gửi thì dừng."""
    create_topics(bootstrap, suffix)
    router, sent, failed = CallRouter(load_reference(runs[0])), Counter(), []
    p = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all",
                  "compression.type": "zstd", "linger.ms": 50})

    def report(kind):
        return lambda err, _msg: failed.append(err) if err else sent.update([kind])
    for raw in merged(runs, speed):
        for m in router.route(*raw):
            while True:
                try:
                    p.produce(INPUT + suffix, json.dumps(m, separators=(",", ":")), str(m["mmsi"]),
                              timestamp=int(m["recv"] * 1000), on_delivery=report(m["type"]))
                    break
                except BufferError:             # hàng đợi đầy: chờ Kafka nhận bớt
                    p.poll(0.5)
        p.poll(0)
        if failed:
            raise RuntimeError(f"Kafka không nhận tin: {failed[0]}")
    left = p.flush(30)
    if left or failed:
        raise RuntimeError(f"còn {left} tin chưa gửi được, lỗi: {failed[:1]}")
    return sent


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("runs", type=Path, nargs="+")
    ap.add_argument("--speed", type=float, help="1 là đúng tốc độ thật, 60 là nhanh gấp 60; bỏ trống là nhanh nhất")
    ap.add_argument("--bootstrap", default=BOOTSTRAP)
    ap.add_argument("--suffix", default="", help="thêm vào tên topic khi chạy thử, ví dụ .test")
    a = ap.parse_args()
    print("Kafka đã nhận:", dict(publish(a.runs, a.bootstrap, a.speed, a.suffix)))


if __name__ == "__main__":
    main()
