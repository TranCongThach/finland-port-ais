"""Phát lại các lần thu vào Kafka, trộn AIS và port-calls theo giờ nhận. Chỉ đọc data/.

    .venv/bin/python -m streaming.publish data/<lần_thu> [...] [--speed 60]
    .venv/bin/python -m streaming.publish data/<lần_thu> --follow     # lần thu đang chạy, đẩy trực tiếp

Với --follow, chạy lại sau khi bị ngắt thì tiếp đúng chỗ cũ: tin đã có trong Kafka không gửi lại.
"""
import argparse
import json
from collections import Counter
from pathlib import Path

from confluent_kafka import Consumer, Producer, TopicPartition

from rules.job import CallRouter
from rules.replay import load_reference, merged
from streaming.follow import follow
from streaming.topics import BOOTSTRAP, INPUT, create_topics, offsets


def read_sent(topic: str, bootstrap: str) -> tuple[float, Counter, dict]:
    """Đọc lại những gì đã gửi: (giờ nhận mới nhất, các tin có đúng giờ đó, {portCallId: MMSI đang giữ}).

    Lần thu mới phải biết lượt ghé đang gắn vào tàu nào để gỡ ra khi cần. Đọc từ chính topic nên không thể lệch.
    """
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "publish", "enable.auto.commit": False})
    last, same, owner = -1, Counter(), {}
    try:
        low, end = offsets(c, topic)
        c.assign([TopicPartition(topic, 0, low)])
        n = low
        while n < end:
            messages = c.consume(min(10_000, end - n), timeout=10)
            if not messages or any(m.error() for m in messages):
                raise RuntimeError(f"không đọc được {topic}: {[m.error() for m in messages if m.error()][:1]}")
            n = messages[-1].offset() + 1
            for m in messages:
                body = json.loads(m.value())
                if body["type"] == "call":
                    owner[body["call"][0]] = body["mmsi"]
                elif body["type"] == "drop":
                    owner.pop(body["call_id"], None)
                if body["recv"] > last:
                    last, same = body["recv"], Counter()
                if body["recv"] == last:
                    same[m.value()] += 1
        return last, same, owner
    finally:
        c.close()


def publish(runs: list[Path], bootstrap: str = BOOTSTRAP, speed: float | None = None, suffix: str = "",
            source=None) -> Counter:
    """Trả về số tin đã được Kafka xác nhận theo loại; lỗi gửi thì dừng. source: dùng khi đọc theo lần thu đang chạy."""
    create_topics(bootstrap, suffix)
    last, same, owner = read_sent(INPUT + suffix, bootstrap)
    if not source:                          # phát lại thì gửi từ đầu
        last, same = -1, Counter()
    router = CallRouter(load_reference(runs[0]), owner)
    sent, failed = Counter(), []
    p = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all",
                  "compression.type": "zstd", "linger.ms": 50})

    def report(kind):
        return lambda err, _msg: failed.append(err) if err else sent.update([kind])
    for raw in source or merged(runs, speed):
        for m in router.route(*raw):
            at, value = m["recv"], json.dumps(m, separators=(",", ":")).encode()
            if at < last or at == last and same[value] > 0:
                same[value] -= at == last
                continue
            while True:
                try:
                    # Để Kafka ghi giờ gửi: hạn giữ tính theo giờ này, dùng giờ nhận gốc thì dữ liệu cũ bị xóa ngay
                    p.produce(INPUT + suffix, value, str(m["mmsi"]), on_delivery=report(m["type"]))
                    break
                except BufferError:             # hàng đợi đầy: chờ Kafka nhận bớt
                    p.poll(0.5)
        p.poll(0)
        if failed:
            raise RuntimeError(f"Kafka không nhận tin: {failed[0]}")
    left = p.flush(30)
    if left or failed:
        raise RuntimeError(f"còn {left} tin chưa gửi được, lỗi: {failed[:1]}")
    if router.invalid:
        print(f"Bỏ {router.invalid} tin thiếu trường hoặc sai giờ; bản gốc vẫn còn trong data/.")
    return sent


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("runs", type=Path, nargs="+")
    ap.add_argument("--speed", type=float, help="1 là đúng tốc độ thật, 60 là nhanh gấp 60; bỏ trống là nhanh nhất")
    ap.add_argument("--bootstrap", default=BOOTSTRAP)
    ap.add_argument("--suffix", default="", help="thêm vào tên topic khi chạy thử, ví dụ .test")
    ap.add_argument("--follow", action="store_true", help="đọc theo một lần thu đang chạy cho tới khi nó hết giờ")
    a = ap.parse_args()
    if a.follow and (len(a.runs) > 1 or a.speed):
        ap.error("--follow chỉ dùng với một lần thu và không có --speed")
    print("Kafka đã nhận:", dict(publish(
        a.runs, a.bootstrap, a.speed, a.suffix, follow(a.runs[0]) if a.follow else None)))


if __name__ == "__main__":
    main()
