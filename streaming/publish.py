"""Phát lại các lần thu vào Kafka, trộn AIS và port-calls theo giờ nhận. Chỉ đọc data/.

    .venv/bin/python -m streaming.publish data/<lần_thu> [...] [--speed 60]
    .venv/bin/python -m streaming.publish data/<lần_thu> --follow     # lần thu đang chạy, đẩy trực tiếp

Với --follow, chạy lại sau khi bị ngắt thì tiếp đúng chỗ cũ: tin đã có trong Kafka không gửi lại.
"""
import argparse
import json
from collections import Counter
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

from rules.job import CallRouter
from rules.replay import load_reference, merged
from streaming.follow import follow
from streaming.topics import BOOTSTRAP, INPUT, OWNERS, create_topics, offsets


def already_sent(topic: str, bootstrap: str) -> tuple[int, Counter]:
    """(giờ nhận mới nhất trong topic, các tin có đúng giờ đó). Topic trống thì (-1, rỗng)."""
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "publish", "enable.auto.commit": False})
    try:
        low, end = offsets(c, topic)
        n = 5000
        while low < end:                      # đọc n tin cuối; nếu tất cả cùng giờ nhận thì đọc xa hơn
            first = max(low, end - n)
            c.assign([TopicPartition(topic, 0, first)])
            tail = []
            while len(tail) < end - first:
                m = c.poll(10)
                if m is None or m.error():
                    raise RuntimeError(f"không đọc được {topic}: {m and m.error()}")
                tail.append((json.loads(m.value())["recv"], m.value()))
            last = max(r for r, _ in tail)
            if first == low or tail[0][0] < last:
                return last, Counter(v for r, v in tail if r == last)
            n *= 4
        return -1, Counter()
    finally:
        c.close()


def load_owners(topic: str, bootstrap: str) -> dict:
    c, out = Consumer({"bootstrap.servers": bootstrap, "group.id": "publish", "enable.auto.commit": False,
                       "enable.partition.eof": True}), {}
    try:
        low, _ = offsets(c, topic)
        c.assign([TopicPartition(topic, 0, low)])
        while True:
            m = c.poll(10)
            if m is None or m.error() and m.error().code() != KafkaError._PARTITION_EOF:
                raise RuntimeError(f"không đọc được {topic}: {m and m.error()}")
            if m.error():
                return {k: v for k, v in out.items() if v}
            out[int(m.key())] = int(m.value()) if m.value() else None
    finally:
        c.close()


def publish(runs: list[Path], bootstrap: str = BOOTSTRAP, speed: float | None = None, suffix: str = "",
            source=None) -> Counter:
    """Trả về số tin đã được Kafka xác nhận theo loại; lỗi gửi thì dừng. source: dùng khi đọc theo lần thu đang chạy."""
    create_topics(bootstrap, suffix)
    router = CallRouter(load_reference(runs[0]), load_owners(OWNERS + suffix, bootstrap))
    sent, failed = Counter(), []
    p = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all",
                  "compression.type": "zstd", "linger.ms": 50})

    def report(kind):
        return lambda err, _msg: failed.append(err) if err else sent.update([kind])

    def send(topic, value, key, done):
        while True:
            try:
                return p.produce(topic + suffix, value, str(key), on_delivery=done)
            except BufferError:             # hàng đợi đầy: chờ Kafka nhận bớt
                p.poll(0.5)
    last, same = already_sent(INPUT + suffix, bootstrap) if source else (-1, Counter())
    for raw in source or merged(runs, speed):
        for m in router.route(*raw):
            at, value = m["recv"], json.dumps(m, separators=(",", ":")).encode()
            if at < last or at == last and same[value] > 0:
                same[value] -= at == last
                continue
            # Để Kafka ghi giờ gửi: hạn giữ tính theo giờ này, dùng giờ nhận gốc thì dữ liệu cũ bị xóa ngay
            send(INPUT, value, m["mmsi"], report(m["type"]))
            if m["type"] == "call":
                send(OWNERS, str(m["mmsi"]), m["call"][0], report("owner"))
            elif m["type"] == "drop":
                send(OWNERS, None, m["call_id"], report("owner"))
        p.poll(0)
        if failed:
            raise RuntimeError(f"Kafka không nhận tin: {failed[0]}")
    left = p.flush(30)
    if left or failed:
        raise RuntimeError(f"còn {left} tin chưa gửi được, lỗi: {failed[:1]}")
    if router.invalid:
        print(f"Bỏ {router.invalid} tin thiếu trường hoặc sai giờ; bản gốc vẫn còn trong data/.")
    del sent["owner"]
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
