"""Nghiệm thu: so sự kiện và cảnh báo trong Kafka với bản mô phỏng Python trên cùng dữ liệu.

    .venv/bin/python -m streaming.check data/<lần_thu> [...] [--suffix .test]

Khi đọc bù với batch lớn, cảnh báo đã hết ý nghĩa sẽ không được gửi, nên phần cảnh báo có thể thiếu.
"""
import argparse
import json
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

from rules.replay import simulate
from streaming.topics import ALERTS, BOOTSTRAP, EVENTS, METRICS


def read_all(topic: str, bootstrap: str = BOOTSTRAP) -> list[dict]:
    c, out = Consumer({"bootstrap.servers": bootstrap, "group.id": "check", "enable.auto.commit": False}), []
    try:
        low, end = c.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
        if low:
            print(f"Lưu ý: {topic} đã hết hạn giữ {low} tin đầu, phần đó sẽ bị báo là thiếu.")
        tp = TopicPartition(topic, 0, low)
        c.assign([tp])
        while low < end and c.position([tp])[0].offset < end:
            m = c.poll(10)
            if m is None or m.error():
                raise RuntimeError(f"không đọc hết được {topic}: {m and m.error()}")
            out.append(json.loads(m.value()))
    finally:
        c.close()
    return out


def compare(want: list[dict], got: list[dict], key, ignore=()) -> dict:
    def index(rows):
        return {key(r): {k: v for k, v in r.items() if k not in ignore} for r in rows}
    w, g = index(json.loads(json.dumps(want))), index(got)
    return {"mong đợi": len(w), "nhận": len(got), "trùng lặp": len(got) - len(g), "thiếu": len(w.keys() - g.keys()),
            "thừa": len(g.keys() - w.keys()), "khác nội dung": sum(w[k] != g[k] for k in w.keys() & g.keys())}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("runs", type=Path, nargs="+")
    ap.add_argument("--bootstrap", default=BOOTSTRAP)
    ap.add_argument("--suffix", default="")
    a = ap.parse_args()
    events, alerts, _ = simulate(a.runs)
    got = [read_all(t + a.suffix, a.bootstrap) for t in (EVENTS, ALERTS, METRICS)]
    print("Sự kiện:", compare(events, got[0], lambda e: (e["event_id"], e["revision"])))
    print("Cảnh báo:", compare(alerts, got[1], lambda x: x["alert_id"], ignore=("alert_time",)))
    print("Tin trễ qua batch:", sum({m["mmsi"]: m["late_fixes"] for m in got[2] if "mmsi" in m}.values()),
          "| trễ hơn watermark:", sum({m["batch_id"]: m["dropped"] for m in got[2] if "batch_id" in m}.values()))


if __name__ == "__main__":
    main()
