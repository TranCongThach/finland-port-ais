"""Kafka + Spark thật với dữ liệu giả. Chỉ chạy khi đặt KAFKA_TEST=1 và Kafka đang mở ở 127.0.0.1:9092."""
import json
import os
import time

import pytest

if not os.environ.get("KAFKA_TEST"):
    pytest.skip("cần Kafka và Java, đặt KAFKA_TEST=1 để chạy", allow_module_level=True)

from confluent_kafka import Consumer, Producer, TopicPartition

from rules.detector import PortIndex
from rules.job import VesselJob
from streaming.detect import session, start
from streaming.topics import ALERTS, BOOTSTRAP, EVENTS, INPUT, create_topics

H, PORTS = 3600, PortIndex({("FIAAA", "A1"): (60.0, 25.0)}, {})


def fix(mmsi, t, sog=0.0, lat=60.0):
    return {"type": "fix", "mmsi": mmsi, "t": t, "recv": t + 1,
            "body": {"time": t, "lat": lat, "lon": 25.0, "sog": sog, "navStat": 0}}


def send(suffix, messages):
    p = Producer({"bootstrap.servers": BOOTSTRAP})
    for m in messages:
        p.produce(INPUT + suffix, json.dumps(m), str(m["mmsi"]))
    assert p.flush(20) == 0


def read(topic):
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "test", "enable.auto.commit": False})
    tp, out = TopicPartition(topic, 0, 0), []
    end = c.get_watermark_offsets(tp, timeout=10)[1]
    c.assign([tp])
    while c.position([tp])[0].offset < end:
        m = c.poll(10)
        assert m is not None and not m.error()
        out.append(json.loads(m.value()))
    c.close()
    return out


def test_restart_keeps_state_and_silent_ship_still_gets_its_alert(tmp_path):
    suffix = f".pytest{time.time_ns()}"
    create_topics(suffix=suffix)
    # Tàu 1 vào bến lúc 00:10 rồi im lặng; ETD 02:00. Tàu 2 chạy ngoài khơi, đẩy thời gian đi tiếp.
    arrive = [fix(1, t, 5.0 if t < 600 else 0.0, 60.0 - max(0, 600 - t) * 1e-5) for t in range(10, 1200, 10)]
    call = {"type": "call", "mmsi": 1, "t": 20, "recv": 20, "call": [7, "FIAAA", 600, 2 * H, True, False]}
    first = [fix(2, 10, 5.0, 59.0), call, *arrive]
    spark = session("test")
    try:
        for part in (first, [fix(2, 2.4 * H, 5.0, 59.5)], [fix(2, 2.6 * H, 5.0, 59.6)]):
            send(suffix, part)                    # mỗi phần là một lần chạy lại job với cùng checkpoint
            start(spark, PORTS, tmp_path / "ck", suffix=suffix, once=True).awaitTermination()
    finally:
        spark.stop()

    job = VesselJob(1, PORTS)
    want = job.process(list(enumerate(first[1:])))
    assert [e["kind"] for e in want] == ["berth"]
    assert read(EVENTS + suffix) == want
    alerts = read(ALERTS + suffix)
    assert [(a["mmsi"], a["kind"], a["status"]) for a in alerts] == [(1, "late_departure", "signal_lost")]
