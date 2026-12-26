"""Kafka -> PostgreSQL -> Grafana thật với dữ liệu giả. Chỉ chạy khi đặt KAFKA_TEST=1.

Dùng một cơ sở dữ liệu tạm riêng, không đụng tới cơ sở dữ liệu đang dùng.
"""
import json
import os
import time
import urllib.request
from pathlib import Path

import pytest

if not os.environ.get("KAFKA_TEST"):
    pytest.skip("cần Kafka, PostgreSQL và Grafana, đặt KAFKA_TEST=1 để chạy", allow_module_level=True)

import psycopg
from confluent_kafka import Producer

from dashboard.serve import DSN, serve
from streaming.topics import ALERTS, BOOTSTRAP, EVENTS, create_topics

DASHBOARD = Path(__file__).parent.parent / "dashboard" / "grafana" / "dashboards" / "port_ais.json"


@pytest.fixture
def database():
    name = f"test_{time.time_ns()}"
    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute(f"create database {name}")
        yield DSN.rsplit("/", 1)[0] + "/" + name
        db.execute(f"drop database {name} with (force)")


def event(revision, event_time, config="a"):
    return {"event_id": "1-berth-100", "revision": revision, "stay_id": "1-berth-100", "mmsi": 1, "kind": "berth",
            "event_time": event_time, "detected_time": 300, "locode": "FIAAA", "area": None, "lat": 60.0, "lon": 25.0,
            "start_known": True, "experimental": False, "config_hash": config}


def test_duplicates_and_old_revisions_do_not_change_the_table(database, tmp_path):
    suffix = f".pytest{time.time_ns()}"
    create_topics(suffix=suffix)
    alert = {"alert_id": "7-x", "kind": "late_arrival", "status": "late", "mmsi": 1, "port_call_id": 7,
             "locode": "FIAAA", "target_time": 100, "alert_time": 1900, "notify": True}

    def load(*rows):
        p = Producer({"bootstrap.servers": BOOTSTRAP})
        for r in rows:
            p.produce((ALERTS if "alert_id" in r else EVENTS) + suffix, json.dumps(r))
        assert p.flush(20) == 0
        return serve(database, BOOTSTRAP, suffix, None, tmp_path / "none.duckdb", once=True)
    assert load(event(0, 100), event(1, 200), alert) == {"events": 1, "alerts": 1, "daily_quality": 0}
    assert load(event(0, 100), alert)["events"] == 1          # job chạy lại nên gửi lặp bản cũ
    with psycopg.connect(database) as db:
        assert db.execute("select revision, extract(epoch from event_time)::int from events").fetchall() == [(1, 200)]
        assert db.execute("select sum(next_offset) from kafka_offsets").fetchone() == (5,)
        db.execute("update kafka_offsets set next_offset = 99 where topic like 'vessel.events%'")   # topic bị tạo lại
        db.commit()
        load(event(0, 300, "b"))                                  # quy tắc mới thay kết quả của quy tắc cũ
        assert db.execute("select revision, extract(epoch from event_time)::int from events").fetchall() == [(0, 300)]
    with pytest.raises(SystemExit):
        serve(database, BOOTSTRAP, ".khac", None, tmp_path / "none.duckdb", once=True)


def test_every_dashboard_query_runs():
    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute((DASHBOARD.parents[2] / "schema.sql").read_text(encoding="utf-8"))
    panels = [p for p in json.loads(DASHBOARD.read_text(encoding="utf-8"))["panels"] if "targets" in p]
    assert len(panels) >= 8
    for p in panels:
        query = {**p["targets"][0], "maxDataPoints": 100, "intervalMs": 60000}
        body = {"queries": [query], "from": "now-24h", "to": "now"}
        r = urllib.request.Request("http://127.0.0.1:3000/api/ds/query", json.dumps(body).encode(),
                                   {"Content-Type": "application/json"})
        with urllib.request.urlopen(r, timeout=30) as answer:      # lỗi SQL thì Grafana trả mã 4xx/5xx
            assert "error" not in json.load(answer)["results"]["A"], p["title"]
