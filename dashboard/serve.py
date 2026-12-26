"""Đưa sự kiện, cảnh báo và kết quả đối soát vào PostgreSQL cho Grafana đọc.

    .venv/bin/python -m dashboard.serve --reference data/<lần_thu>/reference [--once]

Offset Kafka được lưu cùng giao dịch với dữ liệu, nên bị ngắt lúc nào cũng không mất và không lặp.
Mỗi cơ sở dữ liệu chỉ chứa một --suffix; đổi hậu tố thì thêm --reset để xóa phần đã nạp.
Đổi quy tắc hay ngưỡng (config_hash khác) thì sự kiện của bản cũ bị bỏ khỏi dashboard, bản đầy đủ vẫn còn trong Iceberg.
"""
import argparse
import json
import os
import time
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, TopicPartition

from rules.evaluate import load_gz
from streaming.topics import ALERTS, BOOTSTRAP, EVENTS, create_topics, offsets
from survey.collect import ROOT

DSN = os.environ.get("AIS_PG") or "postgresql://port_ais:port_ais@127.0.0.1:5433/port_ais"
QUALITY_DB = ROOT / "work" / "reconcile" / "port_ais.duckdb"
SCHEMA = Path(__file__).with_name("schema.sql")
QUALITY = ("day", "kind", "experimental", "hits", "missed", "excluded", "extra", "extra_to_check", "recall",
           "within_5_min", "within_10_min", "median_diff_minutes", "median_detect_minutes")
EVENT_SQL = """
    insert into events values (%(event_id)s, %(revision)s, %(stay_id)s, %(mmsi)s, %(kind)s,
        to_timestamp(%(event_time)s), to_timestamp(%(detected_time)s),
        %(locode)s, %(area)s, %(lat)s, %(lon)s, %(start_known)s, %(experimental)s,
        %(config_hash)s)
    on conflict (event_id) do update set revision = excluded.revision, stay_id = excluded.stay_id,
        event_time = excluded.event_time, detected_time = excluded.detected_time, locode = excluded.locode,
        area = excluded.area, lat = excluded.lat, lon = excluded.lon, start_known = excluded.start_known
    where excluded.revision > events.revision"""
ALERT_SQL = """
    insert into alerts values (%(alert_id)s, %(kind)s, %(status)s, %(mmsi)s, %(port_call_id)s, %(locode)s,
        to_timestamp(%(target_time)s), to_timestamp(%(alert_time)s), %(notify)s)
    on conflict (alert_id) do nothing"""


def load_names(db, reference: Path):
    ships = [(v["mmsi"], v.get("name"), v.get("shipType")) for v in load_gz(reference / "vessels.json.gz")]
    ports = [(f["locode"], f["properties"].get("locationName"))
             for f in load_gz(reference / "ports.json.gz")["ssnLocations"]["features"]]
    with db.transaction(), db.cursor() as c:
        c.executemany("insert into ships values (%s, %s, %s) on conflict (mmsi) do update "
                      "set name = excluded.name, ship_type = excluded.ship_type", ships)
        c.executemany("insert into ports values (%s, %s) "
                      "on conflict (locode) do update set name = excluded.name", ports)


def load_quality(db, path: Path) -> bool:
    """Chép bảng đối soát do dbt dựng. Trả về False nếu dbt đang ghi file, để thử lại sau."""
    import duckdb
    try:
        with duckdb.connect(str(path), read_only=True) as d:
            rows = d.execute(f"select {', '.join(QUALITY)} from daily_quality").fetchall()
    except (duckdb.IOException, duckdb.CatalogException):
        return False
    with db.transaction(), db.cursor() as c:
        c.execute("delete from daily_quality")
        c.executemany(f"insert into daily_quality ({', '.join(QUALITY)}) "
                      f"values ({', '.join(['%s'] * len(QUALITY))})", rows)
    return True


def start_offset(db, consumer, topic: str) -> int:
    """Tiếp từ offset đã lưu; phần đã bị Kafka xóa vì hết hạn thì bỏ qua."""
    low, end = offsets(consumer, topic)
    row = db.execute("select next_offset from kafka_offsets where topic = %s", [topic]).fetchone()
    if row and row[0] > end:
        print(f"{topic} đã được tạo lại, đọc từ đầu")
        return low
    return max(low, row[0] if row else 0)


def claim(db, suffix: str, reset: bool):
    """Không cho dữ liệu chạy thử lẫn vào dữ liệu thật."""
    with db.transaction():
        if reset:
            db.execute("truncate source, kafka_offsets, events, alerts")
        row = db.execute("select suffix from source").fetchone()
        if row and row[0] != suffix:
            raise SystemExit(f"Dashboard đang chứa dữ liệu của hậu tố '{row[0]}'; "
                             f"thêm --reset để thay bằng '{suffix}'.")
        if not row:
            db.execute("insert into source values (%s)", [suffix])


def store(db, messages: list):
    """Một lô tin từ Kafka và offset của chúng, trong cùng một giao dịch."""
    with db.transaction(), db.cursor() as c:
        for m in messages:
            row = json.loads(m.value())
            if m.topic().startswith(EVENTS):
                c.execute("delete from events where config_hash <> %(config_hash)s", row)
                c.execute(EVENT_SQL, row)
            else:
                c.execute(ALERT_SQL, row)
        for topic, at in {m.topic(): m.offset() + 1 for m in messages}.items():
            c.execute("insert into kafka_offsets values (%s, %s) on conflict (topic) do update "
                      "set next_offset = excluded.next_offset", [topic, at])


def serve(dsn: str, bootstrap: str, suffix: str, reference: Path | None, quality: Path, once: bool,
          reset: bool = False):
    create_topics(bootstrap, suffix)
    topics, quality_at = [EVENTS + suffix, ALERTS + suffix], None
    k = Consumer({"bootstrap.servers": bootstrap, "group.id": "dashboard", "enable.auto.commit": False})
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute(SCHEMA.read_text(encoding="utf-8"))
        claim(db, suffix, reset)
        if reference:
            load_names(db, reference)
        ends = {t: offsets(k, t)[1] for t in topics}
        at = {t: start_offset(db, k, t) for t in topics}
        k.assign([TopicPartition(t, 0, at[t]) for t in topics])
        try:
            while True:
                mtime = quality.stat().st_mtime if quality.exists() else None
                # Chờ file yên một lúc để không giành khóa với dbt đang chạy
                if mtime != quality_at and (once or time.time() - mtime > 15) and load_quality(db, quality):
                    quality_at = mtime
                messages = k.consume(500, timeout=1 if once else 5)
                if bad := [m.error() for m in messages if m.error()]:
                    raise RuntimeError(f"Kafka báo lỗi: {bad[0]}")
                if messages:
                    store(db, messages)
                    at.update({m.topic(): m.offset() + 1 for m in messages})
                if once and all(at[t] >= ends[t] for t in topics):
                    break
        finally:
            k.close()
        n = {t: db.execute(f"select count(*) from {t}").fetchone()[0] for t in ("events", "alerts", "daily_quality")}
    return n


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--reference", type=Path, help="thư mục reference/ của một lần thu, để có tên tàu và tên cảng")
    ap.add_argument("--quality", type=Path, default=QUALITY_DB)
    ap.add_argument("--dsn", default=DSN)
    ap.add_argument("--bootstrap", default=BOOTSTRAP)
    ap.add_argument("--suffix", default="")
    ap.add_argument("--once", action="store_true", help="nạp hết tin đang có rồi dừng")
    ap.add_argument("--reset", action="store_true", help="xóa sự kiện, cảnh báo đã nạp vào PostgreSQL rồi nạp lại")
    a = ap.parse_args()
    try:
        print("Số dòng:", serve(a.dsn, a.bootstrap, a.suffix, a.reference, a.quality, a.once, a.reset))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
