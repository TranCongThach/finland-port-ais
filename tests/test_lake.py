"""Dọn Iceberg không được làm mất dòng nào, kể cả khi đang ghi. Cần Java: KAFKA_TEST=1, chạy riêng một tiến trình."""
import os
import time
from datetime import timedelta

import pytest

pytestmark = pytest.mark.skipif(not os.environ.get("KAFKA_TEST"), reason="cần Java và thư viện Iceberg")


def test_clean_keeps_every_row_while_writing(tmp_path):
    from streaming.lake import DB, clean, lake_session
    spark = lake_session(tmp_path / "wh")
    table = f"{DB}.thu"
    data = tmp_path / "wh/port_ais/thu/data"
    try:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {DB}")
        spark.sql(f"CREATE TABLE {table} (timestamp TIMESTAMP, value BIGINT) USING iceberg")

        def write():
            return (spark.readStream.format("rate").option("rowsPerSecond", 200).load().writeStream.format("iceberg")
                    .outputMode("append").option("checkpointLocation", str(tmp_path / "ck"))
                    .trigger(processingTime="500 milliseconds").toTable(table))
        q = write()
        for _ in range(3):
            time.sleep(4)
            clean(spark, ["thu"], keep=timedelta(0), retain=2)
            assert q.isActive, q.exception()
        q.stop()
        q = write()                                 # chạy tiếp từ checkpoint sau khi snapshot cũ đã bị xóa
        time.sleep(4)
        q.stop()
        rows, distinct, top = spark.sql(f"SELECT count(*), count(DISTINCT value), max(value) FROM {table}").first()
        assert rows == distinct == top + 1 > 1000   # nguồn rate đếm 0, 1, 2...: thiếu hay lặp đều lộ ra
        written = len(list(data.rglob("*.parquet")))
        clean(spark, ["thu"], keep=timedelta(0), retain=1)
        assert len(list(data.rglob("*.parquet"))) < written
        assert spark.table(table).count() == rows
    finally:
        spark.stop()
