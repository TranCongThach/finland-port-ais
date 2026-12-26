"""Ghi các topic Kafka vào bảng Iceberg.

    .venv/bin/python -m streaming.lake [--once] [--count]

Bảng: port_ais.input (mọi tin đầu vào), port_ais.events (mọi bản, kể cả đính chính), port_ais.alerts.
latest_events() chỉ giữ bản có revision lớn nhất của mỗi event_id.
Danh mục đang là kiểu thư mục (hadoop), đủ cho một máy và một job ghi. Nhiều job ghi thì cần danh mục có khóa.
"""
import argparse
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

from streaming.detect import HOME, KAFKA_PACKAGE, session
from streaming.topics import ALERTS, BOOTSTRAP, EVENTS, INPUT, create_topics

ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"
DB = "lake.port_ais"
KAFKA_COLS = "kafka_offset BIGINT, kafka_time TIMESTAMP"
TABLES = {
    INPUT: ("input", "mmsi BIGINT, type STRING, event_time TIMESTAMP, received_time TIMESTAMP, body STRING",
            {"mmsi": "mmsi", "type": "type", "event_time": "t", "received_time": "recv"}),
    EVENTS: ("events", "event_id STRING, revision INT, mmsi BIGINT, kind STRING, event_time TIMESTAMP, "
             "detected_time TIMESTAMP, locode STRING, body STRING",
             {k: k for k in ("event_id", "revision", "mmsi", "kind", "event_time", "detected_time", "locode")}),
    ALERTS: ("alerts", "alert_id STRING, mmsi BIGINT, kind STRING, status STRING, alert_time TIMESTAMP, "
             "locode STRING, body STRING",
             {k: k for k in ("alert_id", "mmsi", "kind", "status", "alert_time", "locode")}),
}


def lake_session(warehouse: Path):
    return session("lake", (KAFKA_PACKAGE, ICEBERG_PACKAGE), {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.lake": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.lake.type": "hadoop",
        "spark.sql.catalog.lake.warehouse": warehouse.resolve().as_uri(),
    })


def columns(schema: str) -> list[tuple[str, str]]:
    return [tuple(c.split()) for c in schema.split(", ")]


def create_tables(spark):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {DB}")
    for name, schema, _ in TABLES.values():
        spark.sql(f"CREATE TABLE IF NOT EXISTS {DB}.{name} ({schema}, {KAFKA_COLS}) USING iceberg "
                  "PARTITIONED BY (days(kafka_time))")


def parse(rows, schema: str, fields: dict):
    def value(col, kind):
        raw = F.get_json_object("value", f"$.{fields[col]}")
        return F.timestamp_seconds(raw.cast("double")) if kind == "TIMESTAMP" else raw.cast(kind)
    rows = rows.select(F.col("value").cast("string").alias("value"), "offset", "timestamp")
    return rows.select(*[F.col("value").alias(c) if c == "body" else value(c, k).alias(c) for c, k in columns(schema)],
                       F.col("offset").alias("kafka_offset"), F.col("timestamp").alias("kafka_time"))


def start(spark, checkpoint: Path, bootstrap=BOOTSTRAP, suffix="", once=False, interval="1 minute") -> list:
    queries = []
    for topic, (name, schema, fields) in TABLES.items():
        rows = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", bootstrap)
                .option("subscribe", topic + suffix).option("startingOffsets", "earliest").load())
        w = (parse(rows, schema, fields).writeStream.format("iceberg").outputMode("append").queryName(name)
             .option("fanout-enabled", "true").option("checkpointLocation", str(checkpoint / name)))
        queries.append((w.trigger(availableNow=True) if once else w.trigger(processingTime=interval))
                       .toTable(f"{DB}.{name}"))
    return queries


def latest_events(spark):
    """Bản mới nhất của mỗi sự kiện; bỏ luôn dòng trùng do job chạy lại."""
    newest = Window.partitionBy("event_id").orderBy(F.desc("revision"), F.desc("kafka_offset"))
    return spark.table(f"{DB}.events").withColumn("n", F.row_number().over(newest)).where("n = 1").drop("n")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--warehouse", type=Path, help="mặc định theo --suffix, trong ~/.cache")
    ap.add_argument("--checkpoint", type=Path, help="mặc định nằm cạnh --warehouse")
    ap.add_argument("--bootstrap", default=BOOTSTRAP)
    ap.add_argument("--suffix", default="")
    ap.add_argument("--once", action="store_true", help="ghi hết tin đang có rồi dừng")
    ap.add_argument("--count", action="store_true", help="chỉ in số dòng từng bảng")
    a = ap.parse_args()
    warehouse = a.warehouse or HOME / f"warehouse{a.suffix}"
    # Kho riêng thì checkpoint riêng: kho mới mà dùng checkpoint cũ sẽ thiếu dữ liệu mà không báo lỗi
    checkpoint = a.checkpoint or (warehouse.with_name(f"{warehouse.name}-checkpoints") if a.warehouse
                                  else HOME / "checkpoints" / f"lake{a.suffix}")
    spark = lake_session(warehouse)
    spark.sparkContext.setLogLevel("ERROR")
    if not a.count:
        create_topics(a.bootstrap, a.suffix)
        create_tables(spark)
        for name, *_ in TABLES.values():
            if not (checkpoint / name).exists() and spark.table(f"{DB}.{name}").limit(1).count():
                spark.stop()
                ap.error(f"bảng {name} đã có dữ liệu nhưng không có checkpoint ở {checkpoint}; chạy tiếp sẽ ghi trùng")
        queries = start(spark, checkpoint, a.bootstrap, a.suffix, a.once)
        try:
            if a.once:
                for q in queries:
                    q.awaitTermination()
            else:
                spark.streams.awaitAnyTermination()     # một luồng hỏng thì dừng hết, không chạy tiếp thiếu bảng
        except KeyboardInterrupt:
            pass
        finally:
            for q in queries:
                q.stop()
    if a.once or a.count:
        for name, *_ in TABLES.values():
            print(f"{name}: {spark.table(f'{DB}.{name}').count()} dòng")
        print(f"events, chỉ bản mới nhất: {latest_events(spark).count()} dòng")
    spark.stop()


if __name__ == "__main__":
    main()
