"""Job Spark: đọc vessel.input, giữ trạng thái từng tàu, ghi sự kiện và cảnh báo ra Kafka.

    .venv/bin/python -m streaming.detect --ports data/<lần_thu>/reference/ports.json.gz

Không có quy tắc nhận biết nào ở đây: mọi việc nằm trong rules/job.py. Cần Java 17 (biến JAVA_HOME).
"""
import argparse
import json
import os
import sys
from pathlib import Path

from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StatefulProcessor

from rules.evaluate import load_ports_file
from rules.job import VesselJob
from streaming.topics import ALERTS, BOOTSTRAP, EVENTS, INPUT, METRICS, create_topics

ROOT = Path(__file__).resolve().parent.parent
HOME = Path(os.environ.get("FPA_HOME") or Path.home() / ".cache" / "finland-port-ais")
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4"
WATERMARK = "2 minutes"             # tạm thời, giống rules/replay.py


class VesselProcessor(StatefulProcessor):
    """Khóa là MMSI. Trạng thái: JSON của VesselJob và timer đang đặt (mili giây)."""

    def __init__(self, ports, suffix=""):
        self.ports, self.suffix = ports, suffix

    def init(self, handle):
        self.handle = handle
        self.state = handle.getValueState("job", "json string, timer bigint")

    def handleInputRows(self, key, rows, timerValues):
        job, timer = self._load(key)
        before = job.stream.late
        out = [self._row(EVENTS, f"{e['event_id']}", e) for e in
               job.process([(r.offset, json.loads(r.value)) for r in rows])]
        if job.stream.late > before:
            out.append(self._row(METRICS, str(key[0]), {"mmsi": key[0], "late_fixes": job.stream.late}))
        return iter(out + self._finish(job, timer, timerValues))

    def handleExpiredTimer(self, key, timerValues, expiredTimerInfo):
        job, _ = self._load(key)             # timer tới hạn đã được Spark tự xóa
        return iter(self._finish(job, None, timerValues))

    def close(self):
        pass

    def _load(self, key):
        if not self.state.exists():
            return VesselJob(key[0], self.ports), None
        state, timer = self.state.get()
        return VesselJob.from_state(json.loads(state), key[0], self.ports), timer

    def _finish(self, job, timer, timerValues):
        alerts = job.fire(timerValues.getCurrentWatermarkInMs() / 1000)
        due = job.due()
        due = None if due is None else int(due * 1000)
        if due != timer:
            if timer is not None:
                self.handle.deleteTimer(timer)
            if due is not None:
                self.handle.registerTimer(due)
        self.state.update((json.dumps(job.to_state(), separators=(",", ":")), due))
        return [self._row(ALERTS, a["alert_id"], a) for a in alerts]

    def _row(self, topic, key, body):
        return Row(topic=topic + self.suffix, key=key, value=json.dumps(body, ensure_ascii=False))


def session(app: str = "finland-port-ais", packages=(KAFKA_PACKAGE,), conf=None) -> SparkSession:
    path = [str(ROOT), *filter(None, [os.environ.get("PYTHONPATH")])]
    os.environ["PYTHONPATH"] = os.pathsep.join(path)      # để tiến trình Python của Spark thấy rules/
    os.environ["PYSPARK_PYTHON"] = sys.executable
    if "JAVA_HOME" not in os.environ and (HOME / "jre").exists():
        os.environ["JAVA_HOME"] = str(HOME / "jre")
    return (SparkSession.builder.master("local[4]").appName(app).config(map=conf or {})
            .config("spark.jars.packages", ",".join(packages))
            .config("spark.driver.memory", "2g")
            .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.streaming.stateStore.providerClass",
                    "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
            .getOrCreate())


def start(spark, ports, checkpoint: Path, bootstrap=BOOTSTRAP, suffix="", max_offsets=None, once=False,
          interval="10 seconds"):
    source = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", bootstrap)
              .option("subscribe", INPUT + suffix).option("startingOffsets", "earliest"))
    if max_offsets:
        source = source.option("maxOffsetsPerTrigger", max_offsets)
    rows = (source.load()
            .select(F.col("key").cast("string").cast("bigint").alias("mmsi"), "offset",
                    F.col("value").cast("string").alias("value"))
            .withColumn("event_time", F.timestamp_seconds(F.get_json_object("value", "$.t").cast("double")))
            .withWatermark("event_time", WATERMARK))
    out = rows.groupBy("mmsi").transformWithState(
        VesselProcessor(ports, suffix), "topic string, key string, value string", "Append", "EventTime")
    writer = (out.writeStream.format("kafka").option("kafka.bootstrap.servers", bootstrap)
              .option("checkpointLocation", str(checkpoint)).outputMode("append").queryName("detect"))
    return (writer.trigger(availableNow=True) if once else writer.trigger(processingTime=interval)).start()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ports", type=Path, required=True, help="file ports.json.gz trong thư mục reference/")
    ap.add_argument("--checkpoint", type=Path, default=HOME / "checkpoints" / "detect")
    ap.add_argument("--bootstrap", default=BOOTSTRAP)
    ap.add_argument("--suffix", default="")
    ap.add_argument("--max-offsets", type=int, help="số tin tối đa mỗi batch khi đọc bù")
    ap.add_argument("--once", action="store_true", help="xử lý hết tin đang có rồi dừng")
    a = ap.parse_args()
    create_topics(a.bootstrap, a.suffix)
    spark = session()
    spark.sparkContext.setLogLevel("ERROR")
    q = start(spark, load_ports_file(a.ports), a.checkpoint, a.bootstrap, a.suffix, a.max_offsets, a.once)
    try:
        q.awaitTermination()
    except KeyboardInterrupt:
        q.stop()
    spark.stop()


if __name__ == "__main__":
    main()
