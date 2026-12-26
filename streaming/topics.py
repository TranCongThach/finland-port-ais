"""Tên topic và cách tạo. Xem docs/thiet-ke-streaming.md mục 3."""
import time

from confluent_kafka import KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = "127.0.0.1:9092"
DAY = 86_400_000
# vessel.input chỉ một phân vùng: AIS và lượt ghé phải giữ đúng thứ tự nhận với nhau, nếu không thì khi đọc bù
# phần chạy trước sẽ đẩy watermark lên và làm phần chạy sau bị coi là trễ.
INPUT, EVENTS, ALERTS, METRICS = "vessel.input", "vessel.events", "vessel.alerts", "vessel.metrics"
OWNERS = "vessel.owners"            # portCallId -> MMSI đang giữ lượt ghé, để lần thu sau biết mà gỡ khỏi tàu cũ
RETENTION = {INPUT: 7 * DAY, EVENTS: 30 * DAY, ALERTS: 30 * DAY, METRICS: 7 * DAY}


def create_topics(bootstrap: str = BOOTSTRAP, suffix: str = ""):
    """Tạo các topic còn thiếu. suffix để chạy thử tách khỏi topic thật."""
    admin = AdminClient({"bootstrap.servers": bootstrap})
    have = admin.list_topics(timeout=10).topics
    config = {n: {"retention.ms": str(ms)} for n, ms in RETENTION.items()} | {OWNERS: {"cleanup.policy": "compact"}}
    new = [NewTopic(n + suffix, 1, 1, config=c) for n, c in config.items() if n + suffix not in have]
    for name, f in (admin.create_topics(new) if new else {}).items():
        try:
            f.result()
        except KafkaException as e:
            raise RuntimeError(f"không tạo được topic {name}: {e}") from e


def offsets(consumer, topic: str, wait_s: float = 30) -> tuple[int, int]:
    """(offset đầu, offset cuối) của phân vùng 0. Topic vừa tạo cần vài giây mới dùng được nên phải thử lại."""
    until = time.monotonic() + wait_s
    while True:
        try:
            return consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
        except KafkaException:
            if time.monotonic() > until:
                raise
            time.sleep(0.5)
