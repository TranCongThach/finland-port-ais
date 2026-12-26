"""Lớp giữa bộ quy tắc và hệ thống streaming: mã sự kiện cố định, số lần đính chính, lưu trạng thái.

Không phụ thuộc Kafka hay Spark và không chứa quy tắc nhận biết nào. Xem docs/thiet-ke-streaming.md.
"""
import hashlib
from collections.abc import Iterable
from dataclasses import asdict

from rules.detector import Config, Event, Fix, PortIndex, VesselTracker

STATE_VERSION = 2                   # tăng khi đổi quy tắc hoặc cách lưu trạng thái


def config_hash(cfg: Config) -> str:
    return hashlib.sha256(f"{STATE_VERSION}{sorted(asdict(cfg).items())}".encode()).hexdigest()[:12]


class VesselStream:
    """Xử lý từng micro-batch của một tàu và trả về bản ghi sự kiện."""

    def __init__(self, mmsi: int, ports: PortIndex, cfg: Config | None = None):
        self.cfg = cfg or Config()
        self.tracker = VesselTracker(mmsi, ports, self.cfg)
        self.stay_id: str | None = None      # event_id của lần cập/neo đang giữ
        self.revision = 0
        self.late = 0                        # số tin có time cũ hơn tin đã xử lý, không dùng được

    def process(self, batch: Iterable[tuple[int, Fix]]) -> list[dict]:
        """batch: (offset, Fix) theo thứ tự bất kỳ."""
        out = []
        for _, f in sorted(batch, key=lambda x: (x[1].time, x[0])):
            if self.tracker.last and f.time < self.tracker.last.time:
                self.late += 1
                continue
            out += [self._record(e) for e in self.tracker.feed(f)]
            if self.tracker.state in ("moving", "stopped"):
                self.stay_id = None          # bộ quy tắc có thể bắt đầu lại mà không phát sự kiện rời
        return out

    def _record(self, e: Event) -> dict:
        new_id = f"{e.mmsi}-{e.kind}-{int(e.event_time)}"
        body = {k: v for k, v in asdict(e).items() if k != "revises"} | {
            "experimental": "anchor" in e.kind,      # quy tắc neo chưa đủ tin cậy, không dùng cho cảnh báo
            "config_hash": config_hash(self.cfg)}
        if e.kind.startswith("leave_"):
            stay, self.stay_id = self.stay_id, None
            return {"event_id": new_id, "revision": 0, "stay_id": stay, **body}
        if e.revises is None:
            self.stay_id, self.revision = new_id, 0
        else:
            self.revision += 1
        return {"event_id": self.stay_id, "revision": self.revision, "stay_id": self.stay_id, **body}

    def to_state(self) -> dict:
        return {"config_hash": config_hash(self.cfg), "stay_id": self.stay_id, "revision": self.revision,
                "late": self.late, "tracker": self.tracker.to_state()}

    @classmethod
    def from_state(cls, state: dict, mmsi: int, ports: PortIndex, cfg: Config | None = None) -> "VesselStream":
        s = cls(mmsi, ports, cfg)
        if state["config_hash"] != config_hash(s.cfg):
            raise ValueError("trạng thái được lưu với ngưỡng hoặc phiên bản khác; cần checkpoint mới và phát lại")
        s.stay_id, s.revision, s.late = state["stay_id"], state["revision"], state["late"]
        s.tracker = VesselTracker.from_state(state["tracker"], mmsi, ports, s.cfg)
        return s
