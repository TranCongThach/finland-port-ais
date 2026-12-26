"""Phần xử lý dùng chung cho bản mô phỏng (rules/replay.py) và job Spark (streaming/detect.py).

CallRouter gắn mỗi lượt ghé vào đúng MMSI, chạy ở nơi thấy mọi tàu (trước Kafka).
VesselJob giữ toàn bộ trạng thái của một tàu, chạy trong toán tử có trạng thái.
"""
from collections import defaultdict
from dataclasses import astuple

from rules.alerts import Call, VesselAlerts, parse_call
from rules.detector import Fix, PortIndex
from rules.stream import VesselStream
from survey.report import call_mmsi

FUTURE_S = 60                       # tin có time vượt giờ nhận quá chừng này là đồng hồ sai


class CallRouter:
    """Đổi dòng tin thô (giờ nhận, loại, mmsi, nội dung) thành tin đầu vào theo từng tàu.

    Tin đầu vào: {"type": "fix" | "call" | "drop", "mmsi", "t": thời gian sự kiện, "recv", ...}
    """

    def __init__(self, reference: dict):
        self.reference, self.live, self.seen = reference, {}, set()
        self.owner = {}                     # portCallId -> MMSI đang giữ lượt ghé
        self.by_imo = defaultdict(dict)     # IMO -> {portCallId: bản mới nhất}, để gắn lại khi biết MMSI đúng
        self.unresolved = set()             # lượt ghé không tìm ra MMSI
        self.invalid = 0

    def route(self, recv: float, kind: str, mmsi: int | None, body: dict) -> list[dict]:
        if kind == "location":
            if body["time"] > recv + FUTURE_S:
                self.invalid += 1
                return []
            self.seen.add(mmsi)
            return [{"type": "fix", "mmsi": mmsi, "t": body["time"], "recv": recv, "body": body}]
        if kind == "metadata" and body.get("imo") and self.live.get(body["imo"]) != mmsi:
            self.live[body["imo"]] = mmsi
            return [m for c in list(self.by_imo[body["imo"]].values()) for m in self._assign(c, recv)]
        if kind == "port_call":
            if body.get("imoLloyds"):
                self.by_imo[body["imoLloyds"]][body["portCallId"]] = body
            return self._assign(body, recv)
        return []

    def _assign(self, c: dict, recv: float) -> list[dict]:
        call_id, mmsi, out = c["portCallId"], call_mmsi(c, self.live, self.reference, self.seen), []
        old = self.owner.get(call_id)
        if old and old != mmsi:              # trước đó gắn vào MMSI cũ của cùng con tàu
            out.append({"type": "drop", "mmsi": old, "t": recv, "recv": recv, "call_id": call_id})
        if mmsi:
            self.owner[call_id] = mmsi
            self.unresolved.discard(call_id)
            out.append({"type": "call", "mmsi": mmsi, "t": recv, "recv": recv, "call": astuple(parse_call(c))})
        else:
            self.unresolved.add(call_id)
        return out


class VesselJob:
    """Sự kiện và cảnh báo của một tàu."""

    def __init__(self, mmsi: int, ports: PortIndex):
        self.mmsi, self.ports = mmsi, ports
        self.stream, self.alerts = VesselStream(mmsi, ports), VesselAlerts(mmsi)

    def process(self, messages: list[tuple[int, dict]]) -> list[dict]:
        """messages: (offset, tin đầu vào) của tàu này trong một micro-batch, thứ tự bất kỳ."""
        messages = sorted(messages, key=lambda x: x[0])
        fixes = [(i, Fix(b["time"], m["recv"], b["lat"], b["lon"], b["sog"], b["navStat"]))
                 for i, m in messages if m["type"] == "fix" for b in [m["body"]]]
        events = self.stream.process(fixes)
        if fixes:
            self.alerts.on_fix(max(f.time for _, f in fixes))
        for e in events:
            self.alerts.on_event(e)
        if fixes:
            self.alerts.sync(self.stream.stay_id)
        for _, m in messages:
            if m["type"] == "call":
                self.alerts.on_call(Call(*m["call"]), m["recv"])
            elif m["type"] == "drop":
                self.alerts.calls.pop(m["call_id"], None)
        return events

    def due(self) -> float | None:
        return self.alerts.due()

    def fire(self, watermark: float) -> list[dict]:
        return self.alerts.fire(watermark) if self.alerts.calls else []

    def to_state(self) -> dict:
        return {"stream": self.stream.to_state(), "alerts": self.alerts.to_state()}

    @classmethod
    def from_state(cls, state: dict, mmsi: int, ports: PortIndex) -> "VesselJob":
        j = cls(mmsi, ports)
        j.stream = VesselStream.from_state(state["stream"], mmsi, ports)
        j.alerts = VesselAlerts.from_state(state["alerts"], mmsi)
        return j
