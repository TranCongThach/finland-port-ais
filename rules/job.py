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


def valid_location(b: dict, recv: float) -> bool:
    """Tin vị trí đủ trường số và đồng hồ không chạy trước giờ nhận."""
    return (all(isinstance(b.get(k), int | float) and not isinstance(b[k], bool) for k in ("time", "lat", "lon", "sog"))
            and b["time"] <= recv + FUTURE_S)


class CallRouter:
    """Đổi dòng tin thô (giờ nhận, loại, mmsi, nội dung) thành tin đầu vào theo từng tàu.

    Tin đầu vào: {"type": "fix" | "call" | "drop", "mmsi", "t": thời gian sự kiện, "recv", ...}
    Lượt ghé mang "t" bằng thời gian AIS mới nhất, để khi mất nguồn AIS thì watermark đứng yên và
    không có loạt cảnh báo "mất tín hiệu" sai. Chưa có tin AIS nào thì dùng tạm giờ nhận.
    """

    def __init__(self, reference: dict, owner: dict | None = None):
        self.reference, self.live, self.seen = reference, {}, set()
        self.ship_imo = {m: i for i, m in reference.items()}
        self.clock = 0.0                    # thời gian AIS mới nhất
        self.owner = dict(owner or {})      # portCallId -> MMSI đang giữ lượt ghé
        self.restored = set(self.owner)     # lượt ghé còn theo lần thu trước, chưa có bằng chứng mới
        self.calls = {}                     # portCallId -> bản mới nhất
        self.by_imo = defaultdict(set)      # IMO -> {portCallId}, để gắn lại khi biết MMSI đúng
        self.by_mmsi = defaultdict(set)     # như trên, theo MMSI ghi trong lượt ghé
        self.unresolved = set()             # lượt ghé không tìm ra MMSI
        self.invalid = 0                    # tin thiếu trường hoặc sai giờ, không đưa vào xử lý

    def route(self, recv: float, kind: str, mmsi: int | None, body: dict) -> list[dict]:
        if kind == "location":
            if not mmsi or not valid_location(body, recv):
                self.invalid += 1
                return []
            self.clock = max(self.clock, body["time"])
            out = [{"type": "fix", "mmsi": mmsi, "t": body["time"], "recv": recv, "body": body}]
            if mmsi not in self.seen:
                self.seen.add(mmsi)
                calls = self.by_mmsi.get(mmsi, set()) | self.by_imo.get(self.ship_imo.get(mmsi), set())
                out += self._reassign(calls, recv)
            return out
        if kind == "metadata" and mmsi and body.get("imo") and self.live.get(body["imo"]) != mmsi:
            self.live[body["imo"]] = mmsi
            return self._reassign(self.by_imo.get(body["imo"], set()), recv)
        if kind == "port_call":
            try:
                call_id, call = body["portCallId"], astuple(parse_call(body))
            except (KeyError, TypeError, ValueError):
                self.invalid += 1
                return []
            before = self.calls.get(call_id, {})
            self.calls[call_id] = body
            for index, field in ((self.by_imo, "imoLloyds"), (self.by_mmsi, "mmsi")):
                index[before.get(field)].discard(call_id)      # lượt ghé có thể được sửa sang tàu khác
                if body.get(field):
                    index[body[field]].add(call_id)
            return self._assign(body, call, recv)
        return []

    def _reassign(self, calls: set, recv: float) -> list[dict]:
        """Gắn lại các lượt ghé mà MMSI đúng nay đã khác."""
        return [m for i in sorted(calls) for c in [self.calls[i]]
                if self.owner.get(i, 0) != call_mmsi(c, self.live, self.reference, self.seen)
                for m in self._assign(c, astuple(parse_call(c)), recv)]

    def _assign(self, body: dict, call: tuple, recv: float) -> list[dict]:
        call_id, mmsi = body["portCallId"], call_mmsi(body, self.live, self.reference, self.seen)
        out, t = [], self.clock or recv
        old = self.owner.pop(call_id, None)
        if call_id in self.restored and mmsi != old:
            if mmsi and (mmsi in self.seen or self.live.get(body.get("imoLloyds")) == mmsi):
                self.restored.discard(call_id)
            else:                            # chưa thấy tàu kia phát tin, có thể chỉ là MMSI cũ
                mmsi = old
        if old and old != mmsi:              # trước đó gắn vào MMSI cũ của cùng con tàu
            out.append({"type": "drop", "mmsi": old, "t": t, "recv": recv, "call_id": call_id})
        if mmsi:
            self.owner[call_id] = mmsi
            self.unresolved.discard(call_id)
            out.append({"type": "call", "mmsi": mmsi, "t": t, "recv": recv, "call": call})
        else:
            self.unresolved.add(call_id)
        return out


class VesselJob:
    """Sự kiện và cảnh báo của một tàu."""

    def __init__(self, mmsi: int, ports: PortIndex):
        self.mmsi, self.ports = mmsi, ports
        self.stream, self.alerts, self.last = VesselStream(mmsi, ports), VesselAlerts(mmsi), 0.0

    def process(self, messages: list[tuple[int, dict]]) -> list[dict]:
        """messages: (offset, tin đầu vào) của tàu này trong một micro-batch, thứ tự bất kỳ."""
        messages = sorted(messages, key=lambda x: x[0])
        self.last = max([self.last, *(m["t"] for _, m in messages)])
        fixes = [(i, Fix(b["time"], m["recv"], b["lat"], b["lon"], b["sog"], b.get("navStat", 15)))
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

    def due(self) -> float:
        """Giờ cần xét lại: cảnh báo gần nhất, hoặc lúc có thể quên tàu này."""
        return min(self.alerts.due() or self._forget_at(), self._forget_at())

    def fire(self, watermark: float) -> list[dict]:
        return self.alerts.fire(watermark)

    def expired(self, watermark: float) -> bool:
        return watermark >= self._forget_at()

    def _forget_at(self) -> float:
        """7 ngày sau tin cuối và sau mọi ETA/ETD, làm tròn lên theo ngày để không phải đặt lại timer ở mỗi tin."""
        last = max([self.last, *(t for c in self.alerts.calls.values() for t in (c.eta, c.etd) if t)])
        return ((last + self.alerts.cfg.keep_s) // 86400 + 1) * 86400

    def to_state(self) -> dict:
        return {"stream": self.stream.to_state(), "alerts": self.alerts.to_state(), "last": self.last}

    @classmethod
    def from_state(cls, state: dict, mmsi: int, ports: PortIndex) -> "VesselJob":
        j = cls(mmsi, ports)
        j.stream = VesselStream.from_state(state["stream"], mmsi, ports)
        j.alerts, j.last = VesselAlerts.from_state(state["alerts"], mmsi), state["last"]
        return j
