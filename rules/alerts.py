"""Cảnh báo tàu trễ so với ETA/ETD. Python thuần: nơi gọi quyết định khi nào tới giờ hẹn.

Thời gian ở đây là thời gian sự kiện (watermark), không phải giờ máy. Xem docs/thiet-ke-streaming.md mục 7.
Mọi ngưỡng trong AlertConfig là TẠM THỜI.
"""
from dataclasses import asdict, astuple, dataclass

from survey.report import ts

ANCHOR_PORT = "FIANK"               # "cảng" này trong port-calls là khu neo; quy tắc neo còn thử nghiệm


@dataclass(frozen=True)
class AlertConfig:
    delay_s: int = 1800             # quá ETA/ETD bao lâu thì báo
    lost_s: int = 1800              # im lặng bao lâu thì coi là mất tín hiệu
    early_s: int = 3 * 3600         # cập sớm hơn ETA tối đa chừng này vẫn tính cho lượt ghé đó
    keep_s: int = 7 * 86400         # quên lượt ghé và lần cập cũ


@dataclass(frozen=True)
class Call:
    id: int
    locode: str
    eta: float | None
    etd: float | None
    arrived: bool                   # đã có ATA
    departed: bool                  # mọi khu của lượt ghé đã có ATD


def parse_call(raw: dict) -> Call:
    areas = raw.get("portAreaDetails") or []

    def times(k):
        return [ts(a[k]).timestamp() for a in areas if a.get(k)]
    return Call(raw["portCallId"], raw["portToVisit"], min(times("eta"), default=None), max(times("etd"), default=None),
                bool(times("ata")), bool(areas) and len(times("atd")) == len(areas))


class VesselAlerts:
    """Theo dõi các lượt ghé của một tàu. Gọi on_* khi có dữ liệu, due() để biết giờ hẹn, fire() khi tới giờ."""

    def __init__(self, mmsi: int, cfg: AlertConfig | None = None):
        self.mmsi, self.cfg = mmsi, cfg or AlertConfig()
        self.calls: dict[int, Call] = {}
        self.stays: dict[str, list] = {}       # event_id cập -> [locode, lúc cập, lúc rời | None]
        self.done: dict[str, float] = {}       # alert_id đã xử lý -> mốc ETA/ETD
        self.last_seen: float | None = None

    def on_fix(self, time: float):
        self.last_seen = max(time, self.last_seen or time)

    def on_event(self, e: dict):
        """Bản ghi từ rules.stream. Sự kiện neo không dùng cho cảnh báo."""
        if e["kind"] == "berth":
            self.stays[e["stay_id"]] = [e["locode"], e["event_time"], None]
        elif e["kind"] == "leave_berth" and e["stay_id"] in self.stays:
            self.stays[e["stay_id"]][2] = e["event_time"]

    def sync(self, stay_id: str | None):
        """Đóng các lần cập mà bộ quy tắc không còn giữ, ví dụ khi nó bắt đầu lại vì vị trí nhảy."""
        for k, s in self.stays.items():
            if s[2] is None and k != stay_id:
                s[2] = self.last_seen

    def on_call(self, c: Call, now: float):
        """now: lúc hệ thống biết bản ghi này. Mốc MỚI mà đã quá hạn từ trước đó thì không báo muộn."""
        waiting = {alert_id for alert_id, *_ in self._targets(self.calls[c.id])} if c.id in self.calls else set()
        self.calls[c.id] = c
        for alert_id, _, target in self._targets(c):
            if alert_id not in waiting and target + self.cfg.delay_s <= now:
                self.done.setdefault(alert_id, target)

    def _targets(self, c: Call):
        if c.locode == ANCHOR_PORT:
            return
        if c.eta and not c.arrived:
            yield f"{c.id}-late_arrival-{int(c.eta)}", "late_arrival", c.eta
        if c.etd and not c.departed:
            yield f"{c.id}-late_departure-{int(c.etd)}", "late_departure", c.etd

    def _pending(self):
        return [(target + self.cfg.delay_s, alert_id, kind, target, c) for c in self.calls.values()
                for alert_id, kind, target in self._targets(c) if alert_id not in self.done]

    def due(self) -> float | None:
        """Giờ hẹn gần nhất."""
        return min((p[0] for p in self._pending()), default=None)

    def fire(self, now: float) -> list[dict]:
        out = []
        for due, alert_id, kind, target, c in sorted(self._pending(), key=lambda p: p[:2]):
            if due > now:
                break
            self.done[alert_id] = target
            if kind == "late_arrival" and self._has_arrived(c) or kind == "late_departure" and not self._still_there(c):
                continue
            status = ("no_data" if self.last_seen is None
                      else "signal_lost" if now - self.last_seen > self.cfg.lost_s else "late")
            out.append({"alert_id": alert_id, "kind": kind, "status": status, "mmsi": self.mmsi, "port_call_id": c.id,
                        "locode": c.locode, "target_time": target, "alert_time": now,
                        "notify": status != "no_data"})   # chưa từng có AIS: chỉ ghi bảng, không gửi
        self._forget(now)
        return out

    def _has_arrived(self, c: Call) -> bool:
        return any(loc == c.locode and (end is None or start >= c.eta - self.cfg.early_s and self._belongs(start, c))
                   for loc, start, end in self.stays.values())

    def _still_there(self, c: Call) -> bool:
        # Đổi bến quanh giờ ETD làm lần cập đang giữ bắt đầu sau ETD, nhưng vẫn thuộc lượt ghé này
        return any(loc == c.locode and end is None
                   and (start <= c.etd or self._belongs(start, c) and not (c.arrived and self._new_visit(loc, start)))
                   for loc, start, end in self.stays.values())

    def _new_visit(self, locode: str, start: float) -> bool:
        """Ngay trước đó tàu không đậu ở cảng này: là chuyến mới, port-calls có thể chưa có lượt ghé cho nó."""
        before = max((s for s in self.stays.values() if s[1] < start), key=lambda s: s[1], default=None)
        return before is None or before[0] != locode

    def _belongs(self, start: float, c: Call) -> bool:
        """Lần cập thuộc lượt ghé có ETA gần nó nhất ở cùng cảng, để phà quay vòng không bị tính nhầm chuyến."""
        same = [x for x in self.calls.values() if x.locode == c.locode and x.eta]
        return bool(same) and min(same, key=lambda x: abs(x.eta - start)).id == c.id

    def _forget(self, now: float):
        old = now - self.cfg.keep_s
        self.calls = {k: c for k, c in self.calls.items() if max(c.eta or 0, c.etd or 0) > old}
        self.stays = {k: s for k, s in self.stays.items() if s[2] is None or s[2] > old}
        self.done = {k: t for k, t in self.done.items() if t > old or int(k.split("-")[0]) in self.calls}

    def to_state(self) -> dict:
        return {"cfg": asdict(self.cfg), "calls": [astuple(c) for c in self.calls.values()], "stays": self.stays,
                "done": self.done, "last_seen": self.last_seen}

    @classmethod
    def from_state(cls, state: dict, mmsi: int, cfg: AlertConfig | None = None) -> "VesselAlerts":
        a = cls(mmsi, cfg)
        if state["cfg"] != asdict(a.cfg):
            raise ValueError("trạng thái cảnh báo được lưu với ngưỡng khác")
        a.calls = {c[0]: Call(*c) for c in state["calls"]}
        a.stays, a.done, a.last_seen = state["stays"], state["done"], state["last_seen"]
        return a
