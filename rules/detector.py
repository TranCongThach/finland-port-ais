"""Quy tắc nhận biết neo / cập / rời cho từng tàu. Python thuần, không phụ thuộc Spark.

Mỗi tàu một VesselTracker; đưa từng tin vào feed() theo thứ tự nhận, nhận lại các sự kiện mới.
Trạng thái giữ trong bộ nhớ có giới hạn (tối đa 30 phút vị trí) để sau này chuyển sang streaming.
Mọi ngưỡng trong Config là TẠM THỜI, xem docs/thiet-ke.md.
"""
from collections import deque
from dataclasses import astuple, dataclass, replace
from math import cos, hypot, radians
from statistics import median

NAV_ANCHOR = 1
NOT_STATE = {"mmsi", "ports", "cfg"}                       # truyền lại khi khôi phục, không lưu
FIXES, FIX_LISTS = {"last", "first", "stop_start", "last_slow"}, {"points", "rejected"}


@dataclass(frozen=True)
class Config:
    stop_kn: float = 0.5            # tốc độ coi là dừng
    stop_s: int = 120               # dừng liên tục bao lâu
    still_m: float = 25             # "ở yên": mọi vị trí trong cửa sổ cách tâm không quá
    still_s: int = 120              # độ dài cửa sổ "ở yên", tính theo thời gian chứ không theo số tin
    revise_s: int = 1800            # sau khi báo cập, còn đính chính trong bao lâu nếu tàu nhích sang chỗ khác
    leave_kn: float = 2.0           # tốc độ coi là rời
    leave_m: float = 150            # hoặc cách chỗ dừng quá chừng này khi tốc độ > stop_kn
    leave_s: int = 60
    anchor_s: int = 1800            # dừng bao lâu mới kết luận neo
    anchor_radius_m: float = 15     # bán kính p95; lớn hơn là neo, nhỏ hơn là buộc bờ
    area_km: float = 2.0            # khoảng cách tới khu cảng
    port_km: float = 5.0            # khi không có khu cảng nào gần: khoảng cách tới tọa độ cảng
    lost_s: int = 1800              # mất tín hiệu lâu hơn thì sự kiện kế tiếp là "không chắc"
    jump_kn: float = 60             # vị trí đòi hỏi tốc độ cao hơn là vị trí sai (nhiễu GPS)
    jump_m: float = 1000
    jump_reset_s: int = 600         # vị trí "sai" ổn định lâu chừng này thì bắt đầu lại từ đó


@dataclass(frozen=True)
class Fix:
    time: float                     # lúc tàu phát (giây epoch)
    recv: float                     # lúc nhận
    lat: float
    lon: float
    sog: float
    nav: int = 15


@dataclass(frozen=True)
class Event:
    mmsi: int
    kind: str                       # berth | anchor | leave_berth | leave_anchor
    event_time: float               # lúc việc xảy ra
    detected_time: float            # lúc nhận đủ tin để kết luận
    lat: float
    lon: float
    locode: str | None              # None: không xác định cảng
    area: str | None
    start_known: bool = True        # False: tàu đã dừng sẵn khi bắt đầu nhận dữ liệu
    uncertain: bool = False         # có khoảng mất tín hiệu ngay trước
    revises: float | None = None    # event_time của lần báo cập trước mà sự kiện này thay thế


def meters(lat1, lon1, lat2, lon2) -> float:
    x = radians(lon2 - lon1) * cos(radians((lat1 + lat2) / 2))
    return 6_371_000 * hypot(x, radians(lat2 - lat1))


class PortIndex:
    """areas: {(locode, mã khu): (lat, lon)}; ports: {locode: (lat, lon)} dùng khi khu không có tọa độ."""

    def __init__(self, areas: dict, ports: dict):
        self.areas, self.ports = areas, ports

    def find(self, lat, lon, cfg: Config) -> tuple[str | None, str | None]:
        best = min(((meters(lat, lon, *p), k) for k, p in self.areas.items()), default=None)
        if best and best[0] <= cfg.area_km * 1000:
            return best[1]
        best = min(((meters(lat, lon, *p), k) for k, p in self.ports.items()), default=None)
        if best and best[0] <= cfg.port_km * 1000:
            return best[1], None
        return None, None


def center(fixes) -> tuple[float, float]:
    return median(f.lat for f in fixes), median(f.lon for f in fixes)


class VesselTracker:
    def __init__(self, mmsi: int, ports: PortIndex, cfg: Config | None = None):
        self.mmsi, self.ports, self.cfg = mmsi, ports, cfg or Config()
        self.last: Fix | None = None
        self.rejected: list[Fix] = []
        self._reset()

    def _reset(self):
        self.state = "moving"            # moving | stopped | berth | anchor
        self.seen_moving = False         # đã thấy tàu chạy, nên biết được lúc dừng
        self.first: Fix | None = None    # tin đầu tiên kể từ khi bắt đầu theo dõi hoặc bắt đầu lại
        self.uncertain = False
        self.points: deque[Fix] = deque()  # các tin từ lúc dừng, tối đa anchor_s
        self._clear_stop()

    def _clear_stop(self):
        self.points.clear()
        self.stop_start = self.last_slow = self.leaving_since = None
        self.home = self.place = None    # tâm chỗ đậu và (locode, khu)
        self.berthed_at = self.first_berthed_at = None
        self.stay_uncertain = False      # lần cập đang giữ có mất tín hiệu ngay trước không
        self.start_known = True

    def to_state(self) -> dict:
        """Trạng thái dạng JSON được, để lưu giữa các micro-batch."""
        def dump(k, v):
            if k in FIX_LISTS:
                return [astuple(p) for p in v]
            return astuple(v) if k in FIXES and v else v
        return {k: dump(k, v) for k, v in vars(self).items() if k not in NOT_STATE}

    @classmethod
    def from_state(cls, state: dict, mmsi: int, ports: PortIndex, cfg: Config | None = None) -> "VesselTracker":
        t = cls(mmsi, ports, cfg)
        if state.keys() != t.to_state().keys():
            raise ValueError("trạng thái được lưu từ phiên bản quy tắc khác")
        for k, v in state.items():
            if k in FIX_LISTS:
                v = type(getattr(t, k))(Fix(*p) for p in v)
            elif k in FIXES and v:
                v = Fix(*v)
            elif k in ("home", "place") and v:
                v = tuple(v)
            setattr(t, k, v)
        return t

    def feed(self, f: Fix) -> list[Event]:
        if f.sog >= 102 or not self._plausible(f):
            return []
        if self.last and f.time < self.last.time:   # tin đến sai thứ tự
            return []
        lost = self.last is not None and f.time - self.last.time > self.cfg.lost_s
        self.uncertain |= lost
        if self.points and self.points[-1].time == f.time:  # cùng time: tin nhận sau thay tin trước
            self.points.pop()
        self.last = f
        if self.state == "moving":
            return self._moving(f, lost)
        if lost and meters(self.last_slow.lat, self.last_slow.lon, f.lat, f.lon) > self.cfg.jump_m:
            out = self._leave(f)         # hiện lại ở nơi khác: đã rời lúc nào đó trong khoảng mất tín hiệu
            self.seen_moving, self.first = False, None   # và không biết lúc dừng ở chỗ mới
            return out + self._moving(f, lost)
        return self._stopped(f)

    def _plausible(self, f: Fix) -> bool:
        def ok(a: Fix) -> bool:
            d = meters(a.lat, a.lon, f.lat, f.lon)
            return d <= self.cfg.jump_m or d / max(1, abs(f.time - a.time)) * 3600 / 1852 <= self.cfg.jump_kn

        if not (-90 <= f.lat <= 90 and -180 <= f.lon <= 180):
            return False
        if self.last is None or ok(self.last):
            self.rejected.clear()
            return True
        if self.rejected and not ok(self.rejected[-1]):
            self.rejected.clear()
        self.rejected.append(f)
        if f.time - self.rejected[0].time < self.cfg.jump_reset_s:
            return False
        self.rejected.clear()            # vị trí cũ mới là vị trí sai: bắt đầu lại, không suy ra cập/rời
        self.last = None
        self._reset()
        return True

    def _moving(self, f: Fix, lost: bool) -> list[Event]:
        self.first = self.first or f
        # Nhiễu tốc độ của tàu đang đậu chưa phải là chạy: cần tốc độ rời hoặc đã đi xa
        if f.sog >= self.cfg.leave_kn or meters(self.first.lat, self.first.lon, f.lat, f.lon) > self.cfg.leave_m:
            self.seen_moving = self.seen_moving or not lost
        if f.sog > self.cfg.stop_kn:
            self.points.clear()
            return []
        if self.points and (lost or meters(self.points[-1].lat, self.points[-1].lon, f.lat, f.lon) > self.cfg.leave_m):
            self.points.clear()          # hai tin chậm nhưng cách xa nhau không phải một lần dừng
        self.points.append(f)
        if f.time - self.points[0].time < self.cfg.stop_s:
            return []
        self.state = "stopped"
        self.stop_start, self.last_slow = self.points[0], f
        self.start_known = self.seen_moving
        return self._classify(f)

    def _stopped(self, f: Fix) -> list[Event]:
        c = self.cfg
        home = self.home or (self.last_slow.lat, self.last_slow.lon)
        far = meters(*home, f.lat, f.lon) > c.leave_m
        if f.sog <= c.stop_kn:
            self.last_slow, self.leaving_since = f, None
        elif f.sog >= c.leave_kn or far:
            self.leaving_since = self.leaving_since or f.time
            if f.time - self.leaving_since >= c.leave_s:
                return self._leave(f)
        else:
            self.leaving_since = None    # điều kiện rời phải kéo dài liên tục
        self.points.append(f)
        while self.points[0].time < f.time - c.anchor_s:
            self.points.popleft()
        if self.state == "stopped":
            return self._classify(f)
        return self._revise(f) if self.state == "berth" else []

    def _window(self, f: Fix) -> tuple[tuple[float, float], bool]:
        """Tâm của cửa sổ vị trí gần nhất, và tàu có ở yên trong cả cửa sổ không.

        Cửa sổ là đoạn ngắn nhất dài ít nhất still_s: tàu phát 10 giây/tin thì gồm nhiều tin,
        tàu buộc bờ phát 3 phút/tin thì hai tin là đủ.
        """
        window = []
        for p in reversed(self.points):
            window.append(p)
            if f.time - p.time >= self.cfg.still_s:
                break
        mid = center(window)
        return mid, (f.time - window[-1].time >= self.cfg.still_s
                     and all(meters(*mid, p.lat, p.lon) <= self.cfg.still_m for p in window))

    def _still_since(self, f: Fix, mid) -> Fix:
        """Tin đầu tiên kể từ khi tàu ở yên quanh mid cho tới f. Chỉ xét vị trí, giống _window."""
        first = f
        for p in reversed(self.points):
            if meters(*mid, p.lat, p.lon) > self.cfg.still_m:
                break
            first = p
        return first

    def _revise(self, f: Fix) -> list[Event]:
        """Tàu dừng tạm rồi mới nhích vào chỗ cuối: báo lại lần cập với thời điểm mới."""
        if not self.start_known or f.time - self.first_berthed_at > self.cfg.revise_s:
            return []
        mid, still = self._window(f)
        if not still or meters(*mid, *self.home) <= self.cfg.still_m:
            return []
        old = self.berthed_at
        self.uncertain |= self.stay_uncertain
        return [replace(self._settle("berth", self._still_since(f, mid), f, mid, self.ports.find(*mid, self.cfg)),
                        revises=old)]

    def _classify(self, f: Fix) -> list[Event]:
        c = self.cfg
        mid, still = self._window(f)
        place = self.ports.find(*mid, c)
        if still and place[0] and f.nav != NAV_ANCHOR:
            return [self._settle("berth", self._still_since(f, mid), f, mid, place)]
        if f.time - self.stop_start.time < c.anchor_s:
            return []
        mid = center(self.points)
        spread = sorted(meters(*mid, p.lat, p.lon) for p in self.points)
        if f.nav == NAV_ANCHOR or spread[int(.95 * (len(spread) - 1))] > c.anchor_radius_m:
            return [self._settle("anchor", self.stop_start, f, mid, place)]
        return [self._settle("berth", self.stop_start, f, mid, place)] if still else []

    def _settle(self, kind, first: Fix, now: Fix, mid, place) -> Event:
        self.state, self.home, self.place = kind, mid, place
        self.berthed_at, self.stay_uncertain = first.time, self.uncertain
        self.first_berthed_at = self.first_berthed_at or first.time
        return self._event(kind, first, now, self.start_known)

    def _leave(self, f: Fix) -> list[Event]:
        out = [] if self.state == "stopped" else [self._event("leave_" + self.state, self.last_slow, f, True)]
        self.state, self.seen_moving = "moving", True
        self._clear_stop()
        return out

    def _event(self, kind, at: Fix, now: Fix, start_known) -> Event:
        e = Event(self.mmsi, kind, at.time, now.recv, *self.home, *self.place, start_known, self.uncertain)
        self.uncertain = False
        return e
