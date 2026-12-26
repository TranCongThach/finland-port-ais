"""Phát lại các lần thu đúng thứ tự đã nhận, và chạy thử toàn bộ xử lý như khi chạy trực tiếp. Chỉ đọc data/.

    .venv/bin/python -m rules.replay data/<lần_thu> [data/<lần_thu> ...]

AIS và port-calls được trộn theo giờ nhận. Phát dồn một luồng trước thì watermark và giờ hẹn sẽ khác lúc thật.
"""
import argparse
import heapq
import json
import time
from collections import Counter, defaultdict
from datetime import UTC, datetime
from pathlib import Path

from rules.alerts import VesselAlerts, parse_call
from rules.detector import Fix, PortIndex
from rules.evaluate import load_gz, load_ports
from rules.stream import VesselStream
from survey.report import call_mmsi, read_ais

WATERMARK_S = 120                   # tạm thời
FUTURE_S = 60                       # tin có time vượt giờ nhận quá chừng này là đồng hồ sai


def ais_messages(runs: list[Path]):
    """(giờ nhận, loại, mmsi, nội dung); phần chồng nhau lấy theo lần thu trước."""
    cut = 0.0
    for run in runs:
        last = cut
        for recv, mmsi, kind, body in read_ais(run):
            if recv is not None and recv.timestamp() > cut:
                last = recv.timestamp()
                yield last, kind, mmsi, body
        cut = last


def port_call_messages(runs: list[Path]):
    """Mỗi lượt ghé khi xuất hiện hoặc thay đổi so với lần tải trước."""
    known = {}
    files = {p.name: p for run in runs for p in (run / "port_calls").glob("*.json.gz")}
    for name in sorted(files):
        at = datetime.strptime(name[:16], "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC).timestamp()
        for c in load_gz(files[name])["portCalls"]:
            if known.get(c["portCallId"]) != c:
                known[c["portCallId"]] = c
                yield at, "port_call", None, c


def merged(runs: list[Path], speed: float | None = None):
    """Trộn hai nguồn theo giờ nhận. speed: 1 là đúng tốc độ thật, 60 là nhanh gấp 60, None là nhanh nhất có thể."""
    start = clock = None
    for m in heapq.merge(ais_messages(runs), port_call_messages(runs), key=lambda m: m[0]):
        if speed:
            start, clock = (m[0], time.monotonic()) if start is None else (start, clock)
            time.sleep(max(0, (m[0] - start) / speed - (time.monotonic() - clock)))
        yield m


class Pipeline:
    """Mô phỏng một job streaming: gom theo tàu từng micro-batch, đẩy watermark, rồi xét giờ hẹn."""

    def __init__(self, ports: PortIndex, reference: dict):
        self.ports, self.reference = ports, reference
        self.live, self.seen = {}, set()
        self.streams, self.alerts = {}, {}
        self.watermark = 0.0
        self.unresolved = set()             # lượt ghé không tìm ra MMSI
        self.owner = {}                     # portCallId -> MMSI đang giữ lượt ghé
        self.by_imo = defaultdict(dict)     # IMO -> {portCallId: bản mới nhất}, để gắn lại khi biết MMSI đúng
        self.invalid = 0

    def batch(self, messages) -> tuple[list[dict], list[dict]]:
        fixes, calls, recheck, newest = defaultdict(list), [], {}, self.watermark + WATERMARK_S
        for i, (recv, kind, mmsi, body) in enumerate(messages):
            if kind == "location":
                if body["time"] > recv + FUTURE_S:
                    self.invalid += 1
                    continue
                self.seen.add(mmsi)
                newest = max(newest, body["time"])
                fixes[mmsi].append((i, Fix(body["time"], recv, body["lat"], body["lon"], body["sog"], body["navStat"])))
            elif kind == "metadata" and body.get("imo"):
                if self.live.get(body["imo"]) != mmsi:
                    self.live[body["imo"]] = mmsi
                    recheck[body["imo"]] = recv
            elif kind == "port_call":
                calls.append((recv, body))
                if body.get("imoLloyds"):
                    self.by_imo[body["imoLloyds"]][body["portCallId"]] = body
        events = []
        for mmsi, batch in fixes.items():
            if mmsi not in self.streams:
                self.streams[mmsi] = VesselStream(mmsi, self.ports)
            out = self.streams[mmsi].process(batch)
            a = self._alerts(mmsi)
            a.on_fix(max(f.time for _, f in batch))
            for e in out:
                a.on_event(e)
            a.sync(self.streams[mmsi].stay_id)
            events += out
        # Lấy sau khi đọc hết batch, để không gắn lại một bản cũ hơn
        calls += [(recv, c) for imo, recv in recheck.items() for c in self.by_imo[imo].values()]
        for recv, c in calls:
            self._assign(c, recv)
        self.watermark = newest - WATERMARK_S
        fired = [x for a in self.alerts.values() if a.calls for x in a.fire(self.watermark)]
        return events, fired

    def _assign(self, c: dict, now: float):
        call_id, mmsi = c["portCallId"], call_mmsi(c, self.live, self.reference, self.seen)
        old = self.owner.get(call_id)
        if old and old != mmsi:              # trước đó gắn vào MMSI cũ của cùng con tàu
            self.alerts[old].calls.pop(call_id, None)
        if mmsi:
            self.owner[call_id] = mmsi
            self.unresolved.discard(call_id)
            self._alerts(mmsi).on_call(parse_call(c), now)
        else:
            self.unresolved.add(call_id)

    def _alerts(self, mmsi: int) -> VesselAlerts:
        if mmsi not in self.alerts:
            self.alerts[mmsi] = VesselAlerts(mmsi)
        return self.alerts[mmsi]


def simulate(runs: list[Path], batch_s: float = 10) -> tuple[list[dict], list[dict], Pipeline]:
    reference = {v["imo"]: v["mmsi"] for v in load_gz(runs[0] / "reference" / "vessels.json.gz") if v.get("imo")}
    p, events, alerts, buf, until = Pipeline(load_ports(runs[0]), reference), [], [], [], None
    for m in merged(runs):
        until = until or m[0] + batch_s
        if m[0] >= until:
            e, a = p.batch(buf)
            events, alerts, buf = events + e, alerts + a, []
            until += batch_s * ((m[0] - until) // batch_s + 1)
        buf.append(m)
    e, a = p.batch(buf)
    return events + e, alerts + a, p


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("runs", type=Path, nargs="+")
    ap.add_argument("--json", action="store_true", help="in từng sự kiện và cảnh báo, mỗi dòng một JSON")
    a = ap.parse_args()
    events, alerts, p = simulate(a.runs)
    if a.json:
        for x in events + alerts:
            print(json.dumps(x, ensure_ascii=False))
        return
    print(f"{len(events)} bản ghi sự kiện, {len({e['event_id'] for e in events})} sự kiện: "
          f"{dict(Counter(e['kind'] for e in events if not e['revision']))}")
    print(f"{len(alerts)} cảnh báo: {dict(Counter((x['kind'], x['status']) for x in alerts))}")
    print(f"Tin trễ qua batch: {sum(s.late for s in p.streams.values())}; tin sai giờ: {p.invalid}; "
          f"lượt ghé không rõ tàu: {len(p.unresolved)}")


if __name__ == "__main__":
    main()
