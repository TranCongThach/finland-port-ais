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

from rules.detector import PortIndex
from rules.evaluate import load_gz, load_ports
from rules.job import CallRouter, VesselJob
from survey.report import read_ais

WATERMARK_S = 120                   # tạm thời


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
        yield from changed_calls(files[name], known)


def changed_calls(path: Path, known: dict):
    """Lượt ghé trong một lần tải khác với bản đang nhớ trong known; cập nhật luôn known."""
    at = datetime.strptime(path.name[:16], "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC).timestamp()
    for c in load_gz(path)["portCalls"]:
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
    """Mô phỏng job streaming: gom theo tàu từng micro-batch, đẩy watermark, rồi xét giờ hẹn."""

    def __init__(self, ports: PortIndex, reference: dict):
        self.ports, self.router, self.jobs, self.watermark = ports, CallRouter(reference), {}, 0.0
        self.dropped = 0                    # tin trễ hơn watermark, Spark cũng bỏ các tin này

    def batch(self, messages) -> tuple[list[dict], list[dict]]:
        by_ship, newest = defaultdict(list), self.watermark + WATERMARK_S
        for m in messages:
            for x in self.router.route(*m):
                if x["t"] <= self.watermark:
                    self.dropped += 1
                    continue
                by_ship[x["mmsi"]].append((len(by_ship[x["mmsi"]]), x))
                newest = max(newest, x["t"])
        events = []
        for mmsi, batch in by_ship.items():
            if mmsi not in self.jobs:
                self.jobs[mmsi] = VesselJob(mmsi, self.ports)
            events += self.jobs[mmsi].process(batch)
        self.watermark = newest - WATERMARK_S
        alerts = [x for j in self.jobs.values() for x in j.fire(self.watermark)]
        self.jobs = {k: j for k, j in self.jobs.items() if not j.expired(self.watermark)}
        return events, alerts


def load_reference(run: Path) -> dict:
    """{IMO: MMSI} theo danh sách tàu tải lúc bắt đầu thu."""
    return {v["imo"]: v["mmsi"] for v in load_gz(run / "reference" / "vessels.json.gz") if v.get("imo")}


def simulate(runs: list[Path], batch_s: float = 10) -> tuple[list[dict], list[dict], Pipeline]:
    p, events, alerts, buf, until = Pipeline(load_ports(runs[0]), load_reference(runs[0])), [], [], [], None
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
    print(f"Tin trễ qua batch: {sum(j.stream.late for j in p.jobs.values())}; trễ hơn watermark: {p.dropped}; "
          f"tin hỏng: {p.router.invalid}; "
          f"lượt ghé không rõ tàu: {len(p.router.unresolved)}")


if __name__ == "__main__":
    main()
