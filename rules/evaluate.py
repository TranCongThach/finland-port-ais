"""Chạy trọn bộ quy tắc trên dữ liệu đã thu và so với ATA/ATD. Chỉ đọc, chỉ in ra màn hình.

    .venv/bin/python -m rules.evaluate <file port-calls .json.gz> data/<lần_thu> [data/<lần_thu> ...]

Các lần thu xếp theo thời gian; phần chồng nhau lấy theo lần thu trước.
Ghép một-một giữa sự kiện và mốc của cùng tàu, cùng loại, lệch không quá ±60 phút: ưu tiên ghép được
nhiều cặp nhất, sau đó tổng độ lệch nhỏ nhất. Không chọn lần dừng gần mốc nhất.

"Thừa" là mọi sự kiện biết lúc bắt đầu mà không ghép được với mốc nào, kể cả neo và "không xác định cảng".
Tập tàu theo dõi lấy từ bản port-calls tải SAU lần thu; khi chạy thật chỉ biết port-calls ở thời điểm đó.
"""
import argparse
import gzip
import json
from collections import Counter, defaultdict
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from statistics import median

from rules.detector import Config, Event, Fix, PortIndex, VesselTracker
from rules.job import valid_location
from survey.report import call_mmsi, read_ais, ts

MATCH_S = 3600                      # tạm thời
EDGE_S = 300                        # mốc cách lúc kết thúc thu ít hơn chừng này thì không kịp thấy
NOT_COVERED, TOO_LATE = "ngoài khoảng có thu", "sát lúc kết thúc thu"
ANCHOR_PORT = "FIANK"               # "cảng" này trong port-calls là khu neo
SHIP_TYPES = range(60, 90)          # khách, hàng, dầu


@dataclass(frozen=True)
class Mark:
    mmsi: int
    kind: str                       # berth | anchor | leave_berth | leave_anchor
    time: float
    locode: str
    name: str


def load_gz(path: Path):
    return json.loads(gzip.decompress(path.read_bytes()))


def load_fixes(runs: list[Path]):
    """Trả về ({mmsi: [Fix]}, {mmsi: metadata mới nhất}, các khoảng có thu)."""
    fixes, meta, cut, spans = defaultdict(list), {}, None, []
    for run in runs:
        first, last = None, cut
        for recv, mmsi, kind, m in read_ais(run):
            if recv is None:
                continue
            first = first or recv
            if cut and recv <= cut:
                continue
            last = recv
            if kind == "location" and valid_location(m, recv.timestamp()):
                fixes[mmsi].append(Fix(m["time"], recv.timestamp(), m["lat"], m["lon"], m["sog"], m.get("navStat", 15)))
            elif kind == "metadata":
                meta[mmsi] = m
        cut = last
        spans.append((first.timestamp(), last.timestamp()) if first else (0, 0))
    return fixes, meta, load_coverage(runs, spans)


def load_ports(run: Path) -> PortIndex:
    return load_ports_file(run / "reference" / "ports.json.gz")


def load_ports_file(path: Path) -> PortIndex:
    ref = load_gz(path)

    def points(name, key):
        return {key(f): tuple(reversed(f["geometry"]["coordinates"]))
                for f in ref[name]["features"] if f.get("geometry") and f["locode"].startswith("FI")}
    return PortIndex(points("portAreas", lambda f: (f["locode"], f["portAreaCode"])),
                     points("ssnLocations", lambda f: f["locode"]))


def load_marks(calls: list[dict], live: dict, reference: dict, seen) -> tuple[list[Mark], set]:
    marks, ships = set(), set()
    for c in calls:
        mmsi = call_mmsi(c, live, reference, seen)
        if mmsi > 0:
            ships.add(mmsi)
        base = "anchor" if c["portToVisit"] == ANCHOR_PORT else "berth"
        for x in c.get("portAreaDetails") or []:
            for field, kind in (("ata", base), ("atd", "leave_" + base)):
                if x.get(field):
                    marks.add(Mark(mmsi, kind, ts(x[field]).timestamp(), c["portToVisit"], c["vesselName"]))
    return sorted(marks, key=lambda m: m.time), ships


def match(events: list[Event], marks: list[Mark], limit=MATCH_S) -> list[tuple[Event, Mark]]:
    """Ghép một-một trong từng nhóm (tàu, loại)."""
    groups = defaultdict(lambda: ([], []))
    for e in events:
        groups[e.mmsi, e.kind][0].append(e)
    for m in marks:
        groups[m.mmsi, m.kind][1].append(m)
    pairs = []
    for es, ms in groups.values():
        es.sort(key=lambda e: e.event_time)
        ms.sort(key=lambda m: m.time)

        @cache
        def best(i, j, es=es, ms=ms):   # (số cặp, -tổng lệch, các cặp)
            if i == len(es) or j == len(ms):
                return 0, 0.0, ()
            options = [best(i + 1, j), best(i, j + 1)]
            d = abs(es[i].event_time - ms[j].time)
            if d <= limit:
                n, cost, rest = best(i + 1, j + 1)
                options.append((n + 1, cost - d, ((i, j), *rest)))
            return max(options, key=lambda o: o[:2])
        pairs += [(es[i], ms[j]) for i, j in best(0, 0)[2]]
    return pairs


def detect(fixes: dict, ports: PortIndex, ships, cfg: Config) -> list[Event]:
    out = []
    for mmsi in ships:
        tracker = VesselTracker(mmsi, ports, cfg)
        for f in fixes.get(mmsi, ()):
            for e in tracker.feed(f):
                if e.revises is not None:   # đính chính thay cho lần báo cập ngay trước của tàu này
                    out.pop()
                out.append(e)
    return sorted(out, key=lambda e: e.event_time)


def load_coverage(runs: list[Path], first_last: list[tuple[float, float]]) -> list[tuple[float, float]]:
    """Các khoảng thật sự có thu, đã trừ phần mất kết nối trong gaps.ndjson."""
    out = []
    for run, (a, b) in zip(runs, first_last, strict=True):
        gaps = run / "gaps.ndjson"
        for line in gaps.read_text(encoding="utf-8").splitlines() if gaps.exists() else ():
            g = json.loads(line)
            out.append((a, ts(g["start"]).timestamp()))
            a = ts(g["end"]).timestamp()
        out.append((a, b))
    merged = []
    for a, b in sorted(x for x in out if x[0] < x[1]):
        if merged and a <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(b, merged[-1][1]))
        else:
            merged.append((a, b))
    return merged


def why_unobservable(m: Mark, fixes: dict, coverage: list, cfg: Config) -> str | None:
    """Lý do dữ liệu không thể cho thấy mốc này (không phụ thuộc kết quả của quy tắc)."""
    part = next(((a, b) for a, b in coverage if a <= m.time <= b), None)
    if part is None:
        return NOT_COVERED
    track = [f for f in fixes.get(m.mmsi, ()) if part[0] - 60 <= f.time <= part[1]]
    if not track:
        return "tàu không có tin AIS"
    if not m.kind.startswith("leave"):
        before = [f for f in track if f.time < m.time - 60]
        if all(f.sog <= cfg.stop_kn for f in before) and track[0].time - part[0] < 600:
            return "tàu đã dừng sẵn khi bắt đầu thu"
    if part[1] - m.time < (cfg.anchor_s if m.kind == "anchor" else 0) + EDGE_S:
        return TOO_LATE
    return None


def evaluate(runs: list[Path], calls_file: Path, cfg: Config | None = None, data=None) -> dict:
    cfg = cfg or Config()
    fixes, meta, coverage = data or load_fixes(runs)
    start, end = coverage[0][0], coverage[-1][1]
    live = {m["imo"]: s for s, m in meta.items() if m.get("imo")}
    reference = {v["imo"]: v["mmsi"] for v in load_gz(runs[0] / "reference" / "vessels.json.gz") if v.get("imo")}
    marks, called = load_marks(load_gz(calls_file)["portCalls"], live, reference, fixes)
    typed = {s for s, m in meta.items() if m.get("imo") and (m.get("type") or 0) in SHIP_TYPES}
    watched = (typed | called) & fixes.keys()
    events = detect(fixes, load_ports(runs[0]), watched, cfg)

    known = [e for e in events if e.start_known]
    inside = [m for m in marks if start <= m.time <= end]
    # Loại trước khi ghép, chỉ dựa vào dữ liệu, để kết quả của quy tắc không ảnh hưởng tới mẫu số
    excluded = {m: r for m in inside if (r := why_unobservable(m, fixes, coverage, cfg))}
    # Mốc ngay ngoài rìa vẫn được ghép để sự kiện sát rìa không bị tính là báo nhầm
    pairs = match(known, [m for m in marks
                          if start - MATCH_S <= m.time <= end + MATCH_S and m not in excluded])
    hit_event, hit_mark = {e: m for e, m in pairs}, {m: e for e, m in pairs}
    # Sự kiện đúng nhưng mốc bị loại vì sát rìa thì không phải thừa
    edge = [m for m, why in excluded.items() if why in (NOT_COVERED, TOO_LATE)]
    neutral = {e for e, _ in match([e for e in known if e not in hit_event], edge)}
    return {
        "watched": len(watched), "called": called, "events": events,
        "hits": [(e, m) for e, m in pairs if start <= m.time <= end],
        "missed": [m for m in inside if m not in hit_mark and m not in excluded], "excluded": excluded,
        "extra": [e for e in known if e not in hit_event and e not in neutral],
        "names": {s: m.get("name") for s, m in meta.items()},
    }


def show(r: dict) -> str:
    from datetime import UTC, datetime

    def hm(t):
        return datetime.fromtimestamp(t, UTC).strftime("%d/%m %H:%M")
    out = [f"Theo dõi {r['watched']} tàu, {len(r['events'])} sự kiện: "
           + ", ".join(f"{k} {n}" for k, n in Counter(e.kind for e in r["events"]).most_common())]
    for kind in ("berth", "leave_berth", "anchor", "leave_anchor"):
        hits = [(e, m) for e, m in r["hits"] if m.kind == kind]
        d = [(e.event_time - m.time) / 60 for e, m in hits]
        wait = [(e.detected_time - e.event_time) / 60 for e, _ in hits]
        missed = [m for m in r["missed"] if m.kind == kind]
        extra = [e for e in r["extra"] if e.kind == kind]
        out.append(f"\n{kind}: đúng {len(hits)}, bỏ sót {len(missed)}, "
                   f"loại {sum(m.kind == kind for m in r['excluded'])}"
                   + f", thừa {len(extra)}")
        for label, group in (("có cảng", [e for e in extra if e.locode]),
                             ("không xác định cảng", [e for e in extra if not e.locode])):
            n = sum(e.mmsi in r["called"] for e in group)
            out.append(f"  thừa, {label}: {len(group)} (tàu có trong port-calls {n}, tàu khác {len(group) - n})")
        if d:
            out.append(f"  lệch trung vị {median(d):+.1f} phút; ≤5: {sum(abs(x) <= 5 for x in d)}, "
                       f"≤10: {sum(abs(x) <= 10 for x in d)}; phát hiện sau trung vị {median(wait):.1f}, "
                       f"lâu nhất {max(wait):.1f} phút; đúng cảng "
                       f"{sum(e.locode == m.locode for e, m in hits)}/{len(hits)}")
        out += [f"    {(e.event_time - m.time) / 60:+6.1f}  {m.name} {m.locode} {hm(m.time)}"
                f" → {e.locode or 'không xác định cảng'}/{e.area or '-'}" for e, m in hits]
        out += [f"    SÓT  {m.name} {m.locode} {hm(m.time)}" for m in missed]
        out += [f"    THỪA {r['names'].get(e.mmsi)} {e.locode or 'không xác định cảng'}/{e.area or '-'}"
                f" {hm(e.event_time)}{' (có port-calls)' if e.mmsi in r['called'] else ''}" for e in extra]
    out += ["\nMốc bị loại:"] + [f"    {m.kind} {m.name} {hm(m.time)}: {why}" for m, why in r["excluded"].items()]
    return "\n".join(out)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("port_calls", type=Path)
    ap.add_argument("runs", type=Path, nargs="+")
    a = ap.parse_args()
    print(show(evaluate(a.runs, a.port_calls)))


if __name__ == "__main__":
    main()
