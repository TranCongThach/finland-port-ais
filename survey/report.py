"""Báo cáo chất lượng một lần thu: số tin, số tàu, tin trễ, trùng, sai thứ tự, khớp MMSI.

    uv run python -m survey.report data/<lần_thu>

Định nghĩa (chỉ tính tin location, vì time của nó là giây):
  độ trễ       = recv_ts - time
  trùng        = cùng MMSI và nội dung giống hệt một tin đã nhận
  cùng khóa    = cùng (MMSI, time) nhưng nội dung khác
  sai thứ tự   = time nhỏ hơn time lớn nhất đã nhận của cùng tàu
"""
import argparse
import gzip
import json
import sys
import zlib
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path

LATE_S = (5, 60, 600)


def read_ais(run_dir: Path):
    """Sinh (recv_ts, mmsi, loại, dict). Đọc được cả file bị cắt dở."""
    for path in sorted((run_dir / "ais").glob("*.ndjson.gz")):
        try:
            with gzip.open(path, "rt", encoding="utf-8") as f:
                for line in f:
                    try:
                        r = json.loads(line)
                        parts, body = r["topic"].split("/"), json.loads(r["payload"])
                    except ValueError:
                        yield None, None, "bad_json", {}
                        continue
                    mmsi = int(parts[1]) if len(parts) == 3 else None
                    yield datetime.fromisoformat(r["recv_ts"]), mmsi, parts[-1], body
        except (EOFError, zlib.error, gzip.BadGzipFile):
            print(f"Cảnh báo: {path.name} bị cắt dở, dùng phần đọc được.", file=sys.stderr)


def latest_port_calls(run_dir: Path) -> dict:
    """Bản mới nhất của mỗi portCallId qua mọi lần tải."""
    calls = {}
    for path in sorted((run_dir / "port_calls").glob("*.json.gz")):
        for c in json.loads(gzip.decompress(path.read_bytes()))["portCalls"]:
            calls[c["portCallId"]] = c
    return calls


def call_mmsi(call: dict, live: dict, reference: dict, ships) -> int:
    """MMSI của tàu trong một lượt ghé, 0 nếu không rõ. live/reference: {IMO: MMSI}.

    Ưu tiên IMO vì MMSI trong port-calls có khi là số cũ (tàu đã đổi cờ).
    """
    imo = call.get("imoLloyds") or -1
    options = [m for m in (live.get(imo, 0), call.get("mmsi") or 0, reference.get(imo, 0)) if m > 0]
    return next((m for m in options if m in ships), options[0] if options else 0)


def ts(s):
    return datetime.fromisoformat(s) if s else None


def quantile(v, q):
    return v[min(len(v) - 1, int(len(v) * q))] if v else None


def analyse(run_dir: Path) -> dict:
    meta = json.loads((run_dir / "run.json").read_text(encoding="utf-8"))
    start = ts(meta["started_at"])
    end = min(ts(meta["ends_at"]), datetime.now(UTC))
    kinds, hourly, hourly_ships = Counter(), Counter(), defaultdict(set)
    ships, imo_to_mmsi = set(), {}
    lags, late = [], Counter()
    seen, keys, newest = set(), set(), {}
    dup = same_key = disorder = 0
    back = []
    for recv, mmsi, kind, m in read_ais(run_dir):
        kinds[kind] += 1
        if kind == "metadata" and m.get("imo"):
            imo_to_mmsi[m["imo"]] = mmsi
        if kind != "location":
            continue
        ships.add(mmsi)
        hour = recv.strftime("%Y-%m-%d %H:00")
        hourly[hour] += 1
        hourly_ships[hour].add(mmsi)
        t = m["time"]
        lag = recv.timestamp() - t
        lags.append(lag)
        for limit in LATE_S:
            late[limit] += lag > limit
        body = hash((mmsi, json.dumps(m, sort_keys=True)))
        if body in seen:
            dup += 1
            continue
        seen.add(body)
        same_key += (mmsi, t) in keys
        keys.add((mmsi, t))
        if t < newest.get(mmsi, 0):
            disorder += 1
            back.append(newest[mmsi] - t)
        else:
            newest[mmsi] = t
    lags.sort()

    reference = {}
    ref = run_dir / "reference" / "vessels.json.gz"
    if ref.exists():
        for v in json.loads(gzip.decompress(ref.read_bytes())):
            if v.get("imo"):
                reference[v["imo"]] = v["mmsi"]

    calls = latest_port_calls(run_dir)
    pc_mmsi, in_port, in_port_no_id = set(), set(), 0
    moves = {"ata": 0, "atd": 0}
    move_mmsi, moves_matched = {"ata": set(), "atd": set()}, {"ata": 0, "atd": 0}
    by_imo = 0
    for c in calls.values():
        mmsi = call_mmsi(c, imo_to_mmsi, reference, ships)
        by_imo += mmsi > 0 and mmsi != c.get("mmsi")
        if mmsi > 0:
            pc_mmsi.add(mmsi)
        areas = c.get("portAreaDetails") or []
        atas = [ts(x.get("ata")) for x in areas if x.get("ata")]
        # Đang nằm cảng: đã có ATA trong 7 ngày trước lúc kết thúc và còn khu cảng chưa có ATD
        if any(end - timedelta(days=7) <= a <= end for a in atas) and any(
                x.get("ata") and not x.get("atd") for x in areas):
            if mmsi > 0:
                in_port.add(mmsi)
            else:
                in_port_no_id += 1
        for k in moves:
            for x in areas:
                if x.get(k) and start <= ts(x[k]) <= end:
                    moves[k] += 1
                    moves_matched[k] += mmsi in ships
                    move_mmsi[k].add(mmsi)

    gaps_file = run_dir / "gaps.ndjson"
    gaps = [json.loads(x) for x in gaps_file.read_text(encoding="utf-8").splitlines()] if gaps_file.exists() else []
    gap_s = sum(g["seconds"] for g in gaps)
    hb = run_dir / "heartbeat.json"
    tail = (end - ts(json.loads(hb.read_text())["last_alive"])).total_seconds() if hb.exists() else 0
    if tail > 90:  # tiến trình chết mà chưa thu tiếp
        gaps.append({"seconds": round(tail, 1), "reason": "tiến trình đã dừng, chưa thu tiếp"})
        gap_s += tail
    n = kinds["location"]
    return {
        "run": run_dir.name, "minutes": round((end - start).total_seconds() / 60, 1),
        "gaps": gaps, "gap_seconds": round(gap_s, 1), "kinds": dict(kinds), "locations": n,
        "ships": len(ships), "lag_p50_p99_max": [round(quantile(lags, q), 1) for q in (.5, .99, 1)] if lags else [],
        "negative_lag": sum(x < 0 for x in lags), "late": {k: late[k] for k in LATE_S},
        "duplicates": dup, "same_key_different_body": same_key, "out_of_order": disorder,
        "out_of_order_max_s": max(back, default=0),
        "port_call_files": len(list((run_dir / "port_calls").glob("*.json.gz"))),
        "port_calls": len(calls), "port_call_ids_via_imo": by_imo, "port_call_ships": len(pc_mmsi),
        "matched": len(pc_mmsi & ships), "in_port": len(in_port), "in_port_matched": len(in_port & ships),
        "in_port_without_id": in_port_no_id, "moves": moves, "moves_matched": moves_matched,
        "hourly": [(h, hourly[h], len(hourly_ships[h])) for h in sorted(hourly)],
    }


def pct(a, b):
    return f"{a} ({100 * a / b:.2f}%)" if b else str(a)


def show(r: dict) -> str:
    n = r["locations"]
    out = [
        f"Lần thu {r['run']}: {r['minutes']} phút, mất dữ liệu {len(r['gaps'])} lần / {r['gap_seconds']} giây",
        *(f"  - {g['seconds']}s: {g['reason']}" for g in r["gaps"]),
        "", "AIS",
        f"  Tin: {n} location, {r['kinds'].get('metadata', 0)} metadata, "
        f"{r['kinds'].get('status', 0)} status, {r['kinds'].get('bad_json', 0)} hỏng",
        f"  Số tàu (MMSI) có vị trí: {r['ships']}",
        f"  Độ trễ p50/p99/lớn nhất (giây): {r['lag_p50_p99_max']}; âm: {r['negative_lag']}",
        "  Tin trễ: " + ", ".join(f">{k}s: {pct(v, n)}" for k, v in r["late"].items()),
        f"  Tin trùng y hệt: {pct(r['duplicates'], n)}",
        f"  Cùng (MMSI, time) khác nội dung: {pct(r['same_key_different_body'], n)}",
        f"  Tin sai thứ tự: {pct(r['out_of_order'], n)}, lùi nhiều nhất {r['out_of_order_max_s']}s",
        "", "Port-calls",
        f"  {r['port_calls']} lượt ghé từ {r['port_call_files']} lần tải; "
        f"{r['port_call_ids_via_imo']} lượt thiếu hoặc sai MMSI được tìm ra qua IMO",
        f"  Tàu khớp MMSI với AIS: {pct(r['matched'], r['port_call_ships'])} trong {r['port_call_ships']} tàu",
        f"  Tàu đang nằm cảng: {pct(r['in_port_matched'], r['in_port'])} khớp trong {r['in_port']} tàu "
        f"(thêm {r['in_port_without_id']} lượt không xác định được MMSI)",
        f"  ATA trong lúc thu: {r['moves']['ata']}, có AIS: {r['moves_matched']['ata']}; "
        f"ATD: {r['moves']['atd']}, có AIS: {r['moves_matched']['atd']}",
        "", "Theo giờ nhận (UTC): giờ, số tin location, số tàu",
        *(f"  {h}  {c:>7}  {s:>5}" for h, c, s in r["hourly"]),
    ]
    return "\n".join(out)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("run_dir", type=Path)
    run_dir = ap.parse_args().run_dir
    r = analyse(run_dir)
    (run_dir / "report.json").write_text(json.dumps(r, ensure_ascii=False, indent=2), encoding="utf-8")
    print(show(r))


if __name__ == "__main__":
    main()
