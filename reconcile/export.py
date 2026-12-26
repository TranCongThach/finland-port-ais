"""So sự kiện với ATA/ATD rồi ghi kết quả theo ngày UTC để dbt đọc. Chỉ đọc data/.

    .venv/bin/python -m reconcile.export [--days 3]

Mỗi đêm tính lại vài ngày gần nhất vì ATA/ATD hay được nhập muộn. Phần ghép một-một dùng nguyên rules.evaluate.
Ghi work/reconcile/outcomes/<ngày>.ndjson, mỗi dòng một mốc hoặc một sự kiện thừa. File của ngày cũ hơn được giữ.
"""
import argparse
import json
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path

from rules.evaluate import evaluate
from survey.collect import ROOT, save

OUT = ROOT / "work" / "reconcile" / "outcomes"


def day(t: float) -> str:
    return datetime.fromtimestamp(t, UTC).strftime("%Y-%m-%d")


def pick_runs(data: Path, since: datetime) -> list[Path]:
    """Các lần thu có phần nằm sau since, theo thứ tự thời gian."""
    out = []
    for p in sorted(data.glob("*/run.json")):
        meta = json.loads(p.read_text(encoding="utf-8"))
        if datetime.fromisoformat(meta["ends_at"]) <= since or not any((p.parent / "ais").glob("*.gz")):
            continue
        # rules.evaluate lấy danh sách tàu và cảng từ lần thu đầu tiên
        if not out and not all((p.parent / "reference" / f"{n}.json.gz").exists() for n in ("ports", "vessels")):
            print(f"Bỏ qua {p.parent.name}: thiếu danh sách tàu hoặc cảng")
            continue
        out.append(p.parent)
    return out


def rows(result: dict) -> list[dict]:
    """Kết quả của rules.evaluate thành các dòng phẳng; day là ngày của mốc, hoặc của sự kiện nếu là sự kiện thừa."""
    def row(outcome, event=None, mark=None, reason=None):
        x = mark or event
        at = mark.time if mark else event.event_time
        return {
            "outcome_id": f"{x.mmsi}-{x.kind}-{outcome}-{int(at)}-{f'{mark.locode}-{mark.name}' if mark else ''}",
            "day": day(at), "outcome": outcome, "kind": x.kind, "mmsi": x.mmsi,
            "ship_name": mark.name if mark else result["names"].get(x.mmsi),
            "actual_locode": mark.locode if mark else None, "actual_time": mark.time if mark else None,
            "event_locode": event.locode if event else None, "event_time": event.event_time if event else None,
            "detected_time": event.detected_time if event else None, "reason": reason,
            "in_port_calls": x.mmsi in result["called"],
        }
    return ([row("hit", e, m) for e, m in result["hits"]] + [row("missed", mark=m) for m in result["missed"]]
            + [row("excluded", mark=m, reason=why) for m, why in result["excluded"].items()]
            + [row("extra", e) for e in result["extra"]])


def export(data: Path, calls: Path, out: Path, now: datetime, days: int = 3) -> dict:
    """Trả về {ngày: số dòng}. Ngày không có lần thu nào thì không tạo file."""
    first = (now - timedelta(days=days)).replace(hour=0, minute=0, second=0, microsecond=0)
    runs = pick_runs(data, first)
    if not runs:
        return {}
    by_day = defaultdict(list)
    for r in rows(evaluate(runs, calls)):
        by_day[r["day"]].append({**r, "port_calls_file": calls.name, "computed_at": now.isoformat()})
    out.mkdir(parents=True, exist_ok=True)
    done = {}
    for d in sorted(by_day):
        if d >= first.strftime("%Y-%m-%d"):         # ngày cũ hơn chỉ có một phần dữ liệu, không ghi đè
            save(out / f"{d}.ndjson", "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in by_day[d]).encode())
            done[d] = len(by_day[d])
    return done


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--days", type=int, default=3)
    ap.add_argument("--data", type=Path, default=ROOT / "data")
    ap.add_argument("--port-calls", type=Path, help="mặc định là file mới nhất trong work/port_calls/")
    ap.add_argument("--out", type=Path, default=OUT)
    a = ap.parse_args()
    calls = a.port_calls or max((ROOT / "work" / "port_calls").glob("*.json.gz"), default=None)
    if calls is None:
        ap.error("chưa có port-calls, chạy survey.fetch_calls trước")
    print("Số dòng mỗi ngày:", export(a.data, calls, a.out, datetime.now(UTC), a.days) or "không có lần thu nào")


if __name__ == "__main__":
    main()
