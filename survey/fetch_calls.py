"""Tải bản port-calls mới để đối chiếu, lưu ngoài data/.

    .venv/bin/python -m survey.fetch_calls --days 8
"""
import argparse
import gzip
import json
from datetime import timedelta
from pathlib import Path

from survey.collect import ROOT, fetch_gz, now, save


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--days", type=float, default=8, help="lấy bản ghi được cập nhật trong bao nhiêu ngày qua")
    ap.add_argument("--out", type=Path, default=ROOT / "work" / "port_calls")
    a = ap.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    body = fetch_gz("port-call/v1/port-calls",
                    {"from": (now() - timedelta(days=a.days)).strftime("%Y-%m-%dT%H:%M:%S.000Z")})
    path = a.out / f"{now():%Y%m%dT%H%M%S}Z.json.gz"
    save(path, body)
    print(f"{len(json.loads(gzip.decompress(body))['portCalls'])} lượt ghé, đã lưu: {path}")


if __name__ == "__main__":
    main()
