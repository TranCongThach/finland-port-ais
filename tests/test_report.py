import gzip
import json
from datetime import timedelta

from survey import collect, report
from survey.collect import now


def test_counts(tmp_path):
    for d in ("ais", "port_calls", "reference"):
        (tmp_path / d).mkdir()
    end = now()
    start = end - timedelta(minutes=5)
    (tmp_path / "run.json").write_text(json.dumps({"started_at": start.isoformat(), "ends_at": end.isoformat()}))
    recv = end - timedelta(minutes=1)
    t = int(recv.timestamp())
    w = collect.RawWriter(tmp_path / "ais")

    def loc(mmsi, time, sog=0.0):
        w.write(recv, f"vessels-v2/{mmsi}/location", json.dumps({"time": time, "sog": sog}))
    loc(1, t)
    loc(1, t)            # trùng y hệt
    loc(1, t, sog=1.0)   # cùng khóa, khác nội dung
    loc(1, t - 100)      # sai thứ tự và trễ hơn 60s
    loc(2, t - 100)      # trễ nhưng đúng thứ tự
    w.write(recv, "vessels-v2/2/metadata", json.dumps({"imo": 9000002}))
    w.write(recv, "vessels-v2/status", json.dumps({"updated": t}))
    w.close()

    iso = (end - timedelta(minutes=3)).isoformat()
    calls = [
        {"portCallId": 1, "mmsi": 1, "portAreaDetails": [{"ata": iso}]},
        {"portCallId": 2, "mmsi": 0, "imoLloyds": 9000002, "portAreaDetails": [{"ata": iso, "atd": iso}]},
        {"portCallId": 3, "mmsi": 3, "portAreaDetails": [{"ata": "2074-08-03T20:37:00.000Z"}]},  # năm sai, có thật
    ]
    old = [{"portCallId": 1, "mmsi": 99, "portAreaDetails": []}]
    for name, c in (("20260101T000000Z", old), ("20260101T001000Z", calls)):
        (tmp_path / "port_calls" / f"{name}.json.gz").write_bytes(gzip.compress(json.dumps({"portCalls": c}).encode()))

    r = report.analyse(tmp_path)
    assert r["locations"] == 5 and r["ships"] == 2
    assert r["duplicates"] == 1 and r["same_key_different_body"] == 1 and r["out_of_order"] == 1
    assert r["late"][60] == 2 and r["out_of_order_max_s"] == 100
    assert r["port_calls"] == 3 and r["port_call_ids_via_imo"] == 1
    assert (r["port_call_ships"], r["matched"]) == (3, 2)
    assert (r["in_port"], r["in_port_matched"]) == (1, 1)
    assert r["moves"] == {"ata": 2, "atd": 1} and r["moves_matched"] == {"ata": 2, "atd": 1}
    report.show(r)
