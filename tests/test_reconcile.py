import json
import os
import shutil
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

import reconcile.export as ex
from rules.detector import Event
from rules.evaluate import Mark

DAY = 86400
ROOT = Path(__file__).resolve().parent.parent


def result():
    """Ngày 1: một lần đúng, một lần sót. Ngày 5: một mốc bị loại, một sự kiện thừa."""
    e1 = Event(1, "berth", DAY + 600, DAY + 720, 60.0, 25.0, "FIAAA", "A1", True)
    e2 = Event(2, "berth", 5 * DAY + 600, 5 * DAY + 720, 60.0, 25.0, None, None, True)
    m1, m2, m3 = (Mark(1, "berth", DAY + 900, "FIAAA", "X"), Mark(3, "leave_berth", DAY + 5, "FIBBB", "Y"),
                  Mark(0, "berth", 5 * DAY + 5, "FIAAA", "X"))
    m4 = Mark(0, "berth", 5 * DAY + 5, "FIAAA", "W")            # hai tàu không rõ MMSI, cùng giờ, cùng cảng
    return {"hits": [(e1, m1)], "missed": [m2], "extra": [e2],
            "excluded": dict.fromkeys((m3, m4), "tàu không có tin AIS"),
            "names": {2: "Z"}, "called": {1, 3}}


def test_export_keeps_older_days_and_skips_runs_outside_window(tmp_path, monkeypatch):
    for name, end in (("a", "1970-01-01T05:00:00+00:00"), ("b", "1970-01-06T05:00:00+00:00")):
        for f in ("ais/x.gz", "reference/ports.json.gz", "reference/vessels.json.gz"):
            (tmp_path / "data" / name / f).parent.mkdir(parents=True, exist_ok=True)
            (tmp_path / "data" / name / f).touch()
        (tmp_path / "data" / name / "run.json").write_text(json.dumps({"ends_at": end}))
    seen = []
    monkeypatch.setattr(ex, "evaluate", lambda runs, calls: seen.append([r.name for r in runs]) or result())
    out = tmp_path / "out"
    out.mkdir()
    (out / "1970-01-02.ndjson").write_text("cũ")
    now = datetime(1970, 1, 7, 2, tzinfo=UTC)
    assert ex.export(tmp_path / "data", Path("c.json.gz"), out, now, days=3) == {"1970-01-06": 3}
    assert seen == [["b"]] and (out / "1970-01-02.ndjson").read_text() == "cũ"
    assert ex.export(tmp_path / "data", Path("c.json.gz"), out, datetime(1970, 3, 1, tzinfo=UTC)) == {}


@pytest.mark.skipif(not shutil.which("dbt", path=str(Path(sys.executable).parent)), reason="cần nhóm reconcile")
@pytest.mark.parametrize("broken", [False, True])
def test_dbt_builds_and_catches_bad_rows(tmp_path, broken):
    rows = [{**r, "port_calls_file": "c", "computed_at": "1970-01-07T00:00:00+00:00"} for r in ex.rows(result())]
    if broken:
        rows[0]["detected_time"] = rows[0]["event_time"] - 60      # biết trước khi xảy ra
    (tmp_path / "d.ndjson").write_text("".join(json.dumps(r) + "\n" for r in rows))
    run = subprocess.run(
        [Path(sys.executable).parent / "dbt", "build", "--project-dir", "reconcile/dbt",
         "--profiles-dir", "reconcile/dbt",
         "--target-path", tmp_path / "target", "--log-path", tmp_path / "logs",
         "--vars", json.dumps({"outcomes": str(tmp_path / "*.ndjson")})],
        cwd=ROOT, env={**os.environ, "RECONCILE_DB": str(tmp_path / "t.duckdb")}, capture_output=True, text=True)
    assert (run.returncode != 0) == broken, run.stdout
    if broken:
        assert "FAIL 1 detected_after_event" in run.stdout
        return
    import duckdb
    with duckdb.connect(str(tmp_path / "t.duckdb"), read_only=True) as c:
        got = c.sql("select day::varchar, kind, hits, missed, excluded, extra, recall, median_diff_minutes "
                    "from daily_quality order by 1, 2").fetchall()
    assert got == [("1970-01-02", "berth", 1, 0, 0, 0, 1.0, -5.0), ("1970-01-02", "leave_berth", 0, 1, 0, 0, 0.0, None),
                   ("1970-01-06", "berth", 0, 0, 2, 1, None, None)]
