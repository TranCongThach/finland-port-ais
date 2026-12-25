"""Tin giả ở đây chỉ dùng để kiểm thử, ghi vào thư mục tạm, không vào data/."""
import gzip
import json
import threading
from datetime import timedelta

import pytest

from survey import collect, report
from survey.collect import now

LOC = json.dumps({"time": 1, "lat": 60.0, "lon": 25.0}).encode()


class FakeClient:
    """Phát lại một kịch bản sự kiện qua hàng đợi thay cho máy chủ MQTT."""

    def __init__(self, q, script):
        self.q, self.script = q, script

    def connect(self, *_a, **_k):
        if self.script == "refuse":
            raise OSError("từ chối")

    def loop_start(self):
        for kind, data in self.script:
            self.q.put((kind, now(), data))

    def disconnect(self): ...
    def loop_stop(self): ...


def run(tmp_path, monkeypatch, scripts, seconds):
    monkeypatch.setattr(collect, "BACKOFF_MIN_S", 0.2)
    (tmp_path / "ais").mkdir()
    scripts, used = iter(scripts), []

    def factory(q):
        used.append(1)
        return FakeClient(q, next(scripts))
    c = collect.AisCollector(tmp_path, collect.Journal(tmp_path), now() + timedelta(seconds=seconds),
                             now() - timedelta(seconds=30), threading.Event(), factory)
    c.run()
    f = tmp_path / "gaps.ndjson"
    return c, len(used), [json.loads(x) for x in f.read_text().splitlines()] if f.exists() else []


MSG = ("msg", ("vessels-v2/230000001/location", LOC))


def test_reconnects_and_logs_downtime(tmp_path, monkeypatch):
    c, sessions, gaps = run(tmp_path, monkeypatch, [
        [("up", None), MSG, ("down", "đứt")], "refuse", [("up", None), MSG]], 3)
    assert sessions == 3 and c.count == 2
    assert gaps[0]["seconds"] >= 30  # khoảng trước lần kết nối đầu
    assert len(list(report.read_ais(tmp_path))) == 2


def test_short_outage_reason_is_first_cause(tmp_path, monkeypatch):
    monkeypatch.setattr(collect, "backoff", lambda n: 1.0)
    monkeypatch.setattr(collect, "GAP_MIN_S", 0.5)
    _, _, gaps = run(tmp_path, monkeypatch, [[("up", None), MSG, ("down", "đứt")], [("up", None)]], 2)
    assert gaps[1]["reason"] == "đứt" and 0.9 < gaps[1]["seconds"] < 2


def test_stall_forces_reconnect(tmp_path, monkeypatch):
    monkeypatch.setattr(collect, "STALL_S", 0.3)
    _, sessions, _ = run(tmp_path, monkeypatch, [[("up", None), MSG]] * 20, 2)
    assert sessions >= 2


def test_unrecovered_outage_is_logged_at_end(tmp_path, monkeypatch):
    _, _, gaps = run(tmp_path, monkeypatch, ["refuse"] * 20, 1)
    assert len(gaps) == 1 and gaps[0]["seconds"] >= 30


def test_two_processes_cannot_share_a_run(tmp_path):
    held = collect.lock_run(tmp_path)
    with pytest.raises(SystemExit):
        collect.lock_run(tmp_path)
    held.close()
    collect.lock_run(tmp_path).close()


def test_truncated_file_is_readable(tmp_path):
    (tmp_path / "ais").mkdir()
    w = collect.RawWriter(tmp_path / "ais")
    w.write(now(), "vessels-v2/230000001/location", LOC.decode())
    w.f.flush()
    f = next((tmp_path / "ais").iterdir())
    data = f.read_bytes()
    w.close()
    f.write_bytes(data)
    assert len(list(report.read_ais(tmp_path))) == 1


def test_message_before_suback_still_logs_gap(tmp_path, monkeypatch):
    _, _, gaps = run(tmp_path, monkeypatch, [[MSG, ("up", None)]], 1)
    assert len(gaps) == 1 and gaps[0]["seconds"] >= 30


def test_reference_failure_does_not_block_port_calls(tmp_path, monkeypatch):
    for d in ("port_calls", "reference"):
        (tmp_path / d).mkdir()

    def fetch(path, params=None):
        if "port-calls" not in path:
            raise OSError("503")
        return gzip.compress(b'{"portCalls": []}')
    monkeypatch.setattr(collect, "fetch_gz", fetch)
    collect.poll_rest(tmp_path, collect.Journal(tmp_path), now() + timedelta(seconds=0.5), threading.Event())
    assert len(list((tmp_path / "port_calls").iterdir())) == 1
    assert (tmp_path / "events.ndjson").read_text().count("reference_error") == 2
