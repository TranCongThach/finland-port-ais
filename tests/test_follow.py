import gzip
import json
from datetime import UTC, datetime

from rules.replay import merged
from streaming.follow import GzipTail, follow
from survey.report import parse_line


def iso(t):
    return datetime.fromtimestamp(t, UTC).isoformat()


def test_follow_reads_growing_files_in_receive_order_like_replay(tmp_path):
    for d in ("ais", "port_calls"):
        (tmp_path / d).mkdir()
    (tmp_path / "run.json").write_text(json.dumps({"ends_at": iso(100)}))
    now, files, got = [1.0], [], []

    def write(t):
        """Bộ thu: một tin mỗi giây, đổi file ở giây 50, xả mỗi 5 giây khi có tin; im lặng từ giây 27 đến 45."""
        if t == 30:
            with gzip.open(tmp_path / "port_calls" / "19700101T000030Z.json.gz", "wt") as f:
                json.dump({"portCalls": [{"portCallId": 7}]}, f)
        if 27 <= t <= 45:
            return
        if t in (1, 50):
            if files:
                files[-1].close()
            files.append(gzip.open(tmp_path / "ais" / f"{t:03}.ndjson.gz", "xt"))
        body = {"time": t, "lat": 60.0, "lon": 25.0, "sog": 0.0, "navStat": 0}
        row = {"recv_ts": iso(t), "topic": "vessels-v2/1/location", "payload": json.dumps(body)}
        files[-1].write(json.dumps(row) + "\n")
        if t % 5 == 0:
            files[-1].flush()
        if t == 99:
            files[-1].close()

    def sleep(_):
        if now[0] < 100:
            write(int(now[0]))
        now[0] += 1

    for m in follow(tmp_path, clock=lambda: now[0], sleep=sleep):
        assert m[0] <= now[0] - 10 or now[0] > 130
        got.append(m)
    assert len(got) == 81 and got == sorted(got, key=lambda m: m[0])
    assert sorted(map(str, got)) == sorted(map(str, merged([tmp_path])))


def test_damaged_file_keeps_the_readable_part(tmp_path):
    path = tmp_path / "x.ndjson.gz"
    lines = [f"{i}-" + "x" * 50 for i in range(5000)]
    with gzip.open(path, "wt") as f:
        for i, line in enumerate(lines):
            f.write(line + "\n")
            if i % 50 == 0:
                f.flush()
    data = path.read_bytes()
    path.write_bytes(data[:len(data) // 2] + bytes(9000))      # mất điện: phần cuối file là số 0
    tail = GzipTail(path)
    got = tail.lines()
    assert got[:2000] == lines[:2000] and tail.lines() == []
    for junk in ("25", "null", "[]", '{"topic": 1}', '{"topic": "a/b/c", "payload": "{}"}'):
        assert parse_line(junk)[2] == "bad_json"
