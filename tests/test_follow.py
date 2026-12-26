import gzip
import json
from datetime import UTC, datetime

from rules.replay import merged
from streaming.follow import follow


def iso(t):
    return datetime.fromtimestamp(t, UTC).isoformat()


def test_follow_reads_growing_files_in_receive_order_like_replay(tmp_path):
    for d in ("ais", "port_calls"):
        (tmp_path / d).mkdir()
    (tmp_path / "run.json").write_text(json.dumps({"ends_at": iso(100)}))
    now, files, got = [1.0], [], []

    def write(t):
        """Bộ thu: một tin mỗi giây, đổi file ở giây 50, xả mỗi 5 giây."""
        if t in (1, 50):
            if files:
                files[-1].close()
            files.append(gzip.open(tmp_path / "ais" / f"{t:03}.ndjson.gz", "xt"))
        body = {"time": t, "lat": 60.0, "lon": 25.0, "sog": 0.0, "navStat": 0}
        row = {"recv_ts": iso(t), "topic": "vessels-v2/1/location", "payload": json.dumps(body)}
        files[-1].write(json.dumps(row) + "\n")
        if t % 5 == 0:
            files[-1].flush()
        if t == 30:
            with gzip.open(tmp_path / "port_calls" / "19700101T000030Z.json.gz", "wt") as f:
                json.dump({"portCalls": [{"portCallId": 7}]}, f)
        if t == 99:
            files[-1].close()

    def sleep(_):
        if now[0] < 100:
            write(int(now[0]))
        now[0] += 1

    for m in follow(tmp_path, clock=lambda: now[0], sleep=sleep):
        assert m[0] <= now[0] - 10 or now[0] > 130
        got.append(m)
    assert len(got) == 100 and got == sorted(got, key=lambda m: m[0])
    assert sorted(map(str, got)) == sorted(map(str, merged([tmp_path])))
