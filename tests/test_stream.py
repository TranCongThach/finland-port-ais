import json
import random

import pytest

from rules.detector import Config, Fix, PortIndex
from rules.stream import VesselStream

M = 1 / 111_195
PORTS = PortIndex({("FIAAA", "A1"): (60.0, 25.0)}, {})


def track():
    """Vào cảng, dừng tạm, nhích vào chỗ cuối, vị trí nhảy, rời đi, rồi neo ngoài khơi và rời neo."""
    legs = [(600, 10, 10.0, 0, lambda dt: (dt - 600) * 5), (300, 10, 0.1, 0, lambda dt: -100),
            (100, 10, 0.8, 0, lambda dt: dt - 100), (900, 180, 0.0, 5, lambda dt: 0),
            (30, 10, 0.0, 0, lambda dt: 500_000), (600, 10, 0.0, 0, lambda dt: 0),
            (3000, 10, 10.0, 0, lambda dt: dt * 5), (4000, 180, 0.2, 1, lambda dt: 15_000 + 30 * (dt // 600 % 2)),
            (600, 10, 9.0, 0, lambda dt: 15_000 + dt * 4)]
    t, out = 0, []
    for seconds, step, sog, nav, north in legs:
        out += [Fix(t + dt, t + dt + 1, 60.0 + north(dt) * M, 25.0, sog, nav) for dt in range(0, seconds, step)]
        t += seconds
    return list(enumerate(out))


def replay(fixes, size):
    """Lưu trạng thái qua JSON rồi khôi phục sau mỗi micro-batch."""
    s, out = VesselStream(1, PORTS), []
    for i in range(0, len(fixes), size):
        out += s.process(fixes[i:i + size])
        s = VesselStream.from_state(json.loads(json.dumps(s.to_state())), 1, PORTS)
    return out, s


def test_restoring_after_every_message_changes_nothing():
    whole = VesselStream(1, PORTS).process(track())
    assert [e["kind"] for e in whole] == ["berth", "berth", "leave_berth", "anchor", "leave_anchor"]
    for size in (1, 7, 100):
        assert replay(track(), size)[0] == whole


def test_ids_revisions_and_stays():
    first, revised, leave, anchor, leave_anchor = VesselStream(1, PORTS).process(track())
    assert first["event_id"] == revised["event_id"] == "1-berth-600"
    assert (first["revision"], revised["revision"]) == (0, 1) and revised["event_time"] > first["event_time"]
    assert leave["stay_id"] == "1-berth-600" and leave["event_id"] != leave["stay_id"]
    assert leave_anchor["stay_id"] == anchor["event_id"]


def test_order_inside_a_batch_does_not_matter_but_late_batches_are_counted():
    fixes = track()
    shuffled = fixes[:]
    random.Random(1).shuffle(shuffled)
    assert VesselStream(1, PORTS).process(shuffled) == VesselStream(1, PORTS).process(fixes)
    s = VesselStream(1, PORTS)
    s.process(fixes[10:20])
    assert s.process(fixes[:10]) == [] and s.late == 10


def test_restart_after_position_jump_forgets_the_stay():
    s = VesselStream(1, PORTS)
    fixes = [Fix(t, t, 60.0, 25.0, 5.0 if t < 100 else 0.0) for t in range(0, 600, 10)]
    s.process(enumerate(fixes))
    assert s.stay_id == "1-berth-100"
    s.process(enumerate(Fix(t, t, 64.0, 25.0, 5.0) for t in range(600, 1300, 10)))
    assert s.stay_id is None


def test_state_from_other_config_is_refused():
    state = VesselStream(1, PORTS).to_state()
    with pytest.raises(ValueError):
        VesselStream.from_state(state, 1, PORTS, Config(stop_kn=1.0))
