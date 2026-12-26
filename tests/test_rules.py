from rules.detector import Config, Event, Fix, PortIndex, VesselTracker
from rules.evaluate import NOT_COVERED, TOO_LATE, Mark, load_coverage, match, why_unobservable
from survey.report import call_mmsi

LAT, LON = 60.0, 25.0
M = 1 / 111_195                      # một mét theo vĩ độ
PORTS = PortIndex({("FIAAA", "A1"): (LAT, LON)}, {"FIBBB": (62.0, 25.0)})
FAR = 100_000                        # cách khu cảng 100 km, không gần cảng nào


def run(legs, ports=PORTS, cfg=None):
    """legs: (giây, giãn cách tin, tốc độ, navStat, hàm t -> mét về phía bắc). Nhận tin sau khi phát 1 giây."""
    tracker, t, out = VesselTracker(1, ports, cfg), 0, []
    for seconds, step, sog, nav, north in legs:
        for dt in range(0, seconds, step):
            out += tracker.feed(Fix(t + dt, t + dt + 1, LAT + north(dt) * M, LON, sog, nav))
        t += seconds
    return out


def at(m):
    return lambda dt: m


APPROACH = (600, 10, 10.0, 0, lambda dt: (dt - 600) * 5)
LEAVE = (300, 10, 8.0, 0, lambda dt: dt * 4)


def test_berth_and_leave():
    a, b = run([APPROACH, (1800, 10, 0.0, 0, at(0)), LEAVE])   # navStat luôn là 0
    assert (a.kind, a.event_time, a.detected_time) == ("berth", 600, 721)
    assert (a.locode, a.area, a.start_known, a.uncertain) == ("FIAAA", "A1", True, False)
    assert (b.kind, b.event_time, b.detected_time) == ("leave_berth", 2390, 2461)


def test_window_is_time_not_count():
    a = run([APPROACH, (900, 180, 0.0, 5, at(0))])[0]           # buộc bờ: 3 phút một tin
    assert (a.kind, a.event_time, a.detected_time) == ("berth", 600, 781)


def test_too_short_stop_is_ignored():
    assert run([APPROACH, (100, 10, 0.0, 0, at(0)), LEAVE]) == []


def test_anchor_by_navstat_even_near_port():
    a, b = run([APPROACH, (3600, 180, 0.1, 1, at(0)), LEAVE])
    assert (a.kind, a.event_time) == ("anchor", 600) and a.detected_time >= 2400
    assert b.kind == "leave_anchor"


def test_anchor_by_drift_and_unknown_port():
    drift = (3600, 10, 0.2, 0, lambda dt: FAR + 40 * ((dt // 600) % 2))
    a = run([(60, 10, 5.0, 0, at(FAR)), drift])[0]
    assert (a.kind, a.locode) == ("anchor", None)
    a = run([(60, 10, 5.0, 0, at(FAR)), (3600, 10, 0.0, 0, at(FAR))])[0]
    assert (a.kind, a.locode, a.event_time) == ("berth", None, 60)   # không xác định cảng nhưng vẫn báo


def test_port_without_area_falls_back_to_port_point():
    a = run([(60, 10, 5.0, 0, at(2 / M)), (600, 10, 0.0, 0, at(2 / M))])[0]
    assert (a.locode, a.area) == ("FIBBB", None)


def test_already_stopped_at_start():
    a, b = run([(1800, 10, 0.0, 5, at(0)), LEAVE])
    assert not a.start_known and b.kind == "leave_berth" and b.start_known


def test_position_jumps_are_ignored():
    jump = (30, 10, 0.0, 0, at(500_000))
    kinds = [e.kind for e in run([APPROACH, (600, 10, 0.0, 0, at(0)), jump, (600, 10, 0.0, 0, at(0)), jump, LEAVE])]
    assert kinds == ["berth", "leave_berth"]


def test_long_jump_restarts_without_events():
    jump = (1200, 10, 5.0, 0, at(500_000))
    assert [e.kind for e in run([APPROACH, (600, 10, 0.0, 0, at(0)), jump])] == ["berth"]


def test_berth_time_is_revised_when_ship_creeps_to_final_spot():
    first, last = run([APPROACH, (300, 10, 0.1, 0, at(-100)), (100, 10, 0.8, 0, lambda dt: dt - 100),
                       (600, 10, 0.0, 0, at(0))])
    assert first.event_time == 600 and first.revises is None
    assert last.event_time == 980 and last.revises == 600   # lúc vào trong 25 m quanh chỗ cuối


def test_lost_signal_marks_uncertain():
    b = run([APPROACH, (600, 10, 0.0, 0, at(0)), (2000, 2000, 0.0, 0, at(0)), LEAVE])[1]
    assert (b.kind, b.uncertain) == ("leave_berth", True)


def test_missing_speed_and_late_messages_change_nothing():
    t = VesselTracker(1, PORTS, Config())
    t.feed(Fix(100, 101, LAT, LON, 5.0))
    before = t.last
    assert t.feed(Fix(110, 111, LAT, LON, 102.3)) == [] and t.feed(Fix(90, 112, LAT, LON, 0.0)) == []
    assert t.last is before


def test_match_is_one_to_one_and_maximises_pairs():
    def e(t):
        return Event(1, "berth", t, t, LAT, LON, "FIAAA", None)

    def m(t, kind="berth"):
        return Mark(1, kind, t, "FIAAA", "x")
    # Mốc 1000 gần sự kiện 900 nhất, nhưng ghép vậy thì mốc 0 không còn sự kiện nào trong giới hạn
    pairs = match([e(900), e(1900)], [m(0), m(1000)], limit=950)
    assert [(a.event_time, b.time) for a, b in pairs] == [(900, 0), (1900, 1000)]
    assert len(match([e(0)], [m(10), m(20)])) == 1
    assert match([e(0)], [m(0, "leave_berth")]) == []


def test_call_mmsi_prefers_imo_over_stale_mmsi():
    call = {"mmsi": 111, "imoLloyds": 9}
    assert call_mmsi(call, {9: 222}, {}, {222}) == 222
    assert call_mmsi(call, {}, {9: 333}, {333}) == 333
    assert call_mmsi(call, {}, {}, set()) == 111
    assert call_mmsi({"mmsi": 0}, {}, {}, set()) == 0


def test_reappears_in_another_port_after_silence():
    """Mất tín hiệu ở cảng A, hiện lại khi đã đậu ở cảng B."""
    ports = PortIndex({("FIAAA", "A1"): (LAT, LON), ("FIBBB", "B1"): (LAT + FAR * M, LON)}, {})
    a, b, c = run([APPROACH, (600, 10, 0.0, 0, at(0)), (20_000, 20_000, 0.0, 0, at(0)),
                   (600, 10, 0.0, 5, at(FAR))], ports)
    assert (b.kind, b.locode, b.uncertain) == ("leave_berth", "FIAAA", True)
    assert (c.kind, c.locode, c.start_known) == ("berth", "FIBBB", False)


def test_two_slow_fixes_around_a_gap_are_not_one_stop():
    assert run([APPROACH, (7200, 7200, 0.3, 0, at(0)), (10, 10, 0.2, 0, at(50_000))]) == []


def test_speed_noise_does_not_delay_berth_time():
    creep = (130, 10, 0.4, 0, lambda dt: dt - 130)              # đã dừng nhưng chưa ở yên
    a = run([APPROACH, creep, (70, 10, 0.0, 0, at(0)), (10, 10, 0.6, 0, at(0)), (600, 10, 0.0, 0, at(0))])[0]
    assert a.event_time == 710                                  # vào trong 25 m quanh chỗ cuối


def test_isolated_speed_spikes_are_not_a_departure():
    spike = (10, 10, 2.1, 0, at(0))
    kinds = [e.kind for e in run([APPROACH, (600, 10, 0.0, 0, at(0)), spike, (300, 10, 1.0, 0, at(10)), spike,
                                  (600, 10, 0.0, 0, at(0))])]
    assert kinds == ["berth"]


def test_revision_keeps_uncertain():
    out = run([APPROACH, (2000, 2000, 5.0, 0, at(0)), (300, 10, 0.1, 0, at(-100)), (600, 10, 0.0, 0, at(0))])
    assert len(out) == 2 and out[1].revises is not None and all(e.uncertain for e in out)


def test_speed_noise_at_start_is_not_an_arrival():
    assert not run([(10, 10, 0.6, 0, at(0)), (1800, 10, 0.0, 5, at(0))])[0].start_known


def test_coverage_and_unobservable_marks(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    a.mkdir(), b.mkdir()
    (a / "gaps.ndjson").write_text('{"start": "1970-01-01T01:00:00+00:00", "end": "1970-01-01T02:00:00+00:00"}\n')
    cover = load_coverage([a, b], [(0, 20_000), (50_000, 60_000)])
    assert cover == [(0, 3600), (7200, 20_000), (50_000, 60_000)]
    fixes = {1: [Fix(t, t, LAT, LON, 5.0) for t in range(0, 60_000, 100)]}

    def why(t, kind="berth"):
        return why_unobservable(Mark(1, kind, t, "FIAAA", "x"), fixes, cover, Config())
    assert why(5000) == why(30_000) == NOT_COVERED
    assert why(19_900) == TOO_LATE and why(19_000) is None
    assert why(19_000, "anchor") == TOO_LATE
