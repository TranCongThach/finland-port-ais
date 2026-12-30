import json

from rules.alerts import Call, VesselAlerts, parse_call
from rules.detector import PortIndex
from rules.job import CallRouter, VesselJob
from rules.replay import Pipeline, merged

H = 3600


def vessel(eta=10 * H, etd=None, arrived=False, departed=False, locode="FIAAA"):
    a = VesselAlerts(1)
    a.on_call(Call(7, locode, eta, etd, arrived, departed), now=0)
    return a


def berth(t, locode="FIAAA", id="s"):
    return {"kind": "berth", "stay_id": id, "locode": locode, "event_time": t}


def leave(t, id="s"):
    return {"kind": "leave_berth", "stay_id": id, "locode": "FIAAA", "event_time": t}


def test_late_arrival_fires_once_at_due_time():
    a = vessel()
    a.on_fix(10.4 * H)
    assert a.due() == 10.5 * H and a.fire(10.4 * H) == []
    x, = a.fire(10.5 * H)
    assert (x["kind"], x["status"], x["notify"]) == ("late_arrival", "late", True)
    assert x["alert_id"] == "7-late_arrival-36000"
    assert a.fire(20 * H) == [] and a.due() is None


def test_status_when_silent_or_never_seen():
    a = vessel()
    a.on_fix(9 * H)
    assert a.fire(11 * H)[0]["status"] == "signal_lost"
    x, = vessel().fire(11 * H)
    assert (x["status"], x["notify"]) == ("no_data", False)


def test_no_alert_when_berthed_even_early_but_older_visit_does_not_count():
    for events, late in (([berth(8 * H)], False), ([berth(8 * H, "FIBBB")], True),
                         ([berth(2 * H), leave(3 * H)], True), ([berth(8 * H), leave(9 * H)], False)):
        a = vessel()
        a.on_fix(10.5 * H)
        for e in events:
            a.on_event(e)
        assert bool(a.fire(11 * H)) == late


def test_late_departure_only_while_still_berthed():
    for events, late in (([berth(1 * H)], True), ([berth(1 * H), leave(9 * H)], False), ([], False)):
        a = vessel(eta=None, etd=10 * H, arrived=True)
        a.on_fix(10.5 * H)
        for e in events:
            a.on_event(e)
        assert [x["kind"] for x in a.fire(11 * H)] == ["late_departure"] * late


def test_changed_eta_moves_the_timer_and_known_ata_cancels_it():
    a = vessel()
    a.on_call(Call(7, "FIAAA", 12 * H, None, False, False), now=5 * H)
    assert a.due() == 12.5 * H
    a.on_call(Call(7, "FIAAA", 12 * H, None, True, False), now=6 * H)
    assert a.due() is None


def test_anchorage_and_already_overdue_calls_are_silent():
    assert vessel(locode="FIANK").due() is None
    a = VesselAlerts(1)
    a.on_call(Call(7, "FIAAA", 1 * H, None, False, False), now=5 * H)
    assert a.due() is None


def test_alert_is_not_repeated_after_a_week():
    a = vessel(eta=0.5 * H, etd=240 * H)
    a.on_fix(1 * H)
    sent = [x["kind"] for t in range(1, 300) for x in a.fire(t * H)]
    assert sent == ["late_arrival"]


def test_update_after_due_time_does_not_cancel_a_waiting_alert():
    a = vessel()
    a.on_call(Call(7, "FIAAA", 10 * H, 30 * H, False, False), now=10.6 * H)   # watermark còn chậm hơn giờ nhận
    assert [x["kind"] for x in a.fire(10.7 * H)] == ["late_arrival"]


def test_earlier_round_trip_does_not_count_for_the_next_call():
    a = VesselAlerts(1)
    a.on_call(Call(1, "FIAAA", 10 * H, None, True, True), now=0)
    a.on_call(Call(2, "FIAAA", 12.75 * H, None, False, False), now=0)
    a.on_event(berth(10 * H))
    a.on_event(leave(10.5 * H))
    assert [x["port_call_id"] for x in a.fire(13.5 * H)] == [2]


def test_berth_shift_around_etd_is_still_a_late_departure():
    a = vessel(eta=8 * H, etd=17 * H, arrived=True)
    for e in (berth(8 * H), leave(17.1 * H), berth(17.2 * H, id="s2")):
        a.on_event(e)
    a.sync("s2")
    assert [x["kind"] for x in a.fire(17.5 * H)] == ["late_departure"]


def test_new_visit_after_etd_is_not_a_late_departure_of_the_old_call():
    """Arktis 26/12/2026: rời đúng giờ, cập bến khác khi port-calls chưa có lượt ghé kế tiếp."""
    def alerts(arrived, *events):
        a = vessel(eta=8 * H, etd=17 * H, arrived=arrived)
        for e in events:
            a.on_event(e)
        a.on_fix(17.4 * H)
        return [x["kind"] for x in a.fire(17.5 * H) if x["kind"] == "late_departure"]
    assert alerts(True, berth(8 * H, "FIBBB"), leave(16.9 * H), berth(17.3 * H, id="s2")) == []
    assert alerts(True, berth(17.3 * H)) == []
    assert alerts(False, berth(17.3 * H)) == ["late_departure"]        # tới muộn hơn cả ETD, chưa có ATA


def test_stay_forgotten_by_the_rules_is_closed():
    a = vessel(eta=None, etd=10 * H, arrived=True)
    a.on_event(berth(1 * H))
    a.on_fix(9 * H)
    a.sync(None)
    assert a.stays["s"][2] == 9 * H and a.fire(11 * H) == []


def test_state_round_trip():
    a = vessel(etd=20 * H)
    a.on_event(berth(9 * H))
    a.on_fix(9 * H)
    b = VesselAlerts.from_state(json.loads(json.dumps(a.to_state())), 1)
    assert b.to_state() == a.to_state() and b.fire(21 * H) == a.fire(21 * H) != []


def test_parse_call_with_two_areas():
    c = parse_call({"portCallId": 1, "portToVisit": "FIAAA", "portAreaDetails": [
        {"eta": "1970-01-01T01:00:00Z", "etd": "1970-01-01T03:00:00Z", "ata": "1970-01-01T01:00:00Z",
         "atd": "1970-01-01T02:00:00Z"}, {"eta": "1970-01-01T02:00:00Z", "etd": "1970-01-01T05:00:00Z"}]})
    assert c == Call(1, "FIAAA", 1 * H, 5 * H, True, False)


def test_silent_ship_still_gets_its_timer_from_other_ships():
    """Watermark do tàu khác đẩy; nguồn mất hẳn thì watermark đứng yên và không có cảnh báo."""
    def loc(t, mmsi, sog=5.0):
        return t + 1, "location", mmsi, {"time": t, "lat": 60.0, "lon": 25.0, "sog": sog, "navStat": 0}
    p = Pipeline(PortIndex({}, {}), {})
    call = {"portCallId": 7, "portToVisit": "FIAAA", "mmsi": 1,
            "portAreaDetails": [{"eta": "1970-01-01T01:00:00Z"}]}
    p.batch([loc(1, 1), loc(1, 2), (2, "port_call", None, call)])
    assert p.batch([]) == ([], [])
    assert p.batch([loc(5400, 2)])[1] == []                      # watermark mới tới 5280
    x, = p.batch([loc(5520, 2)])[1]
    assert (x["mmsi"], x["status"]) == (1, "signal_lost")


def test_call_moves_to_the_right_ship_once_metadata_arrives():
    p = Pipeline(PortIndex({}, {}), {})
    call = {"portCallId": 7, "portToVisit": "FIAAA", "mmsi": 111, "imoLloyds": 9,
            "portAreaDetails": [{"eta": "1970-01-01T01:00:00Z"}]}
    p.batch([(1, "port_call", None, call)])
    assert p.router.owner == {7: 111}
    p.batch([(2, "location", 222, {"time": 1, "lat": 60.0, "lon": 25.0, "sog": 5.0, "navStat": 0}),
             (3, "metadata", 222, {"imo": 9})])
    assert p.router.owner == {7: 222} and not p.jobs[111].alerts.calls


def test_new_call_version_wins_over_old_one_when_metadata_arrives_in_same_batch():
    def call(hour):
        return {"portCallId": 7, "portToVisit": "FIAAA", "mmsi": 111, "imoLloyds": 9,
                "portAreaDetails": [{"eta": f"1970-01-01T{hour}:00:00Z"}]}
    p = Pipeline(PortIndex({}, {}), {})
    p.batch([(1, "port_call", None, call(10))])
    p.batch([(2, "port_call", None, call(14)), (3, "metadata", 222, {"imo": 9})])
    assert p.jobs[222].alerts.calls[7].eta == 14 * H and not p.jobs[111].alerts.calls


def test_merged_orders_by_receive_time(monkeypatch):
    import rules.replay as r
    monkeypatch.setattr(r, "ais_messages", lambda runs: iter([(1, "a"), (3, "a")]))
    monkeypatch.setattr(r, "port_call_messages", lambda runs: iter([(2, "p"), (4, "p")]))
    assert [m[0] for m in merged([])] == [1, 2, 3, 4]


def test_job_state_round_trip():
    fix = {"time": 0, "lat": 60.0, "lon": 25.0, "sog": 5.0, "navStat": 0}
    j = VesselJob(1, PortIndex({}, {}))
    j.process([(0, {"type": "fix", "t": 1, "recv": 1, "body": fix}),
               (1, {"type": "call", "t": 1, "recv": 1, "call": [7, "FIAAA", 10 * H, None, False, False]})])
    k = VesselJob.from_state(json.loads(json.dumps(j.to_state())), 1, PortIndex({}, {}))
    assert k.due() == j.due() == 10.5 * H and k.fire(11 * H) == j.fire(11 * H) != []
    k.process([(2, {"type": "drop", "t": 2, "recv": 2, "call_id": 7})])
    assert k.due() == 8 * 24 * H             # không còn cảnh báo nào chờ, chỉ còn hẹn quên tàu


def raw_fix(t, **change):
    return {"time": t, "lat": 60.0, "lon": 25.0, "sog": 5.0, "navStat": 0, **change}


def raw_call(call_id, eta_h, mmsi=0, imo=0):
    return {"portCallId": call_id, "portToVisit": "FIAAA", "mmsi": mmsi, "imoLloyds": imo,
            "portAreaDetails": [{"eta": f"1970-01-01T{eta_h:02}:00:00Z"}]}


def test_ais_outage_does_not_raise_alerts():
    p = Pipeline(PortIndex({}, {}), {})
    p.batch([(1 * H, "location", 1, raw_fix(1 * H)), (1 * H, "port_call", None, raw_call(7, 2, mmsi=1))])
    assert p.batch([(5 * H, "port_call", None, raw_call(8, 9, mmsi=1))])[1] == []       # mất AIS, REST vẫn chạy
    assert [a["port_call_id"] for a in p.batch([(5.1 * H, "location", 1, raw_fix(5.1 * H))])[1]] == [7]


def test_broken_messages_are_counted_not_processed():
    r = CallRouter({})
    bad = [raw_fix(1, sog=None), raw_fix(1, lat="x"), {"time": 1}, raw_fix(1000)]
    assert [r.route(1, "location", 1, b) for b in bad] == [[]] * 4 and r.invalid == 4
    assert r.route(1, "port_call", None, {"portToVisit": "FIAAA"}) == [] and r.invalid == 5


def test_call_moves_to_current_mmsi_when_ship_is_first_seen():
    r = CallRouter({9: 222})
    assert [m["mmsi"] for m in r.route(1, "port_call", None, raw_call(7, 10, mmsi=111, imo=9))] == [111]
    assert [(m["type"], m["mmsi"]) for m in r.route(2, "location", 222, raw_fix(2))] == [
        ("fix", 222), ("drop", 111), ("call", 222)]


def test_silent_ship_is_forgotten_after_a_week():
    p = Pipeline(PortIndex({}, {}), {})
    p.batch([(1, "location", 1, raw_fix(1))])
    p.batch([(6 * 24 * H, "location", 2, raw_fix(6 * 24 * H))])
    assert set(p.jobs) == {1, 2}
    p.batch([(9 * 24 * H, "location", 2, raw_fix(9 * 24 * H))])
    assert set(p.jobs) == {2}


def test_corrected_call_does_not_return_to_the_wrong_ship():
    r = CallRouter({})
    r.route(1, "port_call", None, raw_call(7, 10, mmsi=1))
    r.route(2, "port_call", None, raw_call(7, 12, mmsi=2))
    assert [m["type"] for m in r.route(3, "location", 1, raw_fix(3))] == ["fix"] and r.owner == {7: 2}


def test_new_run_moves_the_call_only_with_evidence():
    """Lần thu trước đã gắn lượt ghé vào 222; bản ghi vẫn mang MMSI cũ 111."""
    call = raw_call(7, 10, mmsi=111, imo=9)
    r = CallRouter({}, owner={7: 222})
    assert [(m["type"], m["mmsi"]) for m in r.route(1, "port_call", None, call)] == [("call", 222)]
    assert [m["type"] for m in r.route(2, "metadata", 222, {"imo": 9})] == []
    r = CallRouter({}, owner={7: 222})
    r.route(1, "port_call", None, call)
    assert [(m["type"], m["mmsi"]) for m in r.route(2, "location", 111, raw_fix(2))] == [
        ("fix", 111), ("drop", 222), ("call", 111)]
