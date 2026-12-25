from src.analyzers.offline import control_links as cl

T0 = 1797724800.0


def test_parsers():
    page = "<pre>#H\n2026-12-20 00:00:00;101.774\n2026-12-20 01:00:00;   null\n2026-12-20 02:00:00;102.759\n</pre>"
    assert cl.parse_nmdb(page) == [(T0, 101.774), (T0 + 7200, 102.759)]
    text = "time,mag,type\n2026-12-20T00:00:10.500Z,6.1,earthquake\n2026-12-20T00:01:00.000Z,5,explosion\n"
    assert cl.parse_quakes(text) == [(T0 + 10.5, 6.1)]


def test_a_long_fall_is_one_drop_and_a_short_history_is_none():
    hours = [(T0 + i * 3600, 100.0) for i in range(30)]
    fall = [(T0 + i * 3600, 97.0) for i in range(30, 36)]
    assert cl.cosmic_ray_drops(hours + fall) == [T0 + 30 * 3600]
    assert cl.cosmic_ray_drops(hours[-10:] + fall) == []


def _days(hour):
    # Different hours on different days, so a whole-day shift breaks the link.
    return [T0 - 15 * 86400 + d * 86400 + hour(d) * 3600 for d in range(24)]


def test_link_is_found_when_present_and_missed_when_absent():
    source = _days(lambda d: d * 7 % 24)
    assert cl.check_link(source, [ts + 7200 for ts in source], 3600, 21600, 200)["result"] == "found"
    assert cl.check_link(source, [ts - 7200 for ts in source], 3600, 21600, 200)["result"] == "missed"
    few = cl.check_link(source, [ts + 7200 for ts in source[:19]], 3600, 21600, 200)
    assert few["p_value"] < 0.05 and few["result"] == "too_few_events"
    assert cl.check_link(source, [], 0, 1)["result"] == "no_events"


def test_unavailable_source_is_not_reported_as_a_miss():
    report = cl.build_report({}, None, None, T0, T0 + 1, 10)
    assert report["checked"] == 0 and report["not_enough_data"] == 1
    assert [link["result"] for link in report["links"]] == ["no_events", "source_unavailable", "source_unavailable"]
