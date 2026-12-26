from src.analyzers.offline import moments as m

T0 = 1798243200.0


def _row(ts, source, value=1.0, z=4.0, **metadata):
    return {"timestamp": ts, "sensor_source": source, "parameter": f"{source}.x", "value": value, "z_score": z,
            "metadata": metadata}


def test_false_and_unverified_signals_are_left_out():
    events = m.signals([_row(T0, "solar_wind", -9999.0), _row(T0, "quantum_rng"), _row(T0, "volcanic_activity"),
                        _row(T0, "wikipedia_edits", 0.0, -5.0), {"cluster": {}, "timestamp": T0},
                        _row(T0, "earthquake", 6.1, 10.0, place="Peru")])
    assert [(e.source, e.strength, e.place) for e in events] == [("earthquake", 6.1, "Peru")]


def test_a_moment_is_listed_once_under_its_rarest_kind():
    events = m.signals([_row(T0, "crypto"), _row(T0 + 60, "crypto", z=9.0), _row(T0 + 300, "earthquake", 5.0),
                        _row(T0 + 500, "solar_wind"), _row(T0 + 700, "wikipedia_edits"), _row(T0 + 9000, "crypto")])
    [moment] = m.moments(events)
    assert (moment["at_least_domains"], moment["window_seconds"], moment["usual_gap_days"]) == (4, 900, 38.3)
    assert moment["signals"][0]["at"] == T0 + 60 and len(moment["signals"]) == 4


def test_two_domains_are_not_a_moment():
    events = m.signals([_row(T0, "crypto"), _row(T0 + 60, "solar_wind"), _row(T0 + 70, "space_weather")])
    assert m.moments(events) == []
    assert m.build_report(events, T0 + 100)["today"] is None


def test_most_unusual_signal_of_the_day():
    rows = [_row(T0 - day * 86400, "crypto", z=3.0 + (day == 12) * 5) for day in range(2, 30)]
    events = m.signals([*rows, _row(T0 - 100, "crypto", z=6.0), _row(T0 - 50, "weather", z=99.0)])
    [top] = m.build_report(events, T0)["most_unusual_today"]
    assert top["source"] == "crypto" and round(top["most_unusual_in_days"]) == 12 and not top["whole_history"]


def test_a_glitch_is_told_at_its_fullest_with_its_own_rarity():
    events = m.signals([_row(T0, "crypto"), _row(T0 + 300, "earthquake", 5.0), _row(T0 + 500, "solar_wind"),
                        _row(T0 + 600, "solar_wind", z=9.0), _row(T0 + 2000, "wikipedia_edits")])
    [glitch] = m.build_report(events, T0 + 3000)["glitches"]
    # The hour-long kind would count four domains; within 15 minutes there are three.
    assert (glitch["domains"], glitch["usual_gap_days"]) == (3, 2.6)
    assert [signal["at"] for signal in glitch["signals"]] == [T0, T0 + 300, T0 + 600]
    [grown] = m.glitches(m.signals([_row(T0, "crypto"), _row(T0 + 300, "earthquake", 5.0),
                                    _row(T0 + 500, "solar_wind"), _row(T0 + 800, "wikipedia_edits")]))
    assert (grown["domains"], grown["usual_gap_days"]) == (4, 38.3)
