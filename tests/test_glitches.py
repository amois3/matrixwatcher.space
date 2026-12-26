"""Notifications about glitches: what they say, and that nothing is told twice."""

import json

import pytest

from src.monitoring import glitches, web_push

T0 = 1798243200.0
QUAKE = {"domain": "geophysics", "parameter": "earthquake.max_magnitude", "value": 5.5,
         "place": "199 km N of Palu, Indonesia"}
EDITS = {"domain": "human_activity", "parameter": "wikipedia_edits.edits_per_sec", "value": 5.9}
COIN = {"domain": "markets", "parameter": "crypto.btcusdt.price.ret3600", "value": -1.5}
SUN = {"domain": "heliophysics", "parameter": "solar_activity.xray_peak_long_flux", "value": 1e-5}


def glitch(start, *signals, gap=2.6, end=None):
    return {"start": start, "end": end or start + 600, "domains": len(signals), "usual_gap_days": gap,
            "signals": list(signals)}


@pytest.fixture
def feed(tmp_path, monkeypatch):
    import web.api  # reads the pages at import, so before the folder changes

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(web_push, "PUSH_DIR", tmp_path / "push")
    monkeypatch.setattr(web.api, "get_active_predictions", lambda use_cache=False: [])
    path = tmp_path / glitches.REPORT
    path.parent.mkdir(parents=True)

    def tell(now, *found):
        path.write_text(json.dumps({"glitches": list(found)}))
        return web_push.collect_events(now)
    return tell


def test_message_names_the_signals_and_how_usual_it_is():
    title, body = glitches.message(glitch(T0, QUAKE, EDITS, COIN))
    assert title == "Déjà vu: she walked past twice"
    assert body == ("A magnitude 5.5 earthquake near Palu, Indonesia, a burst of Wikipedia edits and a 1.5% fall of "
                    "Bitcoin in an hour, all within 15 minutes. In the summer of 2026 this came every two or three days. "
                    "Glitch or chance?")
    title, body = glitches.message(glitch(T0, QUAKE, EDITS, COIN, SUN, gap=38.3))
    assert title == "Rare glitch: four worlds at once" and "about once a month" in body
    assert "never happened" in glitches.message(glitch(T0, QUAKE, gap=None))[1]


def test_history_is_silent_at_the_first_run(feed):
    old = glitch(T0, QUAKE, EDITS, COIN)
    assert feed(T0 + 900, old) == []
    assert feed(T0 + 1000, {**old, "signals": [*old["signals"], SUN], "domains": 4}) == []
    [event] = feed(T0 + 9000, old, glitch(T0 + 8000, QUAKE, EDITS, SUN))
    assert (event.topic, event.happened_at, event.url) == ("observations", T0 + 8000, "/#moments")


def test_a_report_without_the_list_does_not_use_up_the_first_run(feed, tmp_path):
    (tmp_path / glitches.REPORT).write_text('{"moments": []}')
    assert web_push.collect_events(T0) == []
    assert feed(T0 + 900, glitch(T0, QUAKE, EDITS, COIN)) == []


def test_one_glitch_is_told_once_and_again_only_when_it_becomes_rare(feed):
    feed(T0 - 100)
    [first] = feed(T0 + 700, glitch(T0, EDITS, COIN, SUN))
    [same] = feed(T0 + 900, glitch(T0 - 50, EDITS, COIN, SUN, end=T0 + 800))
    assert same.key == first.key
    [rare] = feed(T0 + 1500, glitch(T0 - 200, QUAKE, EDITS, COIN, SUN, gap=38.3, end=T0 + 800))
    assert rare.key != first.key and rare.payload()["tag"] == first.payload()["tag"]
    assert feed(T0 + 1600, glitch(T0, EDITS, COIN, SUN)) == []
    assert feed(T0 + 800 + glitches.FRESH_SECONDS + 1, glitch(T0, QUAKE, EDITS, COIN, SUN)) == []


def test_delivery_goes_only_to_those_who_chose_coincidences(feed, monkeypatch):
    from tests.test_web_push import subscription

    feed(T0 - 100)
    monkeypatch.setattr(web_push.time, "time", lambda: T0 - 50)
    for number, topics in enumerate((["research"], ["research", "observations"])):
        item = subscription()
        item["endpoint"] += str(number)
        web_push.subscribe(item, topics)
    sent = []
    monkeypatch.setattr(web_push, "_send", lambda sub, payload: sent.append((sub["endpoint"][-1], payload)) or True)
    feed(T0 + 700, glitch(T0, EDITS, COIN, SUN))
    web_push.dispatch_once(T0 + 700)
    web_push.dispatch_once(T0 + 820)
    assert [who for who, _ in sent] == ["1"] and sent[0][1]["title"].startswith("Déjà vu")


def test_a_glitch_from_before_the_choice_is_not_sent(feed, monkeypatch):
    from tests.test_web_push import subscription

    feed(T0 - 100)
    item = subscription()
    for at, topics in ((T0 - 5000, ["research"]), (T0 + 300, ["research", "observations"])):
        monkeypatch.setattr(web_push.time, "time", lambda at=at: at)
        web_push.subscribe(item, topics)
    monkeypatch.setattr(web_push, "_send", lambda *_: pytest.fail("told about the past"))
    feed(T0 + 700, glitch(T0, EDITS, COIN, SUN))
    assert web_push.dispatch_once(T0 + 700)["sent"] == 0
