import copy
import json
import math
from pathlib import Path

import pytest
import requests

from src.analyzers.offline import open_predictions as op
from src.storage import daylog

PROTOCOL = json.loads((Path(__file__).resolve().parents[1] / op.PROTOCOL).read_text())
T0 = 1798243200.0  # 2026-12-26 00:00 UTC
START = op.datetime.fromisoformat("2027-01-24T00:00:00+00:00").timestamp()


def _log(logs, stream, records):
    (logs / stream).mkdir(parents=True, exist_ok=True)
    for record in records:
        with (logs / stream / f"{daylog.utc_day(record['timestamp'])}.jsonl").open("a") as file:
            file.write(json.dumps(record) + "\n")


def _quake(name, ts, mag=6.4, lat=10.0, lon=20.0, depth=10.0):
    return {"id": name, "ts": ts, "mag": mag, "depth": depth, "lat": lat, "lon": lon, "place": "Testland"}


def _run(logs, now, quakes=(), protocol=PROTOCOL):
    return op.run(logs, protocol, {}, now, lambda _: list(quakes))


def test_aftershock_is_predicted_once_and_scored_on_later_quakes_only(tmp_path):
    main, early = _quake("a", T0), _quake("b", T0 + 600, 4.8)
    assert _run(tmp_path, T0 + 300, [main])["open"] == []  # too early to know the first aftershocks
    [row] = _run(tmp_path, T0 + 2400, [main, early])["open"]
    assert row["text"].startswith("Another earthquake of magnitude 4.5 or more") and row["chance"] > 0.7
    renamed = {**main, "id": "z", "lat": 10.1, "ts": T0 + 2}
    assert _run(tmp_path, T0 + 3600, [renamed, early])["made"] == 1
    done = T0 + 2400 + 86400 + op.USGS_SETTLE_DELAY + 1
    far = _quake("c", T0 + 9000, 5, lat=14.0)
    report = _run(tmp_path, done, [renamed, early, far])
    assert report["open"] == [] and report["closed"][0]["outcome"] is False
    assert report["score"]["aftershock"] == {**report["score"]["aftershock"], "checked": 1, "hits": 0, "skill": None}


def test_catalog_outage_keeps_the_prediction_open(tmp_path):
    _run(tmp_path, T0 + 2400, [_quake("a", T0)])

    def broken(_):
        raise requests.ConnectionError
    report = op.run(tmp_path, PROTOCOL, {}, T0 + 3 * 86400, broken)
    assert len(report["open"]) == 1 and report["errors"] == ["earthquake catalog: ConnectionError"]


def test_bitcoin_prediction(tmp_path):
    prices = [{"timestamp": T0 - hour * 3600, "pairs": [{"symbol": "BTCUSDT", "price": 50000 * (1 + 0.001 * (hour % 2))}]}
              for hour in range(169, -1, -1)]
    _log(tmp_path, "crypto", prices)
    [row] = _run(tmp_path, T0)["open"]
    assert row["text"] == "At 06:00 UTC on 26 December, Bitcoin will be within 1.5% of $50,000"
    assert 0.5 < row["chance"] < 1
    assert _run(tmp_path, T0 + 600)["made"] == 1
    _log(tmp_path, "crypto", [{"timestamp": T0 + 21600, "pairs": [{"symbol": "BTCUSDT", "price": 51000}]}])
    report = _run(tmp_path, T0 + 21600 + 400)
    assert report["closed"][0]["outcome"] is False and "void" not in report["closed"][0]


def test_missing_price_is_void_not_a_miss(tmp_path):
    book = op.Book(tmp_path / "open_predictions")
    book.add(id="btc-1", kind="btc", version="v", text="t", made=T0, until=T0 + 10, price=1.0,
             says_event=False, chance=0.8, naive_chance=0.8)
    report = _run(tmp_path, T0 + 1000)
    assert report["closed"][0]["void"] is True and report["score"]["btc"]["checked"] == 0


def test_btc_chance_follows_volatility_and_needs_data():
    def prices(size):
        return [50000 * math.exp(size * (hour % 2)) for hour in range(169)]
    rules = PROTOCOL["btc"]
    assert op.btc_chance(prices(0.001), T0, rules) < op.btc_chance(prices(0.01), T0, rules)
    assert op.btc_chance([None] * 3 + prices(0.01)[3:], T0, rules) is None


def test_storm_uses_the_live_ledger(tmp_path):
    ledger = tmp_path / "models" / "kp_live_ledger.jsonl"
    ledger.parent.mkdir()
    entry = {"issued_at": T0, "p_kp4": 0.7, "scored": False}
    ledger.write_text(json.dumps(entry) + "\n")
    _log(tmp_path, "space_weather", [{"timestamp": T0 - 60, "kp_index": 3}])
    [row] = _run(tmp_path, T0 + 60)["open"]
    assert "disturbed (Kp 4 or more) between 01:00" in row["text"] and row["chance"] == 0.7
    ledger.write_text(json.dumps({**entry, "scored": True, "actual_kp4": 1, "actual_peak_kp": 4.3}) + "\n")
    assert _run(tmp_path, T0 + 22000)["closed"][0]["outcome"] is True


def test_an_edited_prediction_breaks_the_chain(tmp_path):
    book = op.Book(tmp_path)
    for name in "abc":
        book.add(id=name, kind="btc", chance=0.6)
    assert op.Book(tmp_path).intact()
    path = tmp_path / "issued.jsonl"
    path.write_text(path.read_text().replace('"id":"b","kind":"btc","chance":0.6', '"id":"b","kind":"btc","chance":0.9'))
    assert not op.Book(tmp_path).intact()


def test_a_cut_line_does_not_swallow_the_next(tmp_path):
    book = op.Book(tmp_path)
    book.add(id="a", kind="btc")
    with (tmp_path / "issued.jsonl").open("a") as file:
        file.write('{"id":"b","ki')
    book = op.Book(tmp_path)
    book.add(id="c", kind="btc")
    again = op.Book(tmp_path)
    assert [row["id"] for row in again.issued] == ["a", "c"] and again.intact()


def _anomaly(ts, source, **metadata):
    return {"timestamp": ts, "sensor_source": source, "parameter": source, "value": 1.0, "z_score": 4.0,
            "metadata": metadata}


def test_suspects_wait_and_then_predict(tmp_path):
    glitch = START + 10 * 3600
    _log(tmp_path, "anomalies", [_anomaly(glitch - 86400 + 7200, "solar_wind"),
                                 _anomaly(glitch, "quantum_rng", measurement_source="lfdr_idq_quantum")])
    early = copy.deepcopy(PROTOCOL)
    early["cases"]["start_at"] = "2027-03-01T00:00:00Z"
    assert _run(tmp_path, glitch + 600, protocol=early)["cases"][0]["status"] == "waiting"
    report = _run(tmp_path, glitch + 600)
    [row] = report["open"]
    assert row["kind"] == "case" and row["naive_chance"] == round(1 / 14, 4) and row["chance"] == 0.4332
    assert report["cases"][0]["status"] == "open"
    # Without target readings neither a hit nor a miss is counted.
    _log(tmp_path, "anomalies", [_anomaly(glitch + 7200, "solar_wind")])
    end = row["until"] + 1000
    bare = _run(tmp_path, end)
    assert bare["closed"][0]["void"] is True


def test_suspect_hit_with_good_data(tmp_path):
    glitch = START + 10 * 3600
    _log(tmp_path, "anomalies", [_anomaly(glitch, "quantum_rng", measurement_source="lfdr_idq_quantum")])
    _run(tmp_path, glitch + 600)
    _log(tmp_path, "anomalies", [_anomaly(glitch + 7200, "solar_wind")])
    for stream in PROTOCOL["cases"]["suspects"][0]["target_streams"]:
        _log(tmp_path, stream, [{"timestamp": glitch + 3600 + i * 300, "kp_index": 2} for i in range(60)])
    report = _run(tmp_path, glitch + 21600 + 1000)
    assert report["cases"][0]["seen"] == report["cases"][0]["came_true"] == 1


@pytest.mark.parametrize("hits, status", [(0.38, "cleared"), (0.60, "needs_replication")])
def test_verdict_after_enough_predictions(tmp_path, hits, status):
    book, rules = op.Book(tmp_path), PROTOCOL["cases"]
    for index in range(rules["verdict_after"]):
        row = {"id": str(index), "kind": "case", "case": "quantum-sun", "made": START + index * 43200,
               "naive_chance": 0.38}
        book.issued.append(row)
        book.outcomes[row["id"]] = {"outcome": int(index * hits) != int((index + 1) * hits)}
    assert op.case_report(book, rules, START + 1)[0]["status"] == status
    book.issued.pop()
    assert op.case_report(book, rules, START + 1)[0]["status"] == "open"


def test_score_compares_with_the_plain_rule():
    rows = [({"chance": 0.9, "naive_chance": 0.6}, True)] * 30
    result = op.score(rows)
    assert result["hits"] == result["naive_hits"] == 30 and result["skill"] == round(1 - 0.01 / 0.16, 3)
