"""The answer behind the public page: clean marks, honest gaps, no invented numbers."""

import base64
import json
import os
import random
import shutil
import subprocess
from pathlib import Path

import pytest

from src.analyzers.offline import day_coverage
from src.analyzers.offline.evidence import count_episodes
from src.monitoring import site_data
from src.monitoring.site_data import START_AT, EventStore, build
from src.storage import daylog

NOW = START_AT + 2 * 86400 + 3600


def write(folder, day, *records):
    folder.mkdir(parents=True, exist_ok=True)
    with (folder / f"{day}.jsonl").open("a") as stream:
        stream.writelines(json.dumps(record) + "\n" for record in records)


def event(offset, source="solar_wind", parameter="solar_wind.speed", value=1.0, **extra):
    return {"timestamp": START_AT + offset, "sensor_source": source, "parameter": parameter, "value": value, **extra}


def test_only_clean_readings_of_the_shown_days_become_marks(tmp_path):
    write(tmp_path / "anomalies", "2026-09-25",
          event(-60), {"timestamp": START_AT + 5, "cluster": {}},
          event(120, "earthquake", "earthquake.max_magnitude", 5.1234, metadata={"place": "Tonga"}),
          event(60), event(90, "wikimedia_edits"), event(95, "quantum_rng", "quantum_rng.randomness_score"),
          event(99, "wikipedia_edits", "wikipedia_edits.edits_per_sec", 0.0, z_score=-9), event(97, value=-9999.0),
          event(100, value=float("nan")))
    answer = build(tmp_path, EventStore(lambda record: False), {}, NOW)
    assert answer["days"] == 3 and answer["start"] == START_AT
    assert answer["keys"] == ["earthquake.max_magnitude", "solar_wind.speed"]
    assert answer["readings"] == [[1.0, 0, 1, 1.0], [1.7, 0, 1, None], [2.0, 1, 0, 5.12, "Tonga"]]
    json.dumps(answer, allow_nan=False)


def test_a_changed_log_file_is_read_again(tmp_path):
    store = EventStore(lambda record: True)
    write(tmp_path / "anomalies", "2026-09-25", event(60))
    assert len(build(tmp_path, store, {}, NOW)["readings"]) == 1
    write(tmp_path / "anomalies", "2026-09-25", event(61))
    assert len(build(tmp_path, store, {}, NOW)["readings"]) == 2


def test_after_the_study_the_page_shows_the_latest_days(tmp_path):
    answer = build(tmp_path, EventStore(lambda record: True), {}, START_AT + 200 * 86400)
    assert answer["days"] == site_data.SHOWN_DAYS and answer["start"] == START_AT + 81 * 86400


def test_missing_and_old_reports_are_none_not_numbers(tmp_path):
    old = {"status": "ok", "generated_at": NOW - 90000, "storm_g1_prob": .1, "active_kp4_prob": .2, "expected_peak_kp": 3}
    write(tmp_path / "solar_wind", "2026-09-27", {"timestamp": NOW - 8000, "speed": 400})
    answer = build(tmp_path, EventStore(lambda record: True), {"forecast": old, "evidence": {"status": "stale"}}, NOW)
    assert answer["forecast"] is None and answer["chance"] is None and answer["physics"] is None
    assert answer["pairs"] == [] and answer["live"]["wind"] is None
    assert answer["coverage"] == [[None] * 7] * 3


def test_day_coverage_measures_each_finished_day_once(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(day_coverage, "scan_day", lambda path, sensor, interval, start: (
        calls.append((path.name, sensor)) or {"poll_coverage": .5 if sensor == "news" else 1.0}))
    first = day_coverage.update(tmp_path, {}, None, days=2, now=NOW)
    assert list(first["days"]) == ["2026-09-25", "2026-09-26"] and len(calls) == 20
    second = day_coverage.update(tmp_path, {}, first, days=2, now=NOW + 86400)
    assert list(second["days"]) == ["2026-09-26", "2026-09-27"] and len(calls) == 30
    rows = site_data.day_coverage(first, daylog.utc_day(START_AT), 3)
    assert rows == [[1.0] * 6 + [.5]] * 2 + [[None] * 7]


def test_route_answers_with_an_empty_log_folder(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from web import api
    monkeypatch.chdir(tmp_path)
    api.shared.clear()
    os.makedirs("logs")
    answer = TestClient(api.app).get("/api/site")
    api.shared.clear()
    assert answer.status_code == 200 and answer.json()["readings"] == []


@pytest.mark.skipif(not shutil.which("node"), reason="needs Node.js")
def test_the_page_counts_coincidences_by_the_rule_of_the_study():
    """The shuffle in the browser and the evidence report must agree on what they count."""
    folder = Path(__file__).resolve().parents[1] / "web" / "static" / "site"
    rng = random.Random(3)
    lists = [json.loads((folder / "summer.json").read_text())["readings"]]
    lists += [sorted([round(rng.uniform(0, 600), 1), rng.randrange(7)] for _ in range(120)) for _ in range(20)]
    module = base64.b64encode((folder / "data.js").read_bytes()).decode()
    script = (f"const {{moments}} = await import('data:text/javascript;base64,{module}');"
              "const lists = JSON.parse(await new Response(process.stdin).text());"
              "console.log(JSON.stringify(lists.map(list => moments(list).length)))")
    answer = subprocess.run(["node", "--input-type=module", "-e", script], input=json.dumps(lists),
                            capture_output=True, text=True, timeout=30, check=True)
    expected = [count_episodes([(minute * 60, str(world)) for minute, world, *_ in events], 900) for events in lists]
    assert json.loads(answer.stdout) == expected and expected[0] == 52


def test_a_silent_edit_stream_is_not_shown_as_zero_edits(tmp_path):
    day = daylog.utc_day(NOW).isoformat()
    write(tmp_path / "wikipedia_edits", day, {"timestamp": NOW - 60, "edits_per_sec": 0.0})
    assert site_data.live_values(tmp_path, NOW)["edits"] is None
    write(tmp_path / "wikipedia_edits", day, {"timestamp": NOW - 30, "edits_per_sec": 21.34})
    assert site_data.live_values(tmp_path, NOW)["edits"] == 21.3
