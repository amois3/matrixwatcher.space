import copy
import json
import random
import shutil
from datetime import date, timedelta
from pathlib import Path

import pytest

from src.analyzers.offline import coincidence_year as cy
from src.analyzers.offline.coincidence_power import (
    day_profiles,
    plant,
    power,
    synthetic,
)
from src.storage import daylog

ROOT = Path(__file__).resolve().parents[1]
DRAFT = json.loads((ROOT / cy.PROTOCOL).read_text())
FIRST = date(2027, 2, 1)
START = daylog.day_start(FIRST)


def _rules(**changes):
    rules = copy.deepcopy(DRAFT["rules"])
    rules.update(days=56, min_usable_days=40, iterations=200, **changes)
    return rules


def _events(linked):
    rng = random.Random(4)
    events = []
    for day in range(56):
        base = START + day * 86400
        moment = rng.uniform(0, 80000)
        for domain in ("markets", "geophysics", "heliophysics"):
            events.append((base + (moment + rng.uniform(0, 600) if linked else rng.uniform(0, 86000)), domain))
    return sorted(events)


def _all_days():
    return {d: {FIRST + timedelta(days=i) for i in range(56)} for d in ("markets", "geophysics", "heliophysics")}


def test_published_protocol_is_a_draft_that_counts_nothing(tmp_path):
    assert DRAFT["status"] == "draft"
    report = cy.build_report(DRAFT, tmp_path, {}, ROOT, START, tmp_path / "f.json")
    assert report["status"] == "draft_not_started" and "analysis" not in report


def test_freeze_needs_a_future_start_and_happens_once():
    with pytest.raises(ValueError):
        cy.freeze(DRAFT, FIRST, ROOT, START)
    frozen = cy.freeze(DRAFT, FIRST, ROOT, START - 10)
    assert frozen["end_day"] == "2028-02-01"
    assert cy.deviations(frozen, ROOT) == []
    with pytest.raises(ValueError):
        cy.freeze(frozen, FIRST, ROOT, START - 10)


def test_changed_rules_and_code_are_listed(tmp_path):
    for name in cy.FINGERPRINTED:
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / name, tmp_path / name)
    frozen = cy.freeze(DRAFT, FIRST, tmp_path, START - 10)
    (tmp_path / cy.FINGERPRINTED[1]).write_text("changed")
    frozen["rules"] = {**frozen["rules"], "alpha": 0.2}
    assert cy.deviations(frozen, tmp_path) == ["rules", cy.FINGERPRINTED[1]]


def test_no_interim_result(tmp_path):
    frozen = cy.freeze(DRAFT, FIRST, ROOT, START - 10)
    before = cy.build_report(frozen, tmp_path, {}, ROOT, START - 5, tmp_path / "f.json")
    during = cy.build_report(frozen, tmp_path, {}, ROOT, START + 10.5 * 86400, tmp_path / "f.json")
    assert before["status"] == "frozen_waiting_for_start"
    assert during["status"] == "collecting_no_interim_test" and during["complete_days"] == 10
    assert "analysis" not in during


def test_damaged_final_report_is_not_recomputed(tmp_path):
    frozen = cy.freeze(DRAFT, FIRST, ROOT, START - 10)
    final = tmp_path / "f.json"
    final.write_text("{broken")
    with pytest.raises(RuntimeError):
        cy.build_report(frozen, tmp_path, {}, ROOT, START + 400 * 86400, final)


def test_rotation_keeps_time_of_day_month_and_kind_of_day():
    events, groups = _events(False), cy.rotation_groups(_all_days(), 4)
    moved = cy.rotate(events, groups, random.Random(1))

    def shape(rows):
        return sorted((d, round(ts % 86400, 3), daylog.utc_day(ts).month, daylog.utc_day(ts).weekday() >= 5)
                      for ts, d in rows)
    assert shape(moved) == shape(events) and moved != events


def test_analysis_finds_a_planted_link_and_nothing_in_noise():
    linked = cy.analyse(_events(True), _all_days(), _rules())
    noise = cy.analyse(_events(False), _all_days(), _rules())
    assert linked["status"] == "final_excess_needs_replication"
    assert linked["windows"][0]["role"] == "main" and linked["windows"][0]["seconds"] == 900
    assert noise["status"] == "final_no_excess_found"


def test_too_little_coverage_gives_no_test():
    days = _all_days()
    days["markets"] = set(sorted(days["markets"])[:10])
    assert cy.analyse(_events(True), days, _rules())["status"] == "no_test_insufficient_coverage"


def test_event_selection():
    def record(source, **extra):
        return {"sensor_source": source, "observed_at": START + 100, **extra}
    events, excluded = cy.study_events([
        record("crypto"), record("volcanic_activity"), record("earthquake", source_event_at=START - 90000),
        record("earthquake", source_event_at=START + 5), record("quantum_rng", metadata={}),
        {"sensor_source": "crypto"}, {**record("crypto"), "observed_at": START - 1}], DRAFT["rules"], START, START + 86400)
    assert events == [(START + 5, "geophysics"), (START + 100, "markets")]
    assert excluded == {"late_earthquake": 1, "unverified_quantum": 1, "no_observation_time": 1}


def test_power_rises_with_the_planted_excess():
    profiles = day_profiles(_events(False), FIRST, FIRST + timedelta(days=55))
    assert len(profiles["markets", True]) == 16 and len(profiles["markets", False]) == 40
    rng = random.Random(1)
    base = synthetic(profiles, 14, rng)
    assert len(plant(base, ["a", "b", "c"], 2, 14, 900, rng)) == len(base) + 6
    result = power(profiles, 56, 7200, [1.0, 6.0], 30, 1)["results"]
    assert result[0]["detected_share"] < result[1]["detected_share"]
