import json

import pytest

from src.analyzers.offline import kp_benchmark as kb

T0 = 1798200000.0 // 10800 * 10800


def _payload(kps, status="predicted"):
    from datetime import datetime, timezone
    return [{"time_tag": datetime.fromtimestamp(T0 + i * 10800, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
             "kp": kp, "observed": status, "noaa_scale": None} for i, kp in enumerate(kps)]


def test_parse_skips_observed_and_damaged_rows():
    rows = _payload([1.0], "observed") + _payload([2.0, 3.33]) + [{"observed": "predicted", "kp": None}, "x"]
    assert kb.parse_noaa(rows) == [[T0, 2.0], [T0 + 10800, 3.33]]
    assert kb.parse_noaa({"error": 1}) == []


def test_archive_keeps_versions_and_refuses_an_empty_answer(tmp_path):
    path = tmp_path / "a" / "noaa.jsonl"
    assert kb.archive_noaa(path, _payload([2.0]), T0)
    assert not kb.archive_noaa(path, _payload([2.0]), T0 + 600)
    assert kb.archive_noaa(path, _payload([3.0]), T0 + 700)
    assert kb.archive_noaa(path, _payload([3.0]), T0 + 4400)
    with pytest.raises(ValueError):
        kb.archive_noaa(path, [], T0 + 9000)
    assert len(path.read_text().splitlines()) == 3


def test_noaa_peak_uses_only_bins_of_the_target_window():
    rows = kb.parse_noaa(_payload([9.0, 2.0, 4.0, 9.0]))
    # Issued two hours in: the window runs from hour 3 to hour 8.
    assert kb.noaa_peak(rows, T0 + 2 * 3600) == 4.0
    assert kb.noaa_peak(rows[:1], T0 + 2 * 3600) is None


def test_persistence_rounds_half_up_and_stays_in_range():
    assert kb.persistence(2.5)["p_kp4"] == kb.PERSISTENCE_KP4[3]
    assert kb.persistence(9.0)["p_kp5"] == kb.PERSISTENCE_KP5[6]
    assert kb.persistence(9.0)["peak"] <= 9


def _space_weather(logs, ts, kp):
    folder = logs / "space_weather"
    folder.mkdir(parents=True, exist_ok=True)
    from src.storage.daylog import utc_day
    with (folder / f"{utc_day(ts)}.jsonl").open("a") as stream:
        stream.write(json.dumps({"timestamp": ts, "kp_index": kp}) + "\n")


def test_pairs_use_past_information_and_are_never_rewritten(tmp_path):
    archive, pairs = tmp_path / "noaa.jsonl", tmp_path / "pairs.jsonl"
    issued = T0 + 1000
    _space_weather(tmp_path, issued - 60, 3.0)
    _space_weather(tmp_path, issued + 60, 8.0)
    kb.archive_noaa(archive, _payload([1.0, 2.0, 2.0, 2.0]), issued - 100)
    kb.archive_noaa(archive, _payload([1.0, 7.0, 7.0, 7.0]), issued + 100)
    ledger = [{"issued_at": issued}, {"issued_at": issued - 7200}]
    assert kb.store_pairs(tmp_path, ledger, archive, pairs, issued + 200) == 1
    assert kb.store_pairs(tmp_path, ledger, archive, pairs, issued + 900) == 0
    pair = json.loads(pairs.read_text())
    assert (pair["kp_now"], pair["noaa_peak"]) == (3.0, 2.0)


def _scored(count, step, model_peak, tmp_path):
    archive, pairs = tmp_path / "noaa.jsonl", tmp_path / "pairs.jsonl"
    kb.archive_noaa(archive, _payload([2.0]), T0)
    ledger = []
    for i in range(count):
        at = T0 + 10 + i * step
        ledger.append({"issued_at": at, "scored": True, "actual_peak_kp": 5.0 if i % 4 == 0 else 2.0,
                       "pred_peak_kp": model_peak(i), "p_kp4": 0.9 if i % 4 == 0 else 0.1, "p_kp5": 0.2,
                       "model_trained_at": 1})
        kb._append(pairs, {"issued_at": at, "noaa_peak": 3.0, "persistence": kb.persistence(2.0)})
    return ledger, archive, pairs


def test_no_verdict_before_the_end_and_one_after(tmp_path):
    ledger, archive, pairs = _scored(85, 86400, lambda i: 5.0 if i % 4 == 0 else 2.0, tmp_path)
    end = T0 + kb.DURATION_DAYS * 86400
    early = kb.build_report(ledger, archive, pairs, end - 1)
    assert early["status"] == "collecting_no_verdict" and "verdict" not in early
    final = kb.build_report(ledger, archive, pairs, end + 8 * 3600)
    assert final["status"] == "final"
    assert final["verdict"] == {"persistence": "model_better", "noaa": "model_better"}
    assert final["kp4_calls"]["model"] == {"hits": 22, "misses": 0, "false_alarms": 0, "correct_quiet": 63}
    assert final["kp4_calls"]["noaa"]["misses"] == 22


def test_too_few_independent_blocks_give_no_verdict(tmp_path):
    ledger, archive, pairs = _scored(85, 1800, lambda i: 2.0, tmp_path)
    report = kb.build_report(ledger, archive, pairs, T0 + 100 * 86400)
    assert report["status"] == "final_insufficient_data" and "verdict" not in report


def test_report_without_archive(tmp_path):
    report = kb.build_report([], tmp_path / "a", tmp_path / "b", T0)
    assert report["status"] == "waiting_for_noaa_archive"
