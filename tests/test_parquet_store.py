import json
import math
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from src.storage import parquet_store as ps

T0 = 1797724800.0  # 2026-12-20 00:00 UTC


def _write(path: Path, records):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(r) + "\n" for r in records))


def test_days_follow_utc_even_when_files_do_not(tmp_path):
    logs, store = tmp_path / "logs", tmp_path / "store"
    # Named by local time: the first record belongs to 19 December UTC.
    _write(logs / "crypto/2026-12-20.jsonl", [
        {"timestamp": T0 - 60, "pairs": {"BTCUSDT": {"price": 1}}},
        {"timestamp": T0 + 60, "pairs": {"BTCUSDT": {"price": 2.5}}}])
    ps.compact_stream(logs, store, "crypto", 10)
    assert pq.read_table(store / "crypto/2026-12-19.parquet").to_pylist() == [
        {"timestamp": T0 - 60, "pairs.BTCUSDT.price": 1.0}]
    assert pq.read_metadata(store / "crypto/2026-12-20.parquet").num_rows == 1


def test_values_that_do_not_fit_are_kept(tmp_path):
    logs, store = tmp_path / "logs", tmp_path / "store"
    _write(logs / "x/2026-12-20.jsonl", [
        {"timestamp": T0, "a": 1, "ok": True, "list": [1, 2]},
        {"timestamp": T0 + 1, "a": "broken", "big": 2 ** 60}])
    ps.compact_stream(logs, store, "x", 10)
    first, second = pq.read_table(store / "x/2026-12-20.parquet").to_pylist()
    assert first["a"] == 1.0 and first["ok"] is True and json.loads(first["_extra"]) == {"list": [1, 2]}
    assert second["a"] is None and json.loads(second["_extra"]) == {"a": "broken", "big": 2 ** 60}


def test_only_changed_days_are_written_and_backfill_is_limited(tmp_path):
    logs, store = tmp_path / "logs", tmp_path / "store"
    for day in range(20, 24):
        _write(logs / f"x/2026-12-{day}.jsonl", [{"timestamp": T0 + (day - 20) * 86400 + 5, "v": day}])
    first = ps.compact_stream(logs, store, "x", 2)
    assert first["days_written"] == 2 and first["days_pending"] == 4
    assert ps.compact_stream(logs, store, "x", 10)["days_written"] == 4
    assert ps.compact_stream(logs, store, "x", 10)["days_written"] == 0
    with (logs / "x/2026-12-23.jsonl").open("a") as stream:
        stream.write(json.dumps({"timestamp": T0 + 3 * 86400 + 9, "v": 1}) + "\n")
    assert ps.compact_stream(logs, store, "x", 10)["days_written"] == 3
    assert pq.read_metadata(store / "x/2026-12-23.parquet").num_rows == 2


def test_vanished_log_does_not_erase_the_copy(tmp_path):
    logs, store = tmp_path / "logs", tmp_path / "store"
    path = logs / "x/2026-12-20.jsonl"
    _write(path, [{"timestamp": T0, "v": 1}])
    ps.compact_stream(logs, store, "x", 10)
    path.write_text("")
    ps.compact_stream(logs, store, "x", 10)
    assert pq.read_metadata(store / "x/2026-12-20.parquet").num_rows == 1


def test_history_aggregates_and_validates(tmp_path):
    logs, store = tmp_path / "logs", tmp_path / "store"
    _write(logs / "x/2026-12-20.jsonl", [{"timestamp": T0 + i * 10, "v": i, "name": "n"} for i in range(12)])
    _write(logs / "x/2026-12-21.jsonl", [{"timestamp": T0 + 86400, "other": 1}])
    ps.compact_stream(logs, store, "x", 10)
    rows = ps.history(store, "x", "v", T0, T0 + 2 * 86400, 60)
    assert rows == [{"t": T0, "mean": 2.5, "min": 0.0, "max": 5.0, "n": 6},
                    {"t": T0 + 60, "mean": 8.5, "min": 6.0, "max": 11.0, "n": 6}]
    for bad in [("../x", "v", T0, T0 + 60, 1), ("x", "name", T0, T0 + 60, 1), ("x", 'v" --', T0, T0 + 60, 1),
                ("x", "v", T0, T0, 1), ("x", "v", T0, math.inf, 1), ("x", "v", T0, T0 + 86400, 1)]:
        with pytest.raises(ValueError):
            ps.history(store, *bad)


def test_private_folders_are_not_copied(tmp_path):
    for name in ("push", "crypto", "_anomalies_backup_1780561346"):
        _write(tmp_path / name / "2026-12-20.jsonl", [{"timestamp": T0}])
    assert ps.streams(tmp_path) == ["crypto"]
