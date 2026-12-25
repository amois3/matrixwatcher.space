"""Records must be found by their own time, whatever the file is called."""

import gzip
import json
from datetime import date

import pytest

from src.storage import atomic, daylog

DAY = date(2026, 12, 10)
START = daylog.day_start(DAY)


def write(path, times, **extra):
    path.parent.mkdir(parents=True, exist_ok=True)
    text = "".join(json.dumps({"timestamp": ts, **extra}) + "\n" for ts in times)
    if path.name.endswith(".gz"):
        with gzip.open(path, "wt") as stream:
            stream.write(text)
    else:
        path.write_text(text)


@pytest.fixture
def local_names(tmp_path):
    """Files named by a UTC+2 server: each begins at 22:00 UTC of the day before."""
    for shift in (-1, 0, 1):
        begin = START + shift * 86400 - 2 * 3600
        write(tmp_path / f"{daylog.utc_day(START + shift * 86400)}.jsonl",
              [begin + hour * 3600 for hour in range(24)])
    return tmp_path


def test_a_utc_day_is_complete_despite_local_file_names(local_names):
    found = [record["timestamp"] for record in daylog.iter_records(local_names, START, START + 86400)]
    assert found == [START + hour * 3600 for hour in range(24)]


def test_rotated_and_compressed_parts_are_read_in_order(tmp_path):
    write(tmp_path / f"{DAY}.jsonl.gz", [START + 1, START + 2])
    write(tmp_path / f"{DAY}.1.jsonl", [START + 3])
    write(tmp_path / f"{DAY}.10.jsonl", [START + 5])
    write(tmp_path / f"{DAY}.2.jsonl", [START + 4])
    write(tmp_path / "notes.jsonl", [START + 9])
    found = [record["timestamp"] - START for record in daylog.iter_records(tmp_path, START, START + 86400)]
    assert found == [1, 2, 3, 4, 5]


def test_damaged_lines_are_counted_and_skipped(tmp_path):
    (tmp_path / f"{DAY}.jsonl").write_text(
        json.dumps({"timestamp": START + 1}) + "\n{broken\n[1]\n" + json.dumps({"timestamp": START + 2}) + "\n")
    bad = []
    found = list(daylog.iter_records(tmp_path, START, START + 86400, on_invalid=lambda: bad.append(1)))
    assert len(found) == 2 and len(bad) == 2


def test_latest_record_looks_into_the_neighbour_file(local_names):
    now = START + 86400 + 23.5 * 3600
    assert daylog.latest_record(local_names, now)["timestamp"] == START + 86400 + 21 * 3600


@pytest.mark.parametrize("packed", [False, True])
def test_record_at_finds_the_nearest_record(tmp_path, packed):
    times = [START + step * 7 for step in range(12000)]
    write(tmp_path / f"{DAY}.jsonl{'.gz' if packed else ''}", times, padding="x" * 80)
    for wanted in (times[0], times[5000], times[-1]):
        assert daylog.record_at(tmp_path, wanted + 1.2, 3)["timestamp"] == wanted
    assert daylog.record_at(tmp_path, START - 100, 3) is None


@pytest.mark.parametrize("value", ["2026-13-01", "2026-1-1", "../../etc", "", None, "2026-12-10x", "20261210"])
def test_only_real_dates_are_accepted(value):
    assert daylog.parse_day(value) is None


def test_interrupted_write_keeps_the_old_file(tmp_path):
    path = tmp_path / "state.json"
    atomic.write_json(path, {"a": 1})
    with pytest.raises(TypeError):
        atomic.write_json(path, {"a": object()})
    assert atomic.read_json(path) == {"a": 1}
    assert [item.name for item in tmp_path.iterdir()] == ["state.json"]


def test_damaged_file_falls_back_to_the_last_good_copy(tmp_path):
    path = tmp_path / "state.json"
    atomic.write_json(path, {"a": 1}, backup=True)
    atomic.write_json(path, {"a": 2}, backup=True)
    path.write_text('{"a": ')
    assert atomic.read_json(path, {}) == {"a": 1}
    assert len(list(tmp_path.glob("state.json.corrupt-*"))) == 1
