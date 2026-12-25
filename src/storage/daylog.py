"""Read the per-day JSONL logs by UTC time instead of by file name.

Every collector stream lives in ``<logs>/<stream>/<YYYY-MM-DD>.jsonl`` with
optional rotated parts (``<day>.1.jsonl``) and optional gzip. New files are
named by UTC day. Files written before that change were named by the *server's
local* day, so a file can hold records of the neighbouring UTC day. Every
reader therefore opens the files of one day more on each side and selects
records by their own timestamp. File names only narrow the search.
"""

from __future__ import annotations

import gzip
import json
import logging
import math
import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import IO, Callable, Iterator

logger = logging.getLogger(__name__)

DAY_SECONDS = 86400
_NAME = re.compile(r"^(\d{4}-\d{2}-\d{2})(?:\.(\d+))?\.jsonl(\.gz)?$")
_TAIL_BYTES = 65536


def utc_day(ts: float) -> date:
    return datetime.fromtimestamp(ts, timezone.utc).date()


def day_start(day: date) -> float:
    return datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp()


def parse_day(value: object) -> date | None:
    """Accept only a strict ``YYYY-MM-DD`` calendar day."""
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        return None
    try:
        return date.fromisoformat(value)
    except ValueError:
        return None


def file_key(path: Path) -> tuple[date, int] | None:
    """Return (day in the file name, rotation part) or None for other files."""
    match = _NAME.match(path.name)
    day = parse_day(match.group(1)) if match else None
    return (day, int(match.group(2) or 0)) if day else None


def all_files(directory: Path) -> list[Path]:
    """Every daily file of a stream, oldest first, rotated parts in order."""
    try:
        keyed = [(file_key(path), path) for path in Path(directory).iterdir()]
    except OSError:
        return []
    return [path for key, path in sorted(
        ((key, path) for key, path in keyed if key), key=lambda item: (item[0], item[1].name))]


def recent_files(directory: Path, days: int) -> list[Path]:
    """Files of the newest ``days`` day names, oldest first, all parts included."""
    files = all_files(directory)
    keep = set(sorted({file_key(path)[0] for path in files})[-max(0, days):]) if days > 0 else set()
    return [path for path in files if file_key(path)[0] in keep]


def files_between(directory: Path, start: float, end: float) -> list[Path]:
    """Files that may hold records with ``start <= timestamp < end``."""
    first, last = utc_day(start) - timedelta(days=1), utc_day(end) + timedelta(days=1)
    return [path for path in all_files(directory) if first <= file_key(path)[0] <= last]


def open_log(path: Path) -> IO[str]:
    if path.name.endswith(".gz"):
        return gzip.open(path, "rt", encoding="utf-8", errors="replace")
    return path.open(encoding="utf-8", errors="replace")


def timestamp_of(record: object, clock: str = "timestamp") -> float | None:
    value = record.get(clock) if isinstance(record, dict) else None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        return None
    return float(value)


def iter_file(path: Path, on_invalid: Callable[[], None] | None = None) -> Iterator[dict]:
    """Yield the valid JSON objects of one file; damaged lines are skipped."""
    try:
        with open_log(path) as stream:
            for line in stream:
                try:
                    value = json.loads(line)
                except json.JSONDecodeError:
                    value = None
                if isinstance(value, dict):
                    yield value
                elif on_invalid and line.strip():
                    on_invalid()
    except (OSError, EOFError) as error:
        logger.warning("Could not read %s: %s", path, error)


def tail_records(path: Path, max_bytes: int = _TAIL_BYTES) -> list[dict]:
    """Newest records of one file, newest first, without reading all of it."""
    if path.name.endswith(".gz"):
        return list(iter_file(path))[::-1]
    try:
        with path.open("rb") as stream:
            size = stream.seek(0, 2)
            offset = max(0, size - max_bytes)
            stream.seek(offset)
            lines = stream.read().splitlines()
    except OSError:
        return []
    if offset:
        lines = lines[1:]
    records = []
    for line in reversed(lines):
        try:
            value = json.loads(line)
        except (UnicodeDecodeError, json.JSONDecodeError):
            continue
        if isinstance(value, dict):
            records.append(value)
    return records


def _ends_before(path: Path, start: float) -> bool:
    """Cheap check that lets a reader skip a neighbour file it does not need."""
    if path.name.endswith(".gz"):
        return False
    for record in tail_records(path):
        ts = timestamp_of(record)
        if ts is not None:
            # Records are appended in arrival order, which can differ from the
            # event clock by a few minutes. An hour of slack is ample.
            return ts < start - 3600
    return False


def _starts_after(path: Path, end: float) -> bool:
    for record in iter_file(path):
        ts = timestamp_of(record)
        if ts is not None:
            return ts >= end + 3600
    return False


def iter_records(directory: Path, start: float, end: float, clock: str = "timestamp",
                 on_invalid: Callable[[], None] | None = None) -> Iterator[dict]:
    """Yield records with ``start <= record[clock] < end`` in file order.

    For any clock other than the collection time (for example an earthquake's
    origin time) no neighbour file is skipped. ``on_invalid`` is called for
    each damaged line in a file that is named after a day of the range.
    """
    first, last = utc_day(start), utc_day(end)
    for path in files_between(directory, start, end):
        if clock == "timestamp":
            named = file_key(path)[0]
            if named < first and _ends_before(path, start):
                continue
            if named > last and _starts_after(path, end):
                continue
        named_in_range = first <= file_key(path)[0] <= last
        for record in iter_file(path, on_invalid if named_in_range else None):
            ts = timestamp_of(record, clock)
            if ts is None:
                if on_invalid and named_in_range:
                    on_invalid()
            elif start <= ts < end:
                yield record
            elif clock == "timestamp" and ts >= end + 3600:
                break


def latest_record(directory: Path, now: float, max_age_days: int = 2) -> dict | None:
    """Newest record of a stream, whichever day name its file carries."""
    best, best_ts = None, -math.inf
    for path in reversed(files_between(directory, now - max_age_days * DAY_SECONDS, now)):
        for record in tail_records(path):
            ts = timestamp_of(record)
            if ts is None:
                continue
            if ts > best_ts:
                best, best_ts = record, ts
            break
        if best is not None and file_key(path)[0] < utc_day(best_ts) - timedelta(days=1):
            break
    return best


def record_at(directory: Path, ts: float, tolerance: float = 1.0) -> dict | None:
    """Closest record to ``ts`` within ``tolerance`` seconds.

    Uses a binary search over byte offsets, so one lookup reads a few dozen
    kilobytes even in a 100 MB day file.
    """
    best, best_gap = None, tolerance
    for path in files_between(directory, ts - tolerance, ts + tolerance):
        candidates = (iter_file(path) if path.name.endswith(".gz")
                      else _near_records(path, ts, tolerance))
        for record in candidates:
            value = timestamp_of(record)
            if value is not None and abs(value - ts) <= best_gap:
                best, best_gap = record, abs(value - ts)
    return best


def _line_from(stream: IO[bytes], offset: int) -> tuple[int, bytes]:
    """First complete line that starts at or after ``offset``."""
    stream.seek(max(0, offset - 1))
    if offset:
        stream.readline()
    begin = stream.tell()
    return begin, stream.readline()


def _near_records(path: Path, ts: float, tolerance: float) -> Iterator[dict]:
    # Appends follow arrival order, so timestamps are only nearly sorted.
    slack = tolerance + 120
    try:
        with path.open("rb") as stream:
            low, high = 0, stream.seek(0, 2)
            while high - low > 4096:
                middle = (low + high) // 2
                begin, line = _line_from(stream, middle)
                value = None
                while line and begin < high:
                    try:
                        value = timestamp_of(json.loads(line))
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        value = None
                    if value is not None:
                        break
                    begin, line = stream.tell(), stream.readline()
                if value is None or value >= ts - slack:
                    high = middle
                else:
                    low = middle
            _, line = _line_from(stream, low)
            while line:
                try:
                    record = json.loads(line)
                except (UnicodeDecodeError, json.JSONDecodeError):
                    record = None
                value = timestamp_of(record)
                if value is not None:
                    if value > ts + slack:
                        return
                    yield record
                line = stream.readline()
    except OSError:
        return
