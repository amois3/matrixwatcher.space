"""Compact columnar copy of the raw JSONL logs, one file per stream and UTC day.

The JSONL files stay the primary record. This copy can be deleted and rebuilt
at any time; it exists so that questions about history read a few columns
instead of parsing gigabytes of JSON.

    logs/<stream>/2026-12-25.jsonl  ->  store/<stream>/2026-12-25.parquet

Nested objects become dotted columns (``pairs.BTCUSDT.price``). A column keeps
the type it had when first seen. Values that do not fit are kept as JSON in
``_extra``, so nothing is silently lost or converted.
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import re
import time
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from . import daylog
from .atomic import read_json, write_json

logger = logging.getLogger(__name__)

MAX_COLUMNS = 200
MAX_DEPTH = 3
BATCH = 20000
FORMAT = 1
ARROW = {"number": pa.float64(), "text": pa.string(), "flag": pa.bool_()}
# A leading underscore marks a backup or scratch folder, not a stream.
_STREAM = re.compile(r"[a-z0-9][a-z0-9_]*")
SKIP = {"models", "research", "evidence", "push", "kp_benchmark", "open_predictions", "controls", "snapshots"}


def _kind(value: object) -> str | None:
    if isinstance(value, bool):
        return "flag"
    if isinstance(value, (int, float)):
        # A float64 column cannot hold every larger integer exactly.
        return "number" if math.isfinite(value) and abs(value) <= 2 ** 53 else None
    return "text" if isinstance(value, str) else None


def flatten(record: dict, prefix: str = "", depth: int = 1) -> dict[str, object]:
    flat: dict[str, object] = {}
    for key, value in record.items():
        name = f"{prefix}{key}"
        if isinstance(value, dict) and value and depth < MAX_DEPTH:
            flat.update(flatten(value, f"{name}.", depth + 1))
        elif value is not None:
            flat[name] = value
    return flat


def _split(record: dict, columns: dict[str, str]) -> dict[str, object]:
    row: dict[str, object] = {}
    extra = {}
    for name, value in flatten(record).items():
        kind = _kind(value)
        if kind and name not in columns and len(columns) < MAX_COLUMNS and name != "_extra":
            columns[name] = kind
        if kind and columns.get(name) == kind:
            row[name] = float(value) if kind == "number" else value
        else:
            extra[name] = value
    if extra:
        row["_extra"] = json.dumps(extra, ensure_ascii=False, separators=(",", ":"))
    return row


def _signature(directory: Path, start: float) -> list:
    parts = []
    for path in daylog.files_between(directory, start, start + daylog.DAY_SECONDS - 1):
        stat = path.stat()
        parts.append([path.name, stat.st_size, stat.st_mtime_ns])
    return [FORMAT, parts]


def compact_day(source: Path, target: Path, day: date, columns: dict[str, str]) -> int:
    """Write one UTC day. ``columns`` is extended with newly seen fields."""
    start = daylog.day_start(day)
    rows = [_split(record, columns)
            for record in daylog.iter_records(source, start, start + daylog.DAY_SECONDS)]
    if not rows:
        return 0
    rows.sort(key=lambda row: row["timestamp"])
    used = {name for row in rows for name in row}
    names = [name for name in columns if name in used] + (["_extra"] if "_extra" in used else [])
    schema = pa.schema([(name, ARROW[columns.get(name, "text")]) for name in names])
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_suffix(".parquet.tmp")
    try:
        with pq.ParquetWriter(temporary, schema, compression="zstd") as writer:
            for begin in range(0, len(rows), BATCH):
                writer.write_table(pa.Table.from_pylist(rows[begin:begin + BATCH], schema=schema))
        written = pq.read_metadata(temporary).num_rows
        if written != len(rows):
            raise OSError(f"{temporary}: {written} rows written, {len(rows)} expected")
        os.replace(temporary, target)
    finally:
        temporary.unlink(missing_ok=True)
    return len(rows)


def streams(logs: Path) -> list[str]:
    return sorted(path.name for path in logs.iterdir()
                  if path.is_dir() and path.name not in SKIP and _STREAM.fullmatch(path.name)
                  and daylog.all_files(path))


def compact_stream(logs: Path, store: Path, stream: str, max_days: int) -> dict:
    """Refresh changed days of one stream, newest first."""
    source, folder = logs / stream, store / stream
    manifest_path = folder / "_manifest.json"
    manifest = read_json(manifest_path, {}) or {}
    columns, days = manifest.get("columns", {}), manifest.get("days", {})
    names = {daylog.file_key(path)[0] for path in daylog.all_files(source)}
    # A file named by the old local day can hold records of its neighbours.
    candidates = sorted({date.fromordinal(day.toordinal() + step) for day in names for step in (-1, 0, 1)},
                        reverse=True)
    done = pending = rows = 0
    for day in candidates:
        key, target = day.isoformat(), folder / f"{day.isoformat()}.parquet"
        signature = _signature(source, daylog.day_start(day))
        old = days.get(key)
        if old and old["signature"] == signature and (target.exists() or not old["rows"]):
            continue
        if done >= max_days:
            pending += 1
            continue
        count = compact_day(source, target, day, columns)
        if old and old["rows"] and not count:
            logger.error("%s %s: the log lost its %d records, the stored copy is kept", stream, key, old["rows"])
            continue
        days[key] = {"rows": count, "signature": signature}
        done, rows = done + 1, rows + count
        # The manifest follows each day, so an interrupted backfill resumes.
        write_json(manifest_path, {"columns": columns, "days": days}, separators=(",", ":"))
    return {"stream": stream, "days_written": done, "days_pending": pending, "rows": rows}


def history(store: Path, stream: str, column: str, start: float, end: float, step: float,
            limit: int = 5000) -> list[dict]:
    """Mean, minimum and maximum of one numeric column in fixed time steps."""
    import duckdb

    if not _STREAM.fullmatch(stream):
        raise ValueError("unknown stream")
    if not (math.isfinite(start) and math.isfinite(end) and start < end and step > 0):
        raise ValueError("the time range is empty")
    if (end - start) / step > limit:
        raise ValueError(f"more than {limit} steps, choose a larger step")
    manifest = read_json(store / stream / "_manifest.json", {}) or {}
    if manifest.get("columns", {}).get(column) != "number":
        raise ValueError(f"{stream} has no numeric column {column}")
    first, last = daylog.utc_day(start).isoformat(), daylog.utc_day(end).isoformat()
    files = [str(store / stream / f"{day}.parquet") for day, row in sorted(manifest["days"].items())
             if row["rows"] and first <= day <= last]
    files = [path for path in files if column in pq.read_schema(path).names]
    if not files:
        return []
    quoted = '"' + column.replace('"', '""') + '"'
    with duckdb.connect() as connection:
        rows = connection.execute(
            f"SELECT ? + floor((timestamp - ?) / ?) * ? AS t, avg({quoted}), min({quoted}), max({quoted}), "
            f"count({quoted}) FROM read_parquet(?, union_by_name=true) "
            f"WHERE timestamp >= ? AND timestamp < ? AND {quoted} IS NOT NULL GROUP BY t ORDER BY t",
            [start, start, step, step, files, start, end]).fetchall()
    return [{"t": t, "mean": mean, "min": low, "max": high, "n": n} for t, mean, low, high, n in rows]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--logs", type=Path, default=Path("logs"))
    parser.add_argument("--store", type=Path, default=Path("store"))
    parser.add_argument("--max-days", type=int, default=10,
                        help="days written per stream in one run; older days follow in later runs")
    args = parser.parse_args()
    failed = False
    for stream in streams(args.logs):
        began = time.time()
        try:
            result = compact_stream(args.logs, args.store, stream, args.max_days)
        except (OSError, pa.ArrowException, ValueError) as error:
            # One damaged stream must not stop the others.
            failed = True
            result = {"stream": stream, "error": f"{type(error).__name__}: {error}"}
        print(json.dumps({**result, "seconds": round(time.time() - began, 1)}))
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
