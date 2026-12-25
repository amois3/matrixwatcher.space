"""Everything the public page draws, in one answer.

On the page one mark is one stored reading. ``build`` lists those readings for
the shown days, adds how well each day was covered and takes the finished
numbers out of the reports. It calculates no statistic of its own: during the
frozen study the page may show readings, never an interim test.
"""

from __future__ import annotations

import json
import math
from datetime import timedelta
from pathlib import Path

from ..analyzers.offline.day_coverage import DOMAIN_SENSORS
from ..analyzers.offline.evidence import is_wikipedia_zero_dropout
from ..analyzers.offline.prospective_multiscale import END_AT, START_AT
from ..analyzers.online.cluster_detector import source_domain
from ..storage import daylog

DOMAINS = tuple(DOMAIN_SENSORS)
# The study lasts 120 days. After it the page keeps showing the latest 120.
SHOWN_DAYS = 120
MAX_EVENTS = 12_000
FRESH_SECONDS = 7200
# NOAA writes this number where the solar wind was not measured.
NO_DATA = -9999


def _number(value: object, digits: int = 2) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        return None
    return round(float(value), digits)


class EventStore:
    """Clean detections per log file; a file is read again only when it changes."""

    def __init__(self, is_quantum):
        self._is_quantum = is_quantum
        self._files: dict[Path, tuple[tuple[int, int], list[tuple]]] = {}

    def _read(self, path: Path) -> list[tuple]:
        events = []
        for record in daylog.iter_file(path):
            source, ts = record.get("sensor_source"), daylog.timestamp_of(record)
            if ("cluster" in record or ts is None or not isinstance(source, str) or source == "wikimedia_edits"
                    or is_wikipedia_zero_dropout(record) or source_domain(source) not in DOMAINS
                    or source == "quantum_rng" and not self._is_quantum(record)
                    or source == "solar_wind" and record.get("value") == NO_DATA):
                continue
            place = (record.get("metadata") or {}).get("place")
            events.append((ts, source_domain(source), str(record.get("parameter") or source),
                           _number(record.get("value")), place if isinstance(place, str) else None))
        return events

    def between(self, folder: Path, start: float, end: float) -> list[tuple]:
        files = {}
        for path in daylog.files_between(folder, start, end):
            try:
                stat = path.stat()
            except OSError:
                continue
            signature, known = (stat.st_size, stat.st_mtime_ns), self._files.get(path)
            files[path] = known if known and known[0] == signature else (signature, self._read(path))
        self._files = files
        events = [event for _, rows in files.values() for event in rows if start <= event[0] < end]
        return sorted(events, key=lambda event: event[0])[-MAX_EVENTS:]


def day_coverage(report: dict, first_day, days: int) -> list[list[float | None]]:
    """Weakest stream of each domain per day; None means not measured yet."""
    known = report.get("days") or {}
    rows = []
    for offset in range(days):
        row = known.get((first_day + timedelta(days=offset)).isoformat(), {})
        rows.append([min(row[sensor] for sensor in sensors) if all(sensor in row for sensor in sensors) else None
                     for sensors in DOMAIN_SENSORS.values()])
    return rows


def live_values(logs: Path, now: float) -> dict:
    """Current readings named in the texts; an old one is None, not repeated as current."""
    def latest(sensor: str) -> dict:
        record = daylog.latest_record(logs / sensor, now) or {}
        ts = daylog.timestamp_of(record)
        return record if ts is not None and now - ts < FRESH_SECONDS else {}

    space, crypto = latest("space_weather"), latest("crypto")
    pairs = crypto.get("pairs") or []
    if isinstance(pairs, dict):
        pairs = [{**pair, "symbol": symbol} for symbol, pair in pairs.items() if isinstance(pair, dict)]
    prices = {pair.get("symbol"): pair.get("price") for pair in pairs if isinstance(pair, dict)}
    kp = space.get("kp_index")
    if kp is None and isinstance(space.get("geomagnetic"), dict):
        kp = space["geomagnetic"].get("kp_index")
    edits = _number(latest("wikipedia_edits").get("edits_per_sec"), 1)
    return {
        "wind": _number(latest("solar_wind").get("speed"), 0), "kp": _number(kp, 1),
        "btc": _number(crypto.get("btcusdt.price", prices.get("BTCUSDT")), 0),
        "eth": _number(crypto.get("ethusdt.price", prices.get("ETHUSDT")), 0),
        # Nobody on Earth editing means that the stream fell silent.
        "edits": edits or None,
    }


def _numbers(reports: dict, now: float) -> dict:
    """The few finished results the texts need, None where a report is missing."""
    evidence, matrix = reports.get("evidence") or {}, reports.get("matrix") or {}
    window = next((row for row in evidence.get("windows") or [] if row.get("seconds") == 900), None)
    calibration = matrix.get("calibration") or {}
    forecast, study = reports.get("forecast") or {}, reports.get("study") or {}
    benchmark = reports.get("benchmark") or {}
    pairs = [[DOMAINS.index(row["domain_a"]), DOMAINS.index(row["domain_b"]), row["observed"],
              row["null_mean"], row["p_holm"]]
             for row in matrix.get("simultaneous_pairs") or []
             if row.get("domain_a") in DOMAINS and row.get("domain_b") in DOMAINS]
    fresh = forecast.get("status") == "ok" and now - forecast.get("generated_at", 0) < FRESH_SECONDS
    return {
        "chance": window and {"since": evidence.get("period_start"), "observed": window["observed_episodes"],
                              "expected": window["null_mean_episodes"], "p": window["p_holm"]},
        "pairs": pairs,
        "physics": {key: calibration[key] for key in ("observed", "null_mean", "ratio", "detected")}
        if calibration.get("observed") else None,
        "forecast": {"storm": forecast["storm_g1_prob"], "active": forecast["active_kp4_prob"],
                     "peak": forecast["expected_peak_kp"], "kp": (forecast.get("inputs") or {}).get("kp_now"),
                     "scored": (forecast.get("live_verification") or {}).get("total_scored"),
                     "error": (forecast.get("live_verification") or {}).get("peak_kp_mae")} if fresh else None,
        "study": {"start": START_AT, "end": END_AT, "status": study.get("status"),
                  "days": study.get("complete_days")},
        "benchmark": {"end": benchmark.get("end_at"), "status": benchmark.get("status")},
        "findings": reports.get("findings") or [],
    }


def build(logs: Path, store: EventStore, reports: dict, now: float) -> dict:
    today = daylog.utc_day(now)
    first = max(daylog.utc_day(START_AT), today - timedelta(days=SHOWN_DAYS - 1))
    days, start = (today - first).days + 1, daylog.day_start(first)
    events = store.between(logs / "anomalies", start, now)
    keys = sorted({event[2] for event in events})
    index = {key: position for position, key in enumerate(keys)}
    try:
        coverage = json.loads((logs / "research" / "day-coverage.json").read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        coverage = {}
    sensors = (reports.get("coverage") or {}).get("sensors") or {}
    return {
        "version": 1, "at": now, "start": start, "days": days, "keys": keys,
        # minutes since start, domain, key, value, and the place of an earthquake
        "readings": [[round((ts - start) / 60, 1), DOMAINS.index(domain), index[key], value, *([place] if place else [])]
                     for ts, domain, key, value, place in events],
        "coverage": day_coverage(coverage, first, days),
        "live": live_values(logs, now),
        "sources": {name: [item.get("age_seconds"), item.get("status")] for name, item in sensors.items()},
        **_numbers(reports, now),
    }
