"""Strange moments: unusual events of several domains close together in time.

This is a list of things to look at, not a test. Such moments also happen by
chance, so each kind carries how often it occurred in a fixed reference period
(1 June to 23 September 2026, before the frozen studies started). The report
never compares a total with chance: that is the job of the studies.

Earthquakes count at their origin time. USGS reports them about 20 minutes
later, so a moment can appear with that delay.
"""

from __future__ import annotations

import argparse
import json
import time
from collections import deque
from pathlib import Path
from typing import NamedTuple

from ...sensors.quantum_rng_sensor import VERIFIED_QUANTUM_SOURCES
from ...storage import daylog
from ...storage.atomic import write_json
from ..online.cluster_detector import source_domain
from .evidence import is_wikipedia_zero_dropout

SKIPPED = {"volcanic_activity", "wikimedia_edits"}  # weekly reports; an old name of wikipedia_edits
FILL_VALUE = -999.0
# (domains, window in seconds, days between two such moments in the reference period)
KINDS = ((5, 900, None), (5, 3600, 28.8), (4, 900, 38.3), (4, 3600, 2.9), (3, 900, 2.6))
SHOWN_DAYS = 30
HISTORY_DAYS = 120
MIN_HISTORY = 20
GLITCH_SECONDS = 900
GLITCH_DAYS = 2


class Signal(NamedTuple):
    ts: float
    domain: str
    source: str
    parameter: str
    value: float | None
    strength: float
    place: str | None


def _number(value: object) -> float | None:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def signals(records) -> list[Signal]:
    """Clean single detections in time order."""
    found = []
    for record in records:
        source, ts = record.get("sensor_source"), daylog.timestamp_of(record)
        metadata = record.get("metadata") or {}
        value = _number(record.get("value"))
        if ("cluster" in record or not isinstance(source, str) or ts is None or source in SKIPPED
                or is_wikipedia_zero_dropout(record)
                or source == "solar_wind" and value is not None and value <= FILL_VALUE
                or source == "quantum_rng" and metadata.get("measurement_source") not in VERIFIED_QUANTUM_SOURCES):
            continue
        strength = value if source == "earthquake" else abs(_number(record.get("z_score")) or 0.0)
        found.append(Signal(ts, source_domain(source), source, str(record.get("parameter") or source), value,
                            strength or 0.0, metadata.get("place")))
    return sorted(found)


def find(events: list[Signal], domains: int, window: float) -> list[tuple[float, float]]:
    """Periods in which ``domains`` different domains fall within ``window``."""
    recent: deque[Signal] = deque()
    periods: list[tuple[float, float]] = []
    for event in events:
        recent.append(event)
        while event.ts - recent[0].ts >= window:
            recent.popleft()
        if len({item.domain for item in recent}) < domains:
            continue
        if periods and event.ts - periods[-1][1] <= window:
            periods[-1] = (periods[-1][0], event.ts)
        else:
            periods.append((recent[0].ts, event.ts))
    return periods


def _rarity(kind: tuple) -> float:
    return kind[2] or 1e9


def moments(events: list[Signal]) -> list[dict]:
    """One entry per moment, under its rarest kind, newest first."""
    chosen: list[dict] = []
    for kind in sorted(KINDS, key=_rarity, reverse=True):
        for start, end in find(events, kind[0], kind[1]):
            if any(start <= other["end"] and end >= other["start"] for other in chosen):
                continue
            strongest: dict[str, Signal] = {}
            for event in events:
                if start <= event.ts <= end and (event.domain not in strongest
                                                 or event.strength > strongest[event.domain].strength):
                    strongest[event.domain] = event
            chosen.append({"start": start, "end": end, "domains": len(strongest), "window_seconds": kind[1],
                           "at_least_domains": kind[0], "usual_gap_days": kind[2],
                           "signals": [_public(event) for event in sorted(strongest.values())]})
    return sorted(chosen, key=lambda item: item["start"], reverse=True)


def glitches(events: list[Signal]) -> list[dict]:
    """Every period of three or more domains within 15 minutes, told at its fullest.

    This is the rule of the page's own list. ``moments`` instead puts each period
    under its rarest kind, which may be one with a window of an hour.
    """
    found = []
    for start, end in find(events, 3, GLITCH_SECONDS):
        inside = [event for event in events if start <= event.ts <= end]
        fullest: list[Signal] = []
        for first in range(len(inside)):
            window = [event for event in inside[first:] if event.ts - inside[first].ts < GLITCH_SECONDS]
            if len({event.domain for event in window}) > len({event.domain for event in fullest}):
                fullest = window
        strongest: dict[str, Signal] = {}
        for event in fullest:
            if event.domain not in strongest or event.strength > strongest[event.domain].strength:
                strongest[event.domain] = event
        gap = next((kind[2] for kind in KINDS if kind[1] == GLITCH_SECONDS and len(strongest) >= kind[0]), None)
        found.append({"start": start, "end": end, "domains": len(strongest), "usual_gap_days": gap,
                      "signals": [_public(event) for event in sorted(strongest.values())]})
    return found


def _public(event: Signal) -> dict:
    row = {"at": event.ts, "domain": event.domain, "source": event.source, "parameter": event.parameter,
           "value": event.value}
    return {**row, "place": event.place} if event.place else row


def most_unusual_today(events: list[Signal], now: float) -> list[dict]:
    """Signals of the last day that stood out more than any for the longest time.

    Standing out is measured against the stream's own last week, so a modest
    value after a calm week can lead. Earthquakes are compared by magnitude. A
    parameter with a short history is left out: everything there is a record.
    """
    rows = {}
    for event in events:
        if event.ts < now - daylog.DAY_SECONDS:
            continue
        earlier = [other for other in events if other.parameter == event.parameter and other.ts < event.ts]
        if len(earlier) < MIN_HISTORY:
            continue
        beaten = [other.ts for other in earlier if other.strength >= event.strength]
        days = (event.ts - (max(beaten) if beaten else earlier[0].ts)) / daylog.DAY_SECONDS
        if days >= 1 and days > rows.get(event.parameter, {}).get("most_unusual_in_days", 0):
            rows[event.parameter] = {**_public(event), "most_unusual_in_days": round(days, 1),
                                     "whole_history": not beaten}
    return sorted(rows.values(), key=lambda row: row["most_unusual_in_days"], reverse=True)[:5]


def build_report(events: list[Signal], now: float) -> dict:
    shown = moments([event for event in events if event.ts >= now - SHOWN_DAYS * daylog.DAY_SECONDS])
    today = [item for item in shown if item["end"] >= now - daylog.DAY_SECONDS]
    return {"at": now, "status": "observations_not_evidence",
            "caveat": "Moments like these also happen by chance, as often as usual_gap_days says.",
            "reference_period": ["2026-06-01", "2026-09-23"],
            "kinds": [{"at_least_domains": n, "window_seconds": window, "usual_gap_days": gap}
                      for n, window, gap in KINDS],
            "today": max(today, key=lambda item: item["usual_gap_days"] or 1e9, default=None),
            "most_unusual_today": most_unusual_today(events, now), "moments": shown[:60],
            "glitches": glitches([event for event in events if event.ts >= now - GLITCH_DAYS * daylog.DAY_SECONDS])}


def load(logs: Path, now: float, days: float = HISTORY_DAYS) -> list[Signal]:
    return signals(daylog.iter_records(logs / "anomalies", now - days * daylog.DAY_SECONDS, now + 1))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--logs", type=Path, default=Path("logs"))
    parser.add_argument("--out", type=Path, default=Path("logs/research/moments.json"))
    args = parser.parse_args()
    now = time.time()
    report = build_report(load(args.logs, now), now)
    write_json(args.out, report, separators=(",", ":"))
    print(json.dumps({"moments": len(report["moments"]), "today": bool(report["today"])}))


if __name__ == "__main__":
    main()
