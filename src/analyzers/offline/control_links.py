"""Check the lag method on links that are known to exist.

An empty result means little unless the same method finds what is really
there. Each control runs through the matching and whole-day shift used by the
Lag Lab. Definitions were chosen on June-December 2026 data, so only
their behaviour on later data counts as a fresh check.

* solar wind disturbance -> geomagnetic Kp, 1-6 hours;
* strong earthquake (M6+) -> aftershocks (M4.5+), up to 1 hour;
* geomagnetic storm -> drop in cosmic rays at Oulu (Forbush decrease), up to
  12 hours. Such drops are rare, so this one also shows the limit of the method:
  deeper drops of 2% and 3% were tried too and were too few to detect.

Aftershocks are matched event by event: merging events less than 30 minutes
apart would join them to the main shock and hide the link.

All data since the detector start are used, so rare events add up. With fewer
than 20 events on either side the answer is "too_few_events", whatever p is.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import random
import re
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

from ...storage.atomic import read_json, write_json
from .evidence import DETECTOR_EPOCH, verified_quantum_times
from .lag_lab import match_count, shifted_days, source_episodes
from .shuffle_test import load_anomalies_from_logs

NMDB_URL = "https://www.nmdb.eu/nest/draw_graph.php"
USGS_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"
STATION = "OULU"
DROP_PERCENT = 1.5
DROP_GAP = 6 * 3600
MIN_EVENTS = 20
ITERATIONS = 1000
SEED = 20261225
_ROW = re.compile(r"(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d);\s*([0-9.]+)")


def _utc(text: str) -> float:
    return datetime.fromisoformat(text.replace("Z", "")).replace(tzinfo=timezone.utc).timestamp()


def parse_nmdb(text: str) -> list[tuple[float, float]]:
    return sorted({_utc(stamp): float(value) for stamp, value in _ROW.findall(text)}.items())


def cosmic_ray_drops(hours: list[tuple[float, float]]) -> list[float]:
    """Start of each fall of at least 1.5% below the mean of the previous day."""
    drops, last = [], None
    for index, (ts, value) in enumerate(hours):
        before = [v for t, v in hours[max(0, index - 24):index] if t >= ts - 86400]
        if len(before) < 18 or value > (1 - DROP_PERCENT / 100) * sum(before) / len(before):
            continue
        if last is None or ts - last > DROP_GAP:
            drops.append(ts)
        last = ts
    return drops


def parse_quakes(text: str) -> list[tuple[float, float]]:
    return sorted((_utc(row["time"]), float(row["mag"])) for row in csv.DictReader(io.StringIO(text))
                  if row.get("type", "earthquake") == "earthquake" and row.get("mag"))


def fetch_nmdb(start: float, end: float) -> list[tuple[float, float]]:
    first, last = (datetime.fromtimestamp(ts, timezone.utc) for ts in (start, end))
    response = requests.get(NMDB_URL, timeout=60, params={
        "formchk": 1, "stations[]": STATION, "tabchoice": "1h", "dtype": "corr_for_efficiency",
        "tresolution": 60, "yunits": 0, "date_choice": "bydate", "output": "ascii",
        "start_year": first.year, "start_month": first.month, "start_day": first.day,
        "start_hour": 0, "start_min": 0, "end_year": last.year, "end_month": last.month,
        "end_day": last.day, "end_hour": last.hour, "end_min": 0})
    response.raise_for_status()
    hours = parse_nmdb(response.text)
    if not hours:
        raise ValueError("NMDB returned no hourly values")
    return [(ts, value) for ts, value in hours if start <= ts < end]


def fetch_quakes(start: float, end: float) -> list[tuple[float, float]]:
    """USGS limits one answer to 20,000 events, so the period is split by month."""
    quakes, begin = [], datetime.fromtimestamp(start, timezone.utc)
    stop = datetime.fromtimestamp(end, timezone.utc)
    while begin < stop:
        until = min(stop, begin + timedelta(days=30))
        response = requests.get(USGS_URL, timeout=60, params={
            "format": "csv", "minmagnitude": 4.5, "orderby": "time-asc",
            "starttime": begin.strftime("%Y-%m-%dT%H:%M:%S"), "endtime": until.strftime("%Y-%m-%dT%H:%M:%S")})
        response.raise_for_status()
        quakes += parse_quakes(response.text)
        begin = until
    return sorted(set(quakes))


def check_link(source: list[float], target: list[float], low: int, high: int,
               iterations: int = ITERATIONS, seed: int = SEED) -> dict:
    row = {"lag_seconds": [low, high], "source_events": len(source), "target_events": len(target)}
    if not source or not target:
        return {**row, "result": "no_events"}
    days: dict[tuple[int, int], list[int]] = defaultdict(list)
    for ts in source + target:
        moment = datetime.fromtimestamp(ts, timezone.utc)
        days[(moment.year, moment.month)].append(int(ts // 86400))
    bounds = {month: (min(values), max(values)) for month, values in days.items()}
    rng = random.Random(seed)
    observed = match_count(source, target, low, high)
    null = [match_count(source, shifted_days(target, rng, bounds), low, high) for _ in range(iterations)]
    p = (1 + sum(value >= observed for value in null)) / (iterations + 1)
    return {**row, "observed": observed, "expected_by_chance": round(sum(null) / iterations, 2),
            "p_value": round(p, 4),
            "result": "too_few_events" if min(len(source), len(target)) < MIN_EVENTS
            else "found" if p < 0.05 else "missed"}


def build_report(episodes: dict[str, list[float]], quakes: list[tuple[float, float]] | None,
                 cosmic: list[tuple[float, float]] | None, start: float, end: float,
                 iterations: int = ITERATIONS) -> dict:
    links = [{"id": "solar-wind-kp", "label": "Solar wind disturbance -> geomagnetic Kp",
              **check_link(episodes.get("solar_wind", []), episodes.get("space_weather", []),
                           3600, 21600, iterations)}]
    if quakes is None:
        links.append({"id": "aftershocks", "label": "M6+ earthquake -> aftershocks", "result": "source_unavailable"})
    else:
        links.append({"id": "aftershocks", "label": "M6+ earthquake -> aftershocks",
                      **check_link([ts for ts, mag in quakes if mag >= 6], [ts for ts, _ in quakes],
                                   60, 3600, iterations)})
    if cosmic is None:
        links.append({"id": "storm-cosmic-rays", "label": "Geomagnetic storm -> fewer cosmic rays",
                      "result": "source_unavailable"})
    else:
        links.append({"id": "storm-cosmic-rays", "label": "Geomagnetic storm -> fewer cosmic rays",
                      **check_link(episodes.get("space_weather", []), cosmic_ray_drops(cosmic), 0, 43200,
                                   iterations)})
    return {"generated_at": time.time(), "period_start": start, "period_end": end,
            "status": "method_check_not_a_discovery", "links": links,
            "found": sum(link["result"] == "found" for link in links),
            "checked": sum(link["result"] in ("found", "missed") for link in links),
            "not_enough_data": sum(link["result"] in ("too_few_events", "no_events") for link in links),
            "credits": "Cosmic rays: NMDB (www.nmdb.eu), Oulu neutron monitor, Sodankyla Geophysical "
                       "Observatory, University of Oulu. Earthquakes: USGS."}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--logs", type=Path, default=Path("logs"))
    parser.add_argument("--days", type=int,
                        help="look at the last DAYS only; the default is everything since the detector start")
    parser.add_argument("--out", type=Path, default=Path("logs/research/control-links.json"))
    args = parser.parse_args()
    end = time.time() // 86400 * 86400
    days = args.days or int((end - DETECTOR_EPOCH) // 86400) + 1
    start = max(DETECTOR_EPOCH, end - days * 86400)
    records = [r for r in load_anomalies_from_logs(str(args.logs / "anomalies"), days + 3)
               if isinstance(r.get("timestamp"), (int, float)) and r["timestamp"] < end]
    episodes = source_episodes(records, start, verified_quantum_times(args.logs, days))
    fetched, errors = {}, []
    for name, fetch in (("quakes", fetch_quakes), ("cosmic", fetch_nmdb)):
        try:
            fetched[name] = fetch(start, end)
        except (requests.RequestException, ValueError, KeyError) as error:
            fetched[name] = None
            errors.append(f"{name}: {type(error).__name__}")
    report = build_report(episodes, fetched["quakes"], fetched["cosmic"], start, end)
    sensitivity = read_json("research/protocols/coincidence-v3-power.json")
    if sensitivity:
        report["planted_coincidences"] = sensitivity
    write_json(args.out, report, separators=(",", ":"))
    print(json.dumps({"found": report["found"], "checked": report["checked"],
                      "not_enough_data": report["not_enough_data"], "errors": errors}))


if __name__ == "__main__":
    main()
