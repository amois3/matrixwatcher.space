"""How much of every finished day each source really covered.

The observation atlas holds 30 days. The public site shows every day of the
study, so this job keeps one small number per source and day and measures a
finished day only once. A day that has not been measured is left out, which is
not the same as a day without data (0.0).
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import timedelta
from pathlib import Path

from ...storage import daylog
from ...storage.atomic import read_json, write_json
from .quality_atlas import scan_day

VERSION = 1
# Streams whose silence would hide a domain. Weekly volcano bulletins and the
# context feeds cannot leave a visible hole.
DOMAIN_SENSORS = {
    "heliophysics": ("solar_activity", "solar_wind", "space_weather"),
    "geophysics": ("earthquake",),
    "atmosphere": ("weather",),
    "quantum": ("quantum_rng",),
    "markets": ("crypto",),
    "blockchain": ("blockchain",),
    "human_activity": ("news", "wikipedia_edits"),
}
SENSORS = tuple(sensor for sensors in DOMAIN_SENSORS.values() for sensor in sensors)


def update(logs: Path, config: dict, previous: dict | None = None, days: int = 125,
           now: float | None = None) -> dict:
    """Add the finished days that are still missing; keep the measured ones."""
    now = time.time() if now is None else now
    today = daylog.utc_day(now)
    known = (previous or {}).get("days", {}) if (previous or {}).get("version") == VERSION else {}
    result = {}
    for offset in range(days, 0, -1):
        day = today - timedelta(days=offset)
        row = dict(known.get(day.isoformat(), {}))
        for sensor in SENSORS:
            if sensor in row:
                continue
            settings = config.get("sensors", {}).get(sensor, {})
            interval = max(1.0, float(settings.get("interval_seconds", 300)))
            path = logs / sensor / f"{day.isoformat()}.jsonl"
            row[sensor] = round(scan_day(path, sensor, interval, daylog.day_start(day))["poll_coverage"], 2)
        result[day.isoformat()] = row
    return {"version": VERSION, "generated_at": now, "days": result}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--logs", type=Path, default=Path("logs"))
    parser.add_argument("--config", type=Path, default=Path("config.json"))
    parser.add_argument("--out", type=Path, default=Path("logs/research/day-coverage.json"))
    args = parser.parse_args()
    # Without the intervals every number would be wrong, and wrong numbers are kept.
    config = json.loads(args.config.read_text(encoding="utf-8"))
    report = update(args.logs, config, read_json(args.out, {}))
    args.out.parent.mkdir(parents=True, exist_ok=True)
    write_json(args.out, report, separators=(",", ":"))
    print(json.dumps({"days": len(report["days"])}))


if __name__ == "__main__":
    main()
