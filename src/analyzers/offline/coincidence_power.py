"""How large an excess could the coincidence study detect?

Real day profiles are drawn independently for every domain, which gives years
with real bursts and daily rhythm but no link between domains. Extra
three-domain coincidences are then planted, and the share of years in which the
count passes the 5% chance limit is the probability of detection.
"""

from __future__ import annotations

import argparse
import json
import random
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path

from ...storage import daylog
from ...storage.atomic import write_json
from .evidence import count_episodes

Profiles = dict[tuple[str, bool], list[list[float]]]


def day_profiles(events: list[tuple[float, str]], first: date, last: date) -> Profiles:
    by_day: dict[tuple[str, date], list[float]] = defaultdict(list)
    for ts, domain in events:
        day = daylog.utc_day(ts)
        by_day[domain, day].append(ts - daylog.day_start(day))
    profiles: Profiles = defaultdict(list)
    for domain in sorted({domain for _, domain in events}):
        for offset in range((last - first).days + 1):
            day = first + timedelta(days=offset)
            profiles[domain, day.weekday() >= 5].append(by_day.get((domain, day), []))
    return dict(profiles)


def synthetic(profiles: Profiles, days: int, rng: random.Random) -> list[tuple[float, str]]:
    domains = sorted({domain for domain, _ in profiles})
    events = []
    for index in range(days):
        for domain in domains:
            for offset in rng.choice(profiles[domain, index % 7 >= 5]):
                events.append((index * 86400 + offset, domain))
    return sorted(events)


def plant(events: list[tuple[float, str]], domains: list[str], count: int, days: int, window: int,
          rng: random.Random) -> list[tuple[float, str]]:
    extra = []
    for _ in range(count):
        moment = rng.uniform(0, days * 86400 - window)
        extra += [(moment + rng.uniform(0, window * 0.99), domain) for domain in rng.sample(domains, 3)]
    return sorted(events + extra)


def power(profiles: Profiles, days: int, window: int, ratios: list[float], trials: int, seed: int) -> dict:
    rng = random.Random(seed)
    domains = sorted({domain for domain, _ in profiles})
    null = sorted(count_episodes(synthetic(profiles, days, rng), window) for _ in range(trials * 2))
    mean = sum(null) / len(null)
    limit = null[int(0.95 * len(null))]
    rows = []
    for ratio in ratios:
        planted = round((ratio - 1) * mean)
        hits = sum(count_episodes(plant(synthetic(profiles, days, rng), domains, planted, days, window, rng),
                                  window) > limit for _ in range(trials))
        rows.append({"ratio": ratio, "planted": planted, "detected_share": round(hits / trials, 2)})
    return {"days": days, "window_seconds": window, "expected_by_chance": round(mean, 1), "results": rows}


def main() -> None:
    import pandas as pd

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("anomalies", type=Path, help="anomalies_clean.parquet of the public dataset")
    parser.add_argument("--first", type=date.fromisoformat, required=True)
    parser.add_argument("--last", type=date.fromisoformat, required=True)
    parser.add_argument("--trials", type=int, default=200)
    parser.add_argument("--out", type=Path, default=Path("research/protocols/coincidence-v3-power.json"))
    args = parser.parse_args()
    frame = pd.read_parquet(args.anomalies)
    frame = frame[frame["sensor_source"] != "volcanic_activity"]
    begin, end = daylog.day_start(args.first), daylog.day_start(args.last) + daylog.DAY_SECONDS
    events = sorted((float(ts), domain) for ts, domain in zip(frame["timestamp_utc"], frame["domain"])
                    if begin <= ts < end)
    profiles = day_profiles(events, args.first, args.last)
    report = {"basis": f"anomalies of the public dataset, {args.first} to {args.last}", "trials": args.trials,
              "events": len(events), "studies": [
                  power(profiles, 120, 900, [1.0, 1.25, 1.5, 2.0], args.trials, 1),
                  power(profiles, 365, 900, [1.0, 1.1, 1.2, 1.25, 1.3, 1.5], args.trials, 2),
                  power(profiles, 365, 300, [1.0, 1.25, 1.5, 2.0], args.trials, 3)]}
    write_json(args.out, report, indent=2)
    print(json.dumps(report))


if __name__ == "__main__":
    main()
