"""One-year coincidence study with a single main test, frozen before it starts.

The rules live in ``research/protocols/coincidence-v3.json``. While that file
says ``draft`` nothing is counted. ``freeze`` fixes the start date and the
fingerprints of the rules and of the code that detects and counts anomalies.
Later changes to any of these files are then listed in every report.

The control rotates each domain's whole days among its own usable days of the
same month and the same kind (working day or weekend). That keeps bursts, time
of day and the weekly rhythm, and breaks only the alignment between domains.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import random
import time
from collections import Counter, defaultdict
from datetime import date, timedelta
from pathlib import Path

from ...sensors.quantum_rng_sensor import VERIFIED_QUANTUM_SOURCES
from ...storage import daylog
from ...storage.atomic import read_json, write_json
from .evidence import count_episodes, is_wikipedia_zero_dropout
from .quality_atlas import scan_day

PROTOCOL = Path("research/protocols/coincidence-v3.json")
FINGERPRINTED = (
    "src/analyzers/offline/coincidence_year.py",
    "src/analyzers/offline/evidence.py",
    "src/analyzers/offline/quality_atlas.py",
    "src/analyzers/online/hybrid_detector.py",
    "src/analyzers/online/threshold_detector.py",
    "src/analyzers/online/anomaly_detector.py",
    "src/storage/daylog.py",
)
Event = tuple[float, str]
Days = dict[str, set[date]]


def rules_hash(protocol: dict) -> str:
    return hashlib.sha256(json.dumps(protocol["rules"], sort_keys=True).encode()).hexdigest()


def code_hashes(root: Path) -> dict[str, str]:
    return {name: hashlib.sha256((root / name).read_bytes()).hexdigest() for name in FINGERPRINTED}


def freeze(protocol: dict, start_day: date, root: Path, now: float) -> dict:
    if protocol["status"] != "draft":
        raise ValueError("the protocol is already frozen; a change needs a new version")
    start = daylog.day_start(start_day)
    if start <= now:
        raise ValueError("the study must start after it is frozen")
    return {**protocol, "status": "frozen", "frozen_at": now, "start_day": start_day.isoformat(),
            "end_day": (start_day + timedelta(days=protocol["rules"]["days"])).isoformat(),
            "rules_sha256": rules_hash(protocol), "code_sha256": code_hashes(root)}


def deviations(protocol: dict, root: Path) -> list[str]:
    changed = [] if rules_hash(protocol) == protocol["rules_sha256"] else ["rules"]
    for name, expected in protocol["code_sha256"].items():
        path = root / name
        if not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != expected:
            changed.append(name)
    return changed


def usable_days(logs: Path, config: dict, rules: dict, first: date) -> Days:
    """Days on which every source of a domain delivered enough usable polls."""
    result = {}
    for domain, sources in rules["domains"].items():
        good = {first + timedelta(days=offset) for offset in range(rules["days"])}
        for source in sources:
            interval = float(config.get("sensors", {}).get(source, {}).get("interval_seconds", 300))
            good = {day for day in good if scan_day(
                logs / source / f"{day.isoformat()}.jsonl", source, interval,
                daylog.day_start(day))["poll_coverage"] >= rules["min_daily_poll_coverage"]}
        result[domain] = good
    return result


def study_events(records, rules: dict, start: float, end: float) -> tuple[list[Event], dict]:
    domain_of = {source: domain for domain, sources in rules["domains"].items() for source in sources}
    events, excluded = [], Counter()
    for record in records:
        domain = domain_of.get(record.get("sensor_source"))
        if "cluster" in record or domain is None:
            continue
        ts = daylog.timestamp_of(record, "observed_at")
        if ts is None:
            excluded["no_observation_time"] += 1
            continue
        in_period = start <= ts < end
        if domain == "quantum" and (record.get("metadata") or {}).get(
                "measurement_source") not in VERIFIED_QUANTUM_SOURCES:
            excluded["unverified_quantum"] += in_period
            continue
        if is_wikipedia_zero_dropout(record):
            excluded["wikipedia_dropout"] += in_period
            continue
        if record["sensor_source"] == "earthquake":
            # USGS reports a quake about 20 minutes later. Its own time counts,
            # or nine of ten would be placed wrongly or lost.
            origin = daylog.timestamp_of(record, "source_event_at")
            if origin is None or not 0 <= ts - origin <= rules["max_earthquake_delay_seconds"]:
                excluded["late_earthquake"] += in_period
                continue
            ts = origin
        if start <= ts < end:
            events.append((ts, domain))
    return sorted(events), {reason: count for reason, count in excluded.items() if count}


def _group(domain: str, day: date) -> tuple:
    return domain, day.year, day.month, day.weekday() >= 5


def rotation_groups(days: Days, minimum: int) -> dict[tuple, list[date]]:
    groups: dict[tuple, list[date]] = defaultdict(list)
    for domain, good in days.items():
        for day in sorted(good):
            groups[_group(domain, day)].append(day)
    return {key: group for key, group in groups.items() if len(group) >= minimum}


def rotate(events: list[Event], groups: dict[tuple, list[date]], rng: random.Random) -> list[Event]:
    move = {}
    for (domain, *_), group in groups.items():
        offset = rng.randrange(len(group))
        for index, day in enumerate(group):
            target = group[(index + offset) % len(group)]
            move[domain, day] = daylog.day_start(target) - daylog.day_start(day)
    return sorted((ts + move[domain, daylog.utc_day(ts)], domain) for ts, domain in events)


def analyse(events: list[Event], days: Days, rules: dict) -> dict:
    usable = {domain: good for domain, good in days.items() if len(good) >= rules["min_usable_days"]}
    groups = rotation_groups(usable, rules["min_days_to_rotate"])
    kept = [(ts, domain) for ts, domain in events
            if daylog.utc_day(ts) in usable.get(domain, ()) and _group(domain, daylog.utc_day(ts)) in groups]
    coverage = {domain: len(good) for domain, good in days.items()}
    domains = sorted({domain for _, domain in kept})
    if len(domains) < 3:
        return {"status": "no_test_insufficient_coverage", "usable_days": coverage, "domains": domains}
    windows = [rules["main_window_seconds"], *rules["other_windows_seconds"]]
    observed = [count_episodes(kept, window) for window in windows]
    null: list[list[int]] = [[] for _ in windows]
    rng = random.Random(rules["seed"])
    for _ in range(rules["iterations"]):
        shifted = rotate(kept, groups, rng)
        for index, window in enumerate(windows):
            null[index].append(count_episodes(shifted, window))
    rows = []
    for index, window in enumerate(windows):
        p = (1 + sum(value >= observed[index] for value in null[index])) / (rules["iterations"] + 1)
        rows.append({"seconds": window, "role": "main" if index == 0 else "descriptive",
                     "observed": observed[index],
                     "expected_by_chance": round(sum(null[index]) / rules["iterations"], 2),
                     "p_value": round(p, 4)})
    return {"status": "final_excess_needs_replication" if rows[0]["p_value"] < rules["alpha"]
            else "final_no_excess_found",
            "usable_days": coverage, "domains": domains, "events": len(kept), "windows": rows}


def build_report(protocol: dict, logs: Path, config: dict, root: Path, now: float, final_path: Path) -> dict:
    report = {"version": protocol["version"], "generated_at": now, "rules": protocol["rules"]}
    if protocol["status"] == "draft":
        return {**report, "status": "draft_not_started"}
    first = date.fromisoformat(protocol["start_day"])
    start = daylog.day_start(first)
    end = start + protocol["rules"]["days"] * daylog.DAY_SECONDS
    report.update(start_at=start, end_at=end, rules_sha256=protocol["rules_sha256"],
                  registration_url=protocol.get("registration_url"),
                  changed_since_freeze=deviations(protocol, root))
    if now < start:
        return {**report, "status": "frozen_waiting_for_start"}
    # Late earthquake reports still belong to the last day.
    if now < end + protocol["rules"]["max_earthquake_delay_seconds"] + 3600:
        return {**report, "status": "collecting_no_interim_test",
                "complete_days": int((now - start) // daylog.DAY_SECONDS)}
    if final_path.exists():
        final = read_json(final_path)
        if final is None:
            raise RuntimeError(f"{final_path} is damaged; restore it from a backup")
        return final
    # An anomaly can carry an event time from before it was observed.
    records = daylog.iter_records(logs / "anomalies", start - daylog.DAY_SECONDS,
                                  end + daylog.DAY_SECONDS)
    events, excluded = study_events(records, protocol["rules"], start, end)
    result = analyse(events, usable_days(logs, config, protocol["rules"], first), protocol["rules"])
    report.update(status=result["status"], excluded_records=excluded, analysis=result)
    write_json(final_path, report, separators=(",", ":"))
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["report", "freeze"], nargs="?", default="report")
    parser.add_argument("--start", type=date.fromisoformat, help="first UTC day of the study, for freeze")
    parser.add_argument("--logs", type=Path, default=Path("logs"))
    parser.add_argument("--config", type=Path, default=Path("config.json"))
    parser.add_argument("--out", type=Path, default=Path("logs/research/coincidence-year.json"))
    args = parser.parse_args()
    protocol, root = json.loads(PROTOCOL.read_text(encoding="utf-8")), Path(".")
    if args.command == "freeze":
        if args.start is None:
            parser.error("freeze needs --start YYYY-MM-DD")
        frozen = freeze(protocol, args.start, root, time.time())
        write_json(PROTOCOL, frozen, indent=2, ensure_ascii=False)
        print(json.dumps({key: frozen[key] for key in ("status", "start_day", "end_day", "rules_sha256")}))
        return
    config = json.loads(args.config.read_text(encoding="utf-8")) if protocol["status"] == "frozen" else {}
    report = build_report(protocol, args.logs, config, root, time.time(),
                          args.out.with_name("coincidence-year-final.json"))
    write_json(args.out, report, separators=(",", ":"))
    print(json.dumps({"version": report["version"], "status": report["status"]}))


if __name__ == "__main__":
    main()
