"""Pairwise cross-domain coincidence and lag matrix.

Computes an exploratory 7x7 matrix across independent observation domains:
  - simultaneous (+/- 15 minute) episode overlap
  - directed 1h-6h lag matches

Uses whole-day circular shifts restricted to each month's observed day span,
with Holm adjustment over each test family. The correction for 42 pairs multiplies the
smallest p-value by 42, so with n shifts nothing below 42 / (n + 1) can be
reported: 400 shifts could never show a link, 5,000 can. Includes the known physical link
(solar_wind -> space_weather, 1h-6h) as a calibration benchmark.
"""

from __future__ import annotations

import argparse
import bisect
import json
import random
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from ...storage.atomic import write_json
from .evidence import DETECTOR_EPOCH, _holm_adjust, domain_events, verified_quantum_times
from .lag_lab import EPISODE_GAP, match_count, shifted_days, source_episodes
from .shuffle_test import load_anomalies_from_logs

DOMAINS = (
    "heliophysics",
    "geophysics",
    "atmosphere",
    "quantum",
    "markets",
    "blockchain",
    "human_activity",
)
SIMULTANEOUS_WINDOW = 900  # +/- 15 minutes
LAG_WINDOW = (3600, 21600)  # 1h to 6h


def _collapse_episodes(times: list[float], gap: int = EPISODE_GAP) -> list[float]:
    collapsed: list[float] = []
    last = None
    for ts in sorted(times):
        if last is None or ts - last > gap:
            collapsed.append(ts)
        last = ts
    return collapsed


def _count_simultaneous(a: list[float], b: list[float], window: int) -> int:
    b_sorted = sorted(b)
    count = 0
    for ts in a:
        idx = bisect.bisect_left(b_sorted, ts - window)
        if idx < len(b_sorted) and b_sorted[idx] <= ts + window:
            count += 1
    return count


def _observed_month_bounds(episodes_map: dict[str, list[float]]) -> dict[tuple[int, int], tuple[int, int]]:
    days_by_month: dict[tuple[int, int], list[int]] = defaultdict(list)
    for times in episodes_map.values():
        for ts in times:
            dt = datetime.fromtimestamp(ts, timezone.utc)
            days_by_month[(dt.year, dt.month)].append(int(ts // 86400))
    return {key: (min(ds), max(ds)) for key, ds in days_by_month.items()}


def analyze_matrix(
    records: list[dict],
    after: float = DETECTOR_EPOCH,
    verified_quantum: set[float] | None = None,
    iterations: int = 400,
    seed: int = 20260923,
) -> dict:
    if iterations < 1:
        raise ValueError("iterations must be positive")
    events = domain_events(records, after=after, verified_quantum=verified_quantum)
    raw_by_domain: dict[str, list[float]] = defaultdict(list)
    for ts, dom in events:
        if dom in DOMAINS:
            raw_by_domain[dom].append(ts)
    episodes = {dom: _collapse_episodes(raw_by_domain.get(dom, [])) for dom in DOMAINS}
    month_bounds = _observed_month_bounds(episodes)
    rng = random.Random(seed)

    lo, hi = LAG_WINDOW
    unordered = [(d1, d2) for i, d1 in enumerate(DOMAINS) for d2 in DOMAINS[i + 1:]]
    ordered = [(d1, d2) for d1 in DOMAINS for d2 in DOMAINS if d1 != d2]
    # Counts only: keeping thousands of shifted event lists would need much memory.
    null_together: dict[tuple[str, str], list[int]] = defaultdict(list)
    null_directed: dict[tuple[str, str], list[int]] = defaultdict(list)
    for _ in range(iterations):
        shifted = {dom: shifted_days(episodes[dom], rng, month_bounds) for dom in DOMAINS}
        for d1, d2 in unordered:
            null_together[d1, d2].append(_count_simultaneous(episodes[d1], shifted[d2], SIMULTANEOUS_WINDOW))
        for d1, d2 in ordered:
            null_directed[d1, d2].append(match_count(episodes[d1], shifted[d2], lo, hi))

    simultaneous_pairs = []
    for i, d1 in enumerate(DOMAINS):
        for d2 in DOMAINS[i + 1:]:
            a, b = episodes[d1], episodes[d2]
            if not a or not b:
                simultaneous_pairs.append({
                    "domain_a": d1, "domain_b": d2,
                    "episodes_a": len(a), "episodes_b": len(b),
                    "observed": 0, "null_mean": None, "ratio": None,
                    "p_value": 1.0, "p_holm": 1.0, "power_warning": "no_episodes",
                })
                continue
            obs = _count_simultaneous(a, b, SIMULTANEOUS_WINDOW)
            null = null_together[d1, d2]
            null_mean = sum(null) / iterations
            p = (1 + sum(v >= obs for v in null)) / (iterations + 1)
            simultaneous_pairs.append({
                "domain_a": d1, "domain_b": d2,
                "episodes_a": len(a), "episodes_b": len(b),
                "observed": obs, "null_mean": round(null_mean, 2),
                "ratio": round(obs / null_mean, 2) if null_mean > 0 else None,
                "p_value": round(p, 4),
                "power_warning": "too_few_episodes" if min(len(a), len(b)) < 20 else None,
            })

    sim_holm = _holm_adjust([row["p_value"] for row in simultaneous_pairs])
    for row, adj in zip(simultaneous_pairs, sim_holm):
        row["p_holm"] = round(adj, 4)

    # Directed 1h-6h lag pairs across all ordered distinct domain pairs
    directed_pairs = []
    for d1 in DOMAINS:
        for d2 in DOMAINS:
            if d1 == d2:
                continue
            a, b = episodes[d1], episodes[d2]
            if not a or not b:
                directed_pairs.append({
                    "source_domain": d1, "target_domain": d2,
                    "observed": 0, "null_mean": None, "ratio": None,
                    "p_value": 1.0, "p_holm": 1.0, "power_warning": "no_episodes",
                })
                continue
            obs = match_count(a, b, lo, hi)
            null = null_directed[d1, d2]
            null_mean = sum(null) / iterations
            p = (1 + sum(v >= obs for v in null)) / (iterations + 1)
            directed_pairs.append({
                "source_domain": d1, "target_domain": d2,
                "observed": obs, "null_mean": round(null_mean, 2),
                "ratio": round(obs / null_mean, 2) if null_mean > 0 else None,
                "p_value": round(p, 4),
                "power_warning": "too_few_episodes" if min(len(a), len(b)) < 20 else None,
            })

    dir_holm = _holm_adjust([row["p_value"] for row in directed_pairs])
    for row, adj in zip(directed_pairs, dir_holm):
        row["p_holm"] = round(adj, 4)

    # Known physics benchmark: solar_wind -> space_weather (1h-6h)
    src_eps = source_episodes(records, after, verified_quantum or set())
    sw, kp = src_eps.get("solar_wind", []), src_eps.get("space_weather", [])
    src_bounds = _observed_month_bounds(src_eps)
    if sw and kp:
        cal_obs = match_count(sw, kp, lo, hi)
        cal_null = [match_count(sw, shifted_days(kp, rng, src_bounds), lo, hi) for _ in range(iterations)]
        cal_mean = sum(cal_null) / iterations
        cal_p = (1 + sum(v >= cal_obs for v in cal_null)) / (iterations + 1)
        calibration = {
            "source": "solar_wind", "target": "space_weather",
            "label": "Known physics: Solar Wind -> Geomagnetic Kp (1-6h)",
            "observed": cal_obs, "null_mean": round(cal_mean, 2),
            "ratio": round(cal_obs / cal_mean, 2) if cal_mean > 0 else None,
            "p_value": round(cal_p, 4),
            "detected": cal_p < 0.05 and cal_obs > cal_mean,
        }
    else:
        calibration = {
            "source": "solar_wind", "target": "space_weather",
            "label": "Known physics: Solar Wind -> Geomagnetic Kp (1-6h)",
            "observed": 0, "null_mean": None, "ratio": None,
            "p_value": 1.0, "detected": False,
        }

    return {
        "generated_at": time.time(),
        "status": "exploratory_not_validated",
        "method": "30-minute episode collapse; observed-month whole-day shifts; Holm adjustment per family",
        "domains": list(DOMAINS),
        "episodes_by_domain": {dom: len(episodes[dom]) for dom in DOMAINS},
        "simultaneous_window_seconds": SIMULTANEOUS_WINDOW,
        "lag_window_seconds": list(LAG_WINDOW),
        "iterations": iterations,
        "calibration": calibration,
        "simultaneous_pairs": simultaneous_pairs,
        "directed_pairs": directed_pairs,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--logs", type=Path, default=Path("logs/anomalies"))
    parser.add_argument("--out", type=Path, default=Path("logs/research/matrix.json"))
    parser.add_argument("--days", type=int, default=120)
    parser.add_argument("--iterations", type=int, default=5000)
    args = parser.parse_args()
    records = load_anomalies_from_logs(args.logs, args.days + 2)
    verified = verified_quantum_times(args.logs.parent, args.days)
    after = max(DETECTOR_EPOCH, time.time() - args.days * 86400)
    report = analyze_matrix(records, after=after, verified_quantum=verified, iterations=args.iterations)
    write_json(args.out, report, separators=(",", ":"))
    print(json.dumps({
        "domains": report["episodes_by_domain"],
        "calibration": report["calibration"],
    }))


if __name__ == "__main__":
    main()
