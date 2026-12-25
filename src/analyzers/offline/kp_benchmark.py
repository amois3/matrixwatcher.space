"""Score the storm forecast against two rivals on the same future hours.

The live ledger compares the model with a constant base rate. Kp changes
slowly, so that is an easy opponent. This benchmark adds:

* persistence: a frozen rule that sees nothing but the current Kp;
* NOAA: the public three-day Kp forecast that was available when the model
  issued its own. NOAA overwrites that file, so every version is archived here.

Rival forecasts are stored when the model issues one, before the outcome is
known, and are never rewritten. Forecasts overlap, so uncertainty comes from
resampling whole three-day blocks. No verdict is given before the fixed end.
"""

from __future__ import annotations

import argparse
import json
import math
import random
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import requests

from ...storage import daylog
from ...storage.atomic import write_json
from .space_weather_model import LEDGER_PATH, _extract_kp, _load_ledger

NOAA_URL = "https://services.swpc.noaa.gov/products/noaa-planetary-k-index-forecast.json"
VERSION = "kp-benchmark-v1"
DURATION_DAYS = 90
BLOCK_SECONDS = 3 * 86400
MIN_BLOCKS = 20
HORIZON = (3600, 6 * 3600)
NOAA_BIN = 3 * 3600
MAX_ARCHIVE_AGE = 3 * 3600
MAX_KP_AGE = 1800
# A forecast counts only if its rivals were stored before its target window.
MAX_PAIR_DELAY = 3600
BOOTSTRAP = 2000
SEED = 20261225

# Frozen before the benchmark starts. Fitted on the public hourly dataset,
# 2026-06-01 to 2026-12-09 (4,216 hours): peak Kp in the next 1-6 hours, and
# the share of hours that reached Kp 4 / Kp 5, given the current rounded Kp.
PERSISTENCE_PEAK = (0.7689, 0.9938)
PERSISTENCE_KP4 = (0.0064, 0.0248, 0.1010, 0.2139, 0.4803, 0.7283, 0.7300)
PERSISTENCE_KP5 = (0.0005, 0.0024, 0.0157, 0.0475, 0.1044, 0.3902, 0.7176)


def _number(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        return None
    return float(value)


def parse_noaa(payload: object) -> list[list[float]]:
    """Return [bin start, Kp] for every bin NOAA has not marked as observed."""
    rows = []
    for item in payload if isinstance(payload, list) else []:
        if not isinstance(item, dict) or item.get("observed") not in ("estimated", "predicted"):
            continue
        kp = _number(item.get("kp"))
        try:
            start = datetime.fromisoformat(str(item.get("time_tag")).replace("Z", "+00:00"))
        except ValueError:
            continue
        if kp is None or not 0 <= kp <= 9:
            continue
        if start.tzinfo is None:
            start = start.replace(tzinfo=timezone.utc)
        rows.append([start.timestamp(), kp])
    return sorted(rows)


def _append(path: Path, record: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(record, separators=(",", ":")) + "\n")


def archive_noaa(path: Path, payload: object, now: float) -> bool:
    """Store a new NOAA version, or hourly proof that the old one still stands."""
    rows = parse_noaa(payload)
    if not rows:
        raise ValueError("NOAA forecast file has no usable forecast rows")
    last = next(iter(daylog.tail_records(path)), None) if path.exists() else None
    if last and last.get("rows") == rows and now - last["fetched_at"] < 3600:
        return False
    _append(path, {"fetched_at": round(now, 1), "rows": rows})
    return True


def noaa_peak(rows: list[list[float]], issued: float) -> float | None:
    """Highest forecast Kp among bins covering at least half a bin of the window."""
    begin, end = issued + HORIZON[0], issued + HORIZON[1]
    values, covered = [], 0.0
    for start, kp in rows:
        overlap = min(end, start + NOAA_BIN) - max(begin, start)
        if overlap > 0:
            covered += overlap
            if overlap >= NOAA_BIN / 2:
                values.append(kp)
    return max(values) if values and covered >= 0.8 * (end - begin) else None


def persistence(kp_now: float) -> dict[str, float]:
    index = min(6, max(0, math.floor(kp_now + 0.5)))
    slope, intercept = PERSISTENCE_PEAK
    return {"peak": round(min(9.0, slope * kp_now + intercept), 3),
            "p_kp4": PERSISTENCE_KP4[index], "p_kp5": PERSISTENCE_KP5[index]}


def _kp_at(logs: Path, issued: float) -> float | None:
    latest = None
    for record in daylog.iter_records(logs / "space_weather", issued - MAX_KP_AGE, issued + 1):
        kp = _extract_kp(record)
        if kp is not None and (latest is None or record["timestamp"] >= latest[0]):
            latest = (record["timestamp"], kp)
    return latest[1] if latest else None


def store_pairs(logs: Path, ledger: list[dict], archive: Path, pairs: Path, now: float) -> int:
    """Attach both rivals to every model forecast whose window has not begun."""
    known = {entry.get("issued_at") for entry in daylog.iter_file(pairs)} if pairs.exists() else set()
    versions = [r for r in daylog.tail_records(archive) if _number(r.get("fetched_at"))]
    added = 0
    for entry in ledger:
        issued = entry["issued_at"]
        if issued in known or not 0 <= now - issued < MAX_PAIR_DELAY:
            continue
        version = next((r for r in versions if issued - MAX_ARCHIVE_AGE <= r["fetched_at"] <= issued), None)
        kp_now = _kp_at(logs, issued)
        if version is None or kp_now is None:
            continue
        peak = noaa_peak(version["rows"], issued)
        if peak is None:
            continue
        _append(pairs, {"issued_at": issued, "stored_at": round(now, 1), "kp_now": kp_now,
                        "noaa_fetched_at": version["fetched_at"], "noaa_peak": peak,
                        "persistence": persistence(kp_now)})
        added += 1
    return added


def _blocks(rows: list[tuple[float, float]]) -> list[tuple[float, int]]:
    grouped: dict[int, list[float]] = defaultdict(list)
    for issued, value in rows:
        grouped[int(issued // BLOCK_SECONDS)].append(value)
    return [(sum(values), len(values)) for values in grouped.values()]


def compare(rows: list[tuple[float, float, float]]) -> dict:
    """Mean loss of model and rival with a block-bootstrap interval of the gap.

    ``rows`` holds (issued_at, model loss, rival loss). A positive gap means
    that the model was closer.
    """
    blocks = _blocks([(issued, rival - model) for issued, model, rival in rows])
    rng = random.Random(SEED)
    means = []
    for _ in range(BOOTSTRAP):
        sample = rng.choices(blocks, k=len(blocks))
        means.append(sum(s for s, _ in sample) / sum(n for _, n in sample))
    means.sort()
    n = len(rows)
    return {"model_loss": round(sum(r[1] for r in rows) / n, 4),
            "rival_loss": round(sum(r[2] for r in rows) / n, 4),
            "gap": round(sum(r[2] - r[1] for r in rows) / n, 4),
            "gap_95": [round(means[int(0.025 * BOOTSTRAP)], 4), round(means[int(0.975 * BOOTSTRAP) - 1], 4)]}


def _verdict(result: dict) -> str:
    low, high = result["gap_95"]
    return "model_better" if low > 0 else "rival_better" if high < 0 else "no_clear_difference"


def _yes_no(rows: list[dict], threshold: int, key) -> dict:
    counts = {"hits": 0, "misses": 0, "false_alarms": 0, "correct_quiet": 0}
    for row in rows:
        happened, called = row["actual"] >= threshold, key(row)
        counts["hits" if happened and called else "misses" if happened
               else "false_alarms" if called else "correct_quiet"] += 1
    return counts


def build_report(ledger: list[dict], archive: Path, pairs: Path, now: float) -> dict:
    first = next(daylog.iter_file(archive), None) if archive.exists() else None
    start = first["fetched_at"] if first else None
    end = start + DURATION_DAYS * 86400 if start else None
    base = {"version": VERSION, "generated_at": now, "start_at": start, "end_at": end,
            "primary": "mean absolute error of the peak Kp in the next 1-6 hours",
            "rivals": {"persistence": "frozen rule that sees only the current Kp",
                       "noaa": "NOAA forecast available when the model issued its own"},
            "caveat": "Overlapping forecasts are resampled in three-day blocks. Scores before the end date are "
                      "running totals without a verdict. The truth is the live Kp estimate, not the final index."}
    if start is None:
        return {**base, "status": "waiting_for_noaa_archive", "scored": 0}
    by_issue = {pair["issued_at"]: pair for pair in daylog.iter_file(pairs) if "issued_at" in pair} \
        if pairs.exists() else {}
    rows = []
    for entry in ledger:
        pair = by_issue.get(entry["issued_at"])
        if not (pair and entry.get("scored") and start <= entry["issued_at"] < end):
            continue
        rows.append({"at": entry["issued_at"], "actual": float(entry["actual_peak_kp"]),
                     "model_peak": entry["pred_peak_kp"], "p4": entry["p_kp4"], "p5": entry["p_kp5"], **pair})
    blocks = len({int(row["at"] // BLOCK_SECONDS) for row in rows})
    final = now >= end + HORIZON[1] + 3600
    status = "collecting_no_verdict" if not final else \
        "final" if blocks >= MIN_BLOCKS else "final_insufficient_data"
    report = {**base, "status": status, "scored": len(rows), "independent_blocks": blocks,
              "model_versions": len({e.get("model_trained_at") for e in ledger if e["issued_at"] in by_issue})}
    if not rows:
        return report

    def loss(model, rival):
        return compare([(row["at"], model(row), rival(row)) for row in rows])

    report["peak_kp_mae"] = {
        "persistence": loss(lambda r: abs(r["model_peak"] - r["actual"]),
                            lambda r: abs(r["persistence"]["peak"] - r["actual"])),
        "noaa": loss(lambda r: abs(r["model_peak"] - r["actual"]),
                     lambda r: abs(r["noaa_peak"] - r["actual"])),
    }
    for level, column in ((4, "p4"), (5, "p5")):
        name = f"p_kp{level}"
        report[f"kp{level}_brier"] = {"persistence": loss(
            lambda r, c=column, k=level: (r[c] - (r["actual"] >= k)) ** 2,
            lambda r, c=name, k=level: (r["persistence"][c] - (r["actual"] >= k)) ** 2)}
        report[f"kp{level}_calls"] = {
            "events": sum(row["actual"] >= level for row in rows),
            "model": _yes_no(rows, level, lambda r, c=column: r[c] >= 0.5),
            "noaa": _yes_no(rows, level, lambda r, k=level: r["noaa_peak"] >= k),
            "persistence": _yes_no(rows, level, lambda r, c=name: r["persistence"][c] >= 0.5)}
    if status == "final":
        report["verdict"] = {rival: _verdict(result) for rival, result in report["peak_kp_mae"].items()}
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--logs", type=Path, default=Path("logs"))
    parser.add_argument("--out", type=Path, default=Path("logs/research/kp-benchmark.json"))
    args = parser.parse_args()
    folder = args.logs / "kp_benchmark"
    archive, pairs = folder / "noaa_forecasts.jsonl", folder / "pairs.jsonl"
    error = None
    try:
        response = requests.get(NOAA_URL, timeout=20)
        response.raise_for_status()
        archive_noaa(archive, response.json(), time.time())
    except (requests.RequestException, ValueError) as problem:
        # Scoring goes on; a stale archive is rejected by its age.
        error = f"{type(problem).__name__}: {problem}"
    ledger_path = args.logs / LEDGER_PATH.relative_to("logs")
    ledger = _load_ledger(ledger_path) if ledger_path.exists() else []
    now = time.time()
    added = store_pairs(args.logs, ledger, archive, pairs, now)
    report = build_report(ledger, archive, pairs, now)
    write_json(args.out, report, separators=(",", ":"))
    print(json.dumps({"status": report["status"], "scored": report["scored"], "pairs_added": added,
                      "noaa_error": error}))
    if error:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
