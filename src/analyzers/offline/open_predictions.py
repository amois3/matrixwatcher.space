"""Public predictions, written down before the event and scored afterwards.

    logs/open_predictions/issued.jsonl     what was predicted, never edited
    logs/open_predictions/outcomes.jsonl   what happened

Every prediction contains the hash of the one before it, so a changed or
removed line breaks the chain. The rules and model coefficients are fixed in
``research/protocols/open-predictions-v1.json``.

* storm: the live storm model, once per six hours;
* btc: will Bitcoin be more than 1.5% away in six hours, never the direction;
* aftershock: will another M4.5+ follow an M6+ within 150 km and 24 hours;
* case: suspects, links that looked odd in the summer 2026 data and may well
  be chance. They start after the frozen studies end.

The text is always the likelier of the two answers and ``chance`` belongs to
that text. Suspects are the exception: their claim is only "more often than
usual", so it is compared with the same hours of the 14 days before.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import math
import os
import random
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import requests

from ...monitoring.coverage import _issues
from ...storage import daylog
from ...storage.atomic import write_json
from . import moments
from .kp_benchmark import _kp_at, persistence
from .space_weather_model import LEDGER_PATH, _load_ledger

PROTOCOL = Path("research/protocols/open-predictions-v1.json")
USGS_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"
HOUR = 3600
STORM_MAX_AGE = 2700
PRICE_TOLERANCE = 300
USGS_SETTLE_DELAY = 6 * HOUR
GIVE_UP = 5 * 86400
MIN_FOR_SKILL = 30
CLOSED_SHOWN = 20
# Fallback when the collector configuration names no interval.
DEFAULT_INTERVAL = 300.0


def _when(ts: float) -> str:
    moment = datetime.fromtimestamp(ts, timezone.utc)
    return f"{moment:%H:%M} UTC on {moment.day} {moment:%B}"


def _sigmoid(value: float) -> float:
    return 1 / (1 + math.exp(-max(-30.0, min(30.0, value))))


# ---------------------------------------------------------------- record

def _digest(row: dict) -> str:
    return hashlib.sha256(json.dumps(row, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _append(path: Path, row: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+b") as stream:
        # A line cut by a power loss must not swallow the next one.
        if stream.tell() and (stream.seek(-1, os.SEEK_END), stream.read(1))[1] != b"\n":
            stream.write(b"\n")
        stream.write(json.dumps(row, separators=(",", ":"), ensure_ascii=False).encode() + b"\n")
        stream.flush()
        os.fsync(stream.fileno())


class Book:
    def __init__(self, folder: Path):
        self.folder = folder
        self.issued = self._read("issued.jsonl")
        self.outcomes = {row["id"]: row for row in self._read("outcomes.jsonl")}

    def _read(self, name: str) -> list[dict]:
        path = self.folder / name
        return [row for row in daylog.iter_file(path) if "id" in row] if path.exists() else []

    def seal(self) -> str | None:
        return _digest(self.issued[-1]) if self.issued else None

    def intact(self) -> bool:
        return all(row["previous"] == (_digest(self.issued[index - 1]) if index else None)
                   for index, row in enumerate(self.issued))

    def add(self, **row) -> None:
        if any(known["id"] == row["id"] for known in self.issued):
            return
        row["previous"] = self.seal()
        _append(self.folder / "issued.jsonl", row)
        self.issued.append(row)

    def settle(self, row: dict, happened: bool | None, now: float, **details) -> None:
        """``happened`` is about the event; the outcome is about the sentence."""
        outcome = {"id": row["id"], "settled_at": now, **details,
                   "outcome": None if happened is None else happened == row["says_event"]}
        _append(self.folder / "outcomes.jsonl", outcome)
        self.outcomes[row["id"]] = outcome

    def open(self, kind: str) -> list[dict]:
        return [row for row in self.issued if row["kind"] == kind and row["id"] not in self.outcomes]

    def running(self, kind: str, now: float) -> bool:
        return any(row["kind"] == kind and row["until"] > now for row in self.issued)


def _call(p_event: float, naive: float) -> dict:
    """Probabilities of the sentence for the likelier answer."""
    says = p_event >= 0.5
    return {"says_event": says, "chance": round(p_event if says else 1 - p_event, 4),
            "naive_chance": round(naive if says else 1 - naive, 4)}


# ---------------------------------------------------------------- storm

def storm(book: Book, rules: dict, version: str, logs: Path, now: float) -> None:
    ledger = {entry["issued_at"]: entry for entry in _load_ledger(logs / LEDGER_PATH.relative_to("logs"))}
    first, last = (hours * HOUR for hours in rules["window_hours"])
    for row in book.open("storm"):
        entry = ledger.get(row["made"], {})
        if entry.get("scored"):
            book.settle(row, bool(entry["actual_kp4"]), now, peak_kp=entry["actual_peak_kp"])
        elif now > row["until"] + GIVE_UP:
            book.settle(row, None, now)
    if not ledger or book.running("storm", now):
        return
    made = max(ledger)
    kp = _kp_at(logs, made)
    if not 0 <= now - made <= STORM_MAX_AGE or kp is None:
        return
    call = _call(ledger[made]["p_kp4"], persistence(kp)["p_kp4"])
    window = f"between {_when(made + first)} and {_when(made + last)}"
    text = (f"Earth's magnetic field will be disturbed (Kp {rules['kp']} or more) {window}" if call["says_event"]
            else f"Earth's magnetic field will stay below Kp {rules['kp']} {window}")
    book.add(id=f"storm-{int(made)}", kind="storm", version=version, text=text, made=made, until=made + last, **call)


# ---------------------------------------------------------------- bitcoin

def btc_price(logs: Path, ts: float) -> float | None:
    record = daylog.record_at(logs / "crypto", ts, PRICE_TOLERANCE)
    if record is None:
        return None
    pairs = record.get("pairs") or []
    if isinstance(pairs, dict):
        pairs = [{**pair, "symbol": symbol} for symbol, pair in pairs.items() if isinstance(pair, dict)]
    price = record.get("btcusdt.price") or next(
        (pair.get("price") for pair in pairs if isinstance(pair, dict) and pair.get("symbol") == "BTCUSDT"), None)
    return float(price) if isinstance(price, (int, float)) and price > 0 else None


def btc_chance(prices: list[float | None], now: float, rules: dict) -> float | None:
    """``prices`` are hourly, newest first, 169 of them."""
    moves = [abs(math.log(a / b)) if a and b else None for a, b in zip(prices, prices[1:])]
    c = rules["coefficients"]
    total = rules["intercept"]
    for hours in (6, 24, 168):
        known = [move for move in moves[:hours] if move is not None]
        if len(known) < 0.8 * hours:
            return None
        total += c[f"log_mean_move_{hours}h"] * math.log(sum(known) / len(known) + 1e-5)
    angle = now % 86400 / 86400 * 2 * math.pi
    weekend = daylog.utc_day(now).weekday() >= 5
    return _sigmoid(total + c["sin_hour"] * math.sin(angle) + c["cos_hour"] * math.cos(angle)
                    + c["weekend"] * weekend)


def btc(book: Book, rules: dict, version: str, logs: Path, now: float) -> None:
    for row in book.open("btc"):
        if now < row["until"] + PRICE_TOLERANCE:
            continue
        price = btc_price(logs, row["until"])
        if price is None:
            book.settle(row, None, now)
        else:
            book.settle(row, abs(price / row["price"] - 1) >= rules["move"], now, price=price)
    if book.running("btc", now):
        return
    prices = [btc_price(logs, now - hour * HOUR) for hour in range(169)]
    chance = btc_chance(prices, now, rules)
    if chance is None or prices[0] is None:
        return
    until = now + rules["hours"] * HOUR
    call = _call(chance, rules["base_rate"])
    move = f"{rules['move']:.1%}"
    text = f"At {_when(until)}, Bitcoin will be " + (
        f"at least {move} away from ${prices[0]:,.0f}" if call["says_event"] else f"within {move} of ${prices[0]:,.0f}")
    book.add(id=f"btc-{int(now)}", kind="btc", version=version, text=text, made=now, until=until,
             price=prices[0], **call)


# ---------------------------------------------------------------- aftershocks

def fetch_quakes(now: float, days: int = 8) -> list[dict]:
    response = requests.get(USGS_URL, timeout=60, params={
        "format": "csv", "minmagnitude": 4.5, "orderby": "time-asc",
        "starttime": datetime.fromtimestamp(now - days * 86400, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")})
    response.raise_for_status()
    return [{"id": row["id"], "ts": datetime.fromisoformat(row["time"].replace("Z", "+00:00")).timestamp(),
             "mag": float(row["mag"]), "depth": float(row["depth"] or 0), "lat": float(row["latitude"]),
             "lon": float(row["longitude"]), "place": row["place"] or "an unnamed place"}
            for row in csv.DictReader(io.StringIO(response.text))
            if row.get("type") == "earthquake" and row.get("mag")]


def distance_km(a: dict, b: dict) -> float:
    lat1, lon1, lat2, lon2 = map(math.radians, (a["lat"], a["lon"], b["lat"], b["lon"]))
    h = (math.sin((lat2 - lat1) / 2) ** 2
         + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2)
    return 2 * 6371 * math.asin(min(1.0, math.sqrt(h)))


def _same(a: dict, b: dict) -> bool:
    """USGS can rename and slightly move an event while it is being reviewed."""
    return a["id"] == b["id"] or abs(a["ts"] - b["ts"]) < 30 and distance_km(a, b) < 150


def _nearby(main: dict, quakes: list[dict], start: float, end: float, radius: float) -> list[dict]:
    return [quake for quake in quakes if start < quake["ts"] < end and not _same(main, quake)
            and distance_km(main, quake) <= radius]


def aftershock_chance(main: dict, quakes: list[dict], now: float, rules: dict) -> float:
    so_far = len(_nearby(main, quakes, main["ts"], now, rules["radius_km"]))
    c = rules["coefficients"]
    return _sigmoid(rules["intercept"] + c["magnitude_above_6"] * (main["mag"] - 6)
                    + c["depth_100km"] * min(max(main["depth"], 0), 300) / 100
                    + c["log_delay_hours"] * math.log((now - main["ts"]) / HOUR)
                    + c["log_aftershocks_so_far"] * math.log1p(so_far))


def aftershock(book: Book, rules: dict, version: str, quakes: list[dict], now: float) -> None:
    for row in book.open("aftershock"):
        if now < row["until"] + USGS_SETTLE_DELAY:
            continue
        if now > row["until"] + GIVE_UP:
            book.settle(row, None, now)
            continue
        found = _nearby(row["quake"], quakes, row["made"], row["until"], rules["radius_km"])
        book.settle(row, bool(found), now, quakes=len(found))
    known = [row["quake"] for row in book.issued if row["kind"] == "aftershock"]
    for main in quakes:
        delay = (now - main["ts"]) / 60
        if (main["mag"] < rules["main_magnitude"] or any(_same(main, quake) for quake in known)
                or not rules["min_delay_minutes"] <= delay <= rules["max_delay_minutes"]):
            continue
        until = now + rules["hours"] * HOUR
        call = _call(aftershock_chance(main, quakes, now, rules), rules["base_rate"])
        where = (f"magnitude {rules['magnitude']} or more will strike within {rules['radius_km']} km of the "
                 f"M{main['mag']:.1f} earthquake ({main['place']}) by {_when(until)}")
        book.add(id=f"aftershock-{main['id']}", kind="aftershock", version=version, made=now, until=until,
                 text=("Another earthquake of " if call["says_event"] else "No other earthquake of ") + where,
                 quake=main, **call)


# ---------------------------------------------------------------- suspects

def episodes(events: list[moments.Signal], domain: str, gap: float) -> list[float]:
    starts, last = [], None
    for event in events:
        if event.domain != domain:
            continue
        if last is None or event.ts - last > gap:
            starts.append(event.ts)
        last = event.ts
    return starts


def poll_share(logs: Path, streams: list[str], config: dict, start: float, end: float) -> float:
    """Share of the planned usable readings, for the weakest stream."""
    shares = []
    for stream in streams:
        interval = float(config.get("sensors", {}).get(stream, {}).get("interval_seconds", DEFAULT_INTERVAL))
        usable = sum(not _issues(stream, record) for record in daylog.iter_records(logs / stream, start, end))
        shares.append(usable * interval / (end - start))
    return min(shares)


def cases(book: Book, rules: dict, version: str, logs: Path, config: dict, now: float) -> None:
    if now < datetime.fromisoformat(rules["start_at"].replace("Z", "+00:00")).timestamp():
        return
    low, high = rules["window_seconds"]
    events = moments.load(logs, now, rules["control_days"] + 3)
    for suspect in rules["suspects"]:
        source = episodes(events, suspect["source"], rules["episode_gap_seconds"])
        target = episodes(events, suspect["target"], rules["episode_gap_seconds"])

        def seen(begin: float) -> bool:
            return any(begin + low <= ts < begin + high for ts in target)

        for row in book.open("case"):
            if row["case"] != suspect["id"] or now < row["until"] + 900:
                continue
            if now > row["until"] + 2 * 86400:
                book.settle(row, None, now)
                continue
            begin = row["trigger_at"]
            # Hits need the same data quality as misses, or outages would favour the claim.
            covered = poll_share(logs, suspect["target_streams"], config, begin + low,
                                 begin + high) >= rules["min_poll_share"]
            book.settle(row, seen(begin) if covered else None, now)
        if not source or not now - low < source[-1] <= now:
            continue
        begin = source[-1]
        usual = sum(seen(begin - day * 86400) for day in range(1, rules["control_days"] + 1)) / rules["control_days"]
        # The summer rate, pulled towards chance as if 20 ordinary cases had been added.
        base = suspect["summer_expected"] / suspect["summer_events"]
        chance = (suspect["summer_seen"] + 20 * base) / (suspect["summer_events"] + 20)
        book.add(id=f"{suspect['id']}-{int(begin)}", kind="case", case=suspect["id"], version=version,
                 text=f"{suspect['claim']} between {_when(begin + low)} and {_when(begin + high)}",
                 trigger_at=begin, made=now, until=begin + high, says_event=True,
                 chance=round(chance, 4), naive_chance=round(usual, 4))


def _excess_above_zero(rows: list[tuple[float, float]], seed: int = 20270124) -> bool:
    """One-sided 95% bootstrap over three-day blocks, because days are alike."""
    blocks: dict[int, list[float]] = defaultdict(list)
    for ts, excess in rows:
        blocks[int(ts // (3 * 86400))].append(excess)
    groups, rng = list(blocks.values()), random.Random(seed)
    means = []
    for _ in range(4000):
        sample = [value for group in rng.choices(groups, k=len(groups)) for value in group]
        means.append(sum(sample) / len(sample))
    return sorted(means)[200] > 0


def case_report(book: Book, rules: dict, now: float) -> list[dict]:
    start = datetime.fromisoformat(rules["start_at"].replace("Z", "+00:00")).timestamp()
    report = []
    for suspect in rules["suspects"]:
        rows = [(row, book.outcomes[row["id"]]["outcome"]) for row in book.issued
                if row.get("case") == suspect["id"] and book.outcomes.get(row["id"], {}).get("outcome") is not None]
        judged = rows[:rules["verdict_after"]]
        status = "waiting" if now < start else "open"
        if len(judged) == rules["verdict_after"]:
            excess = [(row["made"], outcome - row["naive_chance"]) for row, outcome in judged]
            status = "needs_replication" if _excess_above_zero(excess) else "cleared"
        report.append({"id": suspect["id"], "title": suspect["title"], "status": status, "starts": start,
                       "seen": len(rows), "came_true": sum(outcome for _, outcome in rows),
                       "expected": round(sum(row["naive_chance"] for row, _ in rows), 1),
                       "verdict_after": rules["verdict_after"],
                       "summer": {"events": suspect["summer_events"], "came_true": suspect["summer_seen"],
                                  "expected": suspect["summer_expected"]}})
    return report


# ---------------------------------------------------------------- report

def score(rows: list[tuple[dict, bool]]) -> dict:
    n = len(rows)
    ours = sum((row["chance"] - outcome) ** 2 for row, outcome in rows)
    naive = sum((row["naive_chance"] - outcome) ** 2 for row, outcome in rows)
    return {"checked": n, "hits": sum((row["chance"] >= 0.5) == outcome for row, outcome in rows),
            "brier": round(ours / n, 4) if n else None,
            "naive_hits": sum((row["naive_chance"] >= 0.5) == outcome for row, outcome in rows),
            "naive_brier": round(naive / n, 4) if n else None,
            "skill": round(1 - ours / naive, 3) if n >= MIN_FOR_SKILL and naive else None}


def _row(row: dict, outcome: dict | None) -> dict:
    result = {key: row[key] for key in ("id", "kind", "text", "chance", "naive_chance", "made", "until")}
    result["outcome"] = outcome["outcome"] if outcome else None
    return {**result, "void": True} if outcome and outcome["outcome"] is None else result


def build_report(book: Book, protocol: dict, now: float, errors: list[str]) -> dict:
    settled: dict[str, list] = {kind: [] for kind in ("storm", "aftershock", "btc")}
    for row in book.issued:
        outcome = book.outcomes.get(row["id"], {}).get("outcome")
        if outcome is not None and row["kind"] in settled:
            settled[row["kind"]].append((row, outcome))
    closed = sorted((row for row in book.issued if row["id"] in book.outcomes),
                    key=lambda row: book.outcomes[row["id"]]["settled_at"], reverse=True)
    return {"at": now, "version": protocol["version"], "status": "running",
            "score": {kind: score(rows) for kind, rows in settled.items()},
            "open": [_row(row, None) for row in book.issued if row["id"] not in book.outcomes],
            "closed": [_row(row, book.outcomes[row["id"]]) for row in closed[:CLOSED_SHOWN]],
            "cases": case_report(book, protocol["cases"], now),
            "made": len(book.issued), "seal": book.seal(), "unchanged": book.intact(), "errors": errors}


def run(logs: Path, protocol: dict, config: dict, now: float, quakes=fetch_quakes) -> dict:
    book, version, errors = Book(logs / "open_predictions"), protocol["version"], []
    storm(book, protocol["storm"], version, logs, now)
    btc(book, protocol["btc"], version, logs, now)
    try:
        aftershock(book, protocol["aftershock"], version, quakes(now), now)
    except (requests.RequestException, ValueError, KeyError) as error:
        errors.append(f"earthquake catalog: {type(error).__name__}")
    cases(book, protocol["cases"], version, logs, config, now)
    return build_report(book, protocol, now, errors)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--logs", type=Path, default=Path("logs"))
    parser.add_argument("--config", type=Path, default=Path("config.json"))
    parser.add_argument("--out", type=Path, default=Path("logs/research/predictions.json"))
    args = parser.parse_args()
    protocol = json.loads(PROTOCOL.read_text(encoding="utf-8"))
    config = json.loads(args.config.read_text(encoding="utf-8"))
    report = run(args.logs, protocol, config, time.time())
    write_json(args.out, report, separators=(",", ":"))
    print(json.dumps({"open": len(report["open"]), "made": report["made"], "unchanged": report["unchanged"],
                      "errors": report["errors"]}))


if __name__ == "__main__":
    main()
