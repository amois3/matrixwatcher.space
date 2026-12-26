"""Notifications about glitches: three worlds unusual within 15 minutes.

Two tiers, as on the site: three worlds, which happens every few days, and four
or more, which is rare. Every message says what happened and how often such a
moment came in the summer of 2026, because it may well be chance.

A moment can still grow after it was announced: USGS reports an earthquake about
20 minutes late. So each one is remembered in the private push database. The
same moment is never announced twice, except once more when it becomes rare.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

REPORT = Path("logs/research/moments.json")
FRESH_SECONDS = 3 * 3600  # an older moment is not news, for example after an outage
SAME_SECONDS = 900
WORLDS = {"heliophysics": "the Sun", "geophysics": "the Earth", "atmosphere": "the weather",
          "quantum": "quantum noise", "markets": "the markets", "blockchain": "the blockchain",
          "human_activity": "people"}
COUNT = {3: "Three", 4: "Four", 5: "Five", 6: "Six", 7: "Seven"}
# The wording of web/static/site/data.js, short enough for a notification.
SAY = {
    "blockchain.any_anomalous": "an unusual rhythm of blocks", "earthquake.count": "a burst of earthquakes",
    "news.new_items_count": "a burst of news", "quantum_rng.randomness_score": "unusual quantum noise",
    "solar_activity.f107_flux": "a jump in solar radio waves",
    "solar_activity.proton_flux_10mev": "a stream of solar protons",
    "solar_activity.xray_peak_long_flux": "an X-ray flare on the Sun",
    "solar_wind.bt": "a jump in the solar wind’s magnetic field",
    "solar_wind.bz_gsm": "a turn of the solar wind’s magnetic field",
    "solar_wind.bz_south": "a southward turn of the solar wind’s magnetic field",
    "solar_wind.density": "a jump in solar wind density", "solar_wind.speed": "a jump in solar wind speed",
    "space_weather.kp_index": "a disturbed magnetic field of the Earth",
    "weather.pressure_hpa": "a sudden change of air pressure",
    "weather.temperature_celsius": "a sudden change of temperature",
}


def _joined(words: list[str]) -> str:
    return words[0] if len(words) == 1 else ", ".join(words[:-1]) + " and " + words[-1]


def describe(signal: dict) -> str:
    parameter, value = signal.get("parameter"), signal.get("value")
    if parameter == "earthquake.max_magnitude":
        place = str(signal.get("place") or "").rsplit(" of ", 1)[-1]
        size = f"a magnitude {value:.1f} earthquake" if value is not None else "a strong earthquake"
        return f"{size} near {place}" if place else size
    if parameter in ("crypto.btcusdt.price.ret3600", "crypto.ethusdt.price.ret3600"):
        coin = "Bitcoin" if "btc" in parameter else "Ether"
        if value is None:
            return f"a sharp move of {coin}"
        return f"a {abs(value):.1f}% {'fall' if value < 0 else 'rise'} of {coin} in an hour"
    if parameter == "wikipedia_edits.edits_per_sec":
        return "a lull in Wikipedia edits" if value is not None and value < 2 else "a burst of Wikipedia edits"
    return SAY.get(parameter) or f"something unusual in {WORLDS.get(signal.get('domain'), 'the data')}"


def message(glitch: dict) -> tuple[str, str]:
    worlds, gap = glitch["domains"], glitch.get("usual_gap_days")
    title = ("Déjà vu: she walked past twice" if worlds == 3
             else f"Rare glitch: {COUNT.get(worlds, str(worlds)).lower()} worlds at once")
    what = _joined([describe(signal) for signal in glitch["signals"]])
    # Round words: the page counts whole episodes, so its average differs a little.
    often = ("this never happened" if not gap else "this came every two or three days" if gap < 4
             else "this came about once a month" if 25 <= gap <= 45 else f"this came about once in {round(gap)} days")
    return title, f"{what[0].upper()}{what[1:]}, all within 15 minutes. In the summer of 2026 {often}. Glitch or chance?"


def _reported() -> list[dict] | None:
    """None when the report is missing or was written before it listed glitches."""
    try:
        found = json.loads(REPORT.read_text()).get("glitches")
    except (OSError, ValueError, AttributeError):
        return None
    return found if isinstance(found, list) else None


def announce(db: sqlite3.Connection, now: float) -> list[dict]:
    """Glitches to tell now, each with a ``key`` that stays the same while it grows."""
    found = _reported()
    if found is None:
        return []
    db.execute("""CREATE TABLE IF NOT EXISTS glitches (
        id INTEGER PRIMARY KEY, start REAL NOT NULL, end REAL NOT NULL,
        worlds INTEGER NOT NULL, muted INTEGER NOT NULL)""")
    # On the first run everything already listed is history, not news.
    first = db.execute("PRAGMA user_version").fetchone()[0] == 0
    news = []
    for glitch in sorted(found, key=lambda item: item["start"]):
        start, end, worlds = glitch["start"], glitch["end"], glitch["domains"]
        row = db.execute("""SELECT id, start, end, worlds, muted FROM glitches
            WHERE start <= ? AND end >= ? ORDER BY start LIMIT 1""",
            (end + SAME_SECONDS, start - SAME_SECONDS)).fetchone()
        if row is None:
            number = db.execute("INSERT INTO glitches (start, end, worlds, muted) VALUES (?, ?, ?, ?)",
                                (start, end, worlds, int(first))).lastrowid
            known, muted = worlds, first
        else:
            number, known, muted = row[0], max(row[3], worlds), bool(row[4])
            db.execute("UPDATE glitches SET start=?, end=?, worlds=? WHERE id=?",
                       (min(row[1], start), max(row[2], end), known, number))
        # A late correction of the data can shrink a moment: then say nothing more.
        if not muted and worlds == known and now - FRESH_SECONDS <= end <= now:
            news.append({**glitch, "key": f"glitch:{number}:{'rare' if worlds > 3 else 'three'}"})
    if first:
        db.execute("PRAGMA user_version = 1")
    return news
