"""Turn stored detector records into the short texts the API returns.

Everything here is presentation: nothing in this module decides whether a
reading is unusual. Lookups in the raw logs read a few kilobytes around the
wanted second instead of a whole day.
"""

from __future__ import annotations

import html
import re
import time
from datetime import datetime, timezone
from pathlib import Path

from src.analyzers.online.cluster_detector import source_domain
from src.monitoring.coverage import _latest_reading
from src.sensors.quantum_rng_sensor import VERIFIED_QUANTUM_SOURCES, quantum_source
from src.storage import daylog

_BC_EXPECTED = {"bitcoin": 600.0, "ethereum": 12.0}


def raw_record_at(source: str, ts, max_dt: float = 900.0) -> dict | None:
    """Raw feed record nearest ``ts`` (within ``max_dt`` seconds), or None."""
    try:
        ts = float(ts)
    except (TypeError, ValueError):
        return None
    return daylog.record_at(Path("logs") / source, ts, max_dt) if ts > 0 else None


def _strongest_quake_at(ts) -> dict:
    record = raw_record_at("earthquake", ts, 180.0) or {}
    quakes = [quake for quake in record.get("earthquakes") or [] if isinstance(quake, dict)]
    return max(quakes, key=lambda quake: quake.get("magnitude") or 0, default={})


def _earthquake_detail_at(ts) -> str:
    """Magnitude and place of the strongest quake near ``ts``: 'M4.7 · Bonin Islands, Japan region'."""
    quake = _strongest_quake_at(ts)
    magnitude = quake.get("magnitude")
    parts = [f"M{magnitude:.1f}" if isinstance(magnitude, (int, float)) else "", quake.get("place") or ""]
    return " · ".join(part for part in parts if part)


def domain_level(record: dict) -> int:
    sources = {item.get("sensor_source") for item in record.get("cluster", {}).get("anomalies", [])}
    return min(5, len({source_domain(source) for source in sources if source}))


def _flare_class(flux: float | None) -> str:
    """W/m² → NOAA flare class like 'M1.2' (X≥1e-4, M≥1e-5, C≥1e-6, B≥1e-7, else A)."""
    if flux is None or flux <= 0:
        return ""
    letter, base = ("A", 1e-8)
    for L, b in (("X", 1e-4), ("M", 1e-5), ("C", 1e-6), ("B", 1e-7), ("A", 1e-8)):
        if flux >= b:
            letter, base = L, b
            break
    return f"{letter}{flux / base:.1f}"


def _blockchain_detail_at(ts: float) -> str:
    """Which network had the irregular block and by how much: 'Bitcoin — block took 38 min (~3.8x normal)'."""
    record = raw_record_at("blockchain", ts, 300.0) or {}
    networks = record.get("networks")
    if not isinstance(networks, dict):
        return ""
    chosen, chosen_score = None, -1.0
    for nm, nd in networks.items():
        if not isinstance(nd, dict):
            continue
        dev = nd.get("interval_deviation_percent")
        anom = nd.get("interval_anomalous")
        score = dev if isinstance(dev, (int, float)) else (200.0 if anom else -1.0)
        if (anom or (isinstance(dev, (int, float)) and dev > 150)) and score > chosen_score:
            chosen_score, chosen = score, (nm, nd)
    if not chosen:
        return ""
    nm, nd = chosen
    name = nm.title()
    interval = nd.get("block_interval_sec")
    if isinstance(interval, (int, float)) and interval > 0:
        t = f"{interval / 60:.0f} min" if interval >= 120 else f"{interval:.0f}s"
        exp = _BC_EXPECTED.get(nm)
        if exp and interval / exp >= 1.3:
            return f"{name} — block took {t} (~{interval / exp:.1f}x normal)"
        return f"{name} — block interval {t}"
    return f"{name} — irregular block timing"


def verified_quantum_anomaly(anomaly: dict) -> bool:
    """True when the reading behind this anomaly came from quantum hardware."""
    named = (anomaly.get("metadata") or {}).get("measurement_source")
    if named:
        return named in VERIFIED_QUANTUM_SOURCES
    raw = raw_record_at("quantum_rng", anomaly.get("timestamp"), max_dt=0.001)
    return bool(raw) and quantum_source(raw) in VERIFIED_QUANTUM_SOURCES


def _robust_delta(reason: str):
    """Parse 'X is N robust-σ (above|below) its 7d median M' -> (direction, median)."""
    m = re.search(r"robust-σ (above|below) its [\d.]+d median ([\-\d.]+)", reason or "")
    if not m:
        return None, None
    return m.group(1), float(m.group(2))


def _concise_fact(parameter: str, value, reason: str) -> str:
    """A short, concrete fact for a cluster source — the actual value, not a
    restated rule. e.g. 'M5.3', 'M1.2 flare', '0.94', 'Kp 6', '↓2.1%'."""
    p = parameter or ""
    try:
        v = float(value)
    except (TypeError, ValueError):
        v = None

    def pct_from_reason() -> str:
        m = re.search(r"(increased|decreased) by ([\d.]+)%", reason)
        if not m:
            return ""
        arrow = "↑" if m.group(1) == "increased" else "↓"
        return f"{arrow}{float(m.group(2)):.1f}%"

    def delta_from_reason(unit: str) -> str:
        m = re.search(r"(increased|decreased) by ([\d.]+)", reason)
        if m:
            sign = "+" if m.group(1) == "increased" else "−"
            return f"{sign}{float(m.group(2)):.1f}{unit}"
        # adaptive robust format: "X is N robust-σ (above|below) its 7d median M"
        m = re.search(r"robust-σ (above|below) its [\d.]+d median ([\-\d.]+)", reason or "")
        if m and v is not None:
            sign = "+" if m.group(1) == "above" else "−"
            return f"{sign}{abs(v - float(m.group(2))):.1f}{unit}"
        return ""

    if v is not None:
        if p == "earthquake.max_magnitude":
            return f"M{v:.1f}"
        if p == "earthquake.count":
            return f"{int(v)} quakes/h"
        if p == "quantum_rng.randomness_score":
            return f"{v:.2f} randomness"
        if p == "space_weather.kp_index":
            return f"Kp {v:.0f}"
        if p == "space_weather.flare_count":
            return f"{int(v)} flares/24h"
        if p == "solar_activity.xray_peak_long_flux":
            fc = _flare_class(v)
            return f"{fc} flare" if fc else ""
        if p == "solar_activity.proton_flux_10mev":
            return f"{v:.0f} pfu protons"
        if p == "solar_activity.f107_flux":
            return f"F10.7 = {v:.0f}"
        if p.startswith("volcanic_activity"):
            return f"{int(v)} new this week"
        if p == "solar_wind.speed":
            return f"{v:.0f} km/s"
        if p == "solar_wind.bz_gsm":
            return f"Bz {v:+.1f} nT"
        if p == "solar_wind.bz_south":
            return f"Bz −{v:.0f} nT (south)"
        if p == "solar_wind.density":
            return f"{v:.1f} p/cm³"
        if p == "solar_wind.bt":
            return f"Bt {v:.1f} nT"
        if p == "wikipedia_edits.edits_per_sec":
            return f"{v:.1f} edits/s"

    if p.endswith(".price") or "volume" in p or p == "news.headline_count":
        return pct_from_reason()
    if p == "weather.temperature_celsius":
        return delta_from_reason("°C")
    if p == "weather.pressure_hpa":
        return delta_from_reason(" hPa")
    if p == "blockchain.any_anomalous":
        return "irregular block time"
    return ""


def activity_enrich(src, parameter, value, reason, ts, metadata=None):
    """Return (primary_detail, gray_context) for an activity card.
    Primary goes on the main line; context goes on a second, grey line."""
    detail = _concise_fact(parameter, value, reason)
    context = ""
    try:
        v = float(value)
    except (TypeError, ValueError):
        v = None
    pl = (parameter or "").lower()

    if src == "earthquake":
        place = (metadata or {}).get("place")
        full = f"M{v:.1f} · {place}" if v is not None and place else _earthquake_detail_at(ts)
        if full and " · " in full:
            detail, context = full.split(" · ", 1)
        elif full:
            detail = full
    elif src == "blockchain":
        full = _blockchain_detail_at(ts)          # "Bitcoin — block took 49 min (~4.9x normal)"
        if full:
            if "(" in full:
                head, ctx = full.split("(", 1)
                detail, context = head.strip().strip("—").strip(), ctx.rstrip(") ").strip()
            else:
                detail = full
    elif src == "space_weather" and v is not None:
        detail = f"Kp {v:.0f}"
        gname = {5: "minor", 6: "moderate", 7: "strong", 8: "severe", 9: "extreme"}.get(int(v), "")
        gcode = {5: "G1", 6: "G2", 7: "G3", 8: "G4", 9: "G5"}.get(int(v), "")
        lead = f"{gname.capitalize()} geomagnetic storm" if gname else "Geomagnetic disturbance"
        tag = f" ({gcode})" if gcode else ""
        context = f"{lead}{tag} · Kp {v:.0f} — can brighten polar auroras and disturb satellites"
    elif src == "solar_activity":
        if "flare" in detail:
            context = f"{detail} · a burst of X-rays from the Sun — can disrupt radio and GPS"
        elif "F10.7" in detail:
            context = "the Sun's radio output is running high"
        elif "pfu" in detail or "proton" in detail:
            context = f"{detail} · high-energy particles from the Sun — a radiation storm"
    elif src == "quantum_rng":
        direction, median = _robust_delta(reason)
        dirword = "high" if direction == "above" else "low"
        if direction and v is not None and median is not None:
            context = f"a generator that makes random numbers from quantum physics read unusually {dirword} ({v:.2f} vs ~{median:.2f})"
        else:
            context = "a quantum random-number generator read outside its normal range (~0.92)"
    elif src == "crypto":
        coin = "Bitcoin" if "btc" in pl else ("Ethereum" if "eth" in pl else "")
        if v is not None and (not detail):
            detail = f"{'↑' if v >= 0 else '↓'}{abs(v):.1f}%"
        rec = raw_record_at("crypto", ts)
        d24_key = "btcusdt.price_change_24h_percent" if "btc" in pl else "ethusdt.price_change_24h_percent"
        d24 = (rec or {}).get(d24_key)
        pieces = ([coin] if coin else []) + ["over 1 hour"]
        if d24 is not None:
            pieces.append("+" + f"{abs(d24):.1f}% over 24h" if d24 >= 0 else "\u2212" + f"{abs(d24):.1f}% over 24h")
        context = " · ".join(pieces)
    elif src == "weather":
        direction, median = _robust_delta(reason)
        rec = raw_record_at("weather", ts)
        context = (rec or {}).get("location") or ""
        if v is not None and median is not None and direction:
            delta = abs(v - median)
            if "pressure" in pl:
                detail = f"{v:.0f} hPa · {delta:.0f} hPa {direction} normal"
            else:
                detail = f"{v:.1f} °C · {delta:.1f}° {direction} normal"
        elif v is not None:
            detail = f"{v:.0f} hPa" if "pressure" in pl else f"{v:.1f} °C"
    elif src == "volcanic_activity":
        rec = raw_record_at("volcanic_activity", ts)
        names = (rec or {}).get("volcanoes") or []
        active = (rec or {}).get("active_count")
        if names:
            shown = ", ".join(names[:3])
            more = len(names) - 3
            tail = f" +{more} more" if more > 0 else ""
            context = (f"{active} active worldwide — " if active else "") + shown + tail
        else:
            context = "newly reported this week"
    elif src == "solar_wind":
        if "bz_south" in pl or "bz_gsm" in pl:
            context = "the Sun's magnetic field tilted south — the setup that triggers geomagnetic storms"
        elif "speed" in pl and v is not None:
            context = f"{v:.0f} km/s — a fast stream of particles blowing from the Sun"
        elif "density" in pl and v is not None:
            context = f"{v:.1f} particles/cm³ — a denser gust of solar wind"
        else:
            context = "a shift in the stream of particles flowing from the Sun"
    elif src == "wikipedia_edits":
        direction, median = _robust_delta(reason)
        if v is not None and median is not None:
            verb = "surged to" if direction == "above" else "dropped to"
            detail = f"{verb} {v:.0f}/s (usually ~{median:.0f}/s)"
        elif v is not None:
            detail = f"{v:.0f} edits/s"
        context = "human edits across Wikipedia"
    elif src == "news":
        context = "headline volume"
    return detail, context


def format_level_event(anomaly: dict) -> dict | None:
    """Format anomaly for level display - detailed like Telegram but in English."""
    cluster = anomaly.get("cluster", {})
    if any(a.get("sensor_source") == "quantum_rng" and
           not verified_quantum_anomaly(a)
           for a in cluster.get("anomalies", [])):
        return None
    index_data = anomaly.get("index", {})
    
    level = domain_level(anomaly)
    if level < 3:  # Only show Level 3+ (significant correlations)
        return None
    
    timestamp = anomaly.get("timestamp", time.time())
    
    # Get sources with icons (kept in sync with the digest's DIGEST_SOURCE map)
    source_icons = {
        "crypto": "crypto", "quantum_rng": "quantum", "space_weather": "space_weather",
        "solar_activity": "solar", "volcanic_activity": "volcanic", "weather": "weather",
        "earthquake": "earthquake", "blockchain": "blockchain", "news": "news",
    }
    
    # Per source, show the ACTUAL fact — concrete value, not a restated rule.
    # e.g. "🌍 Earthquake — M5.3", "☀️ Solar Activity — M1.2 flare", "🎲 Quantum — 0.94".
    # First occurrence of each source wins.
    sources = []
    source_detail: dict[str, str] = {}
    for a in cluster.get("anomalies", []):
        src = a.get("sensor_source", "unknown")
        if src not in sources:
            sources.append(src)
            detail = _concise_fact(
                a.get("parameter", ""),
                a.get("value"),
                (a.get("metadata") or {}).get("reason", "") or "",
            )
            # Each USGS event carries its own location; old records use raw lookup.
            if src == "earthquake" and detail.startswith("M"):
                place = (a.get("metadata") or {}).get("place") or _strongest_quake_at(a.get("timestamp", anomaly.get("timestamp", 0))).get("place")
                if place:
                    detail = f"{detail} · {place}"
            source_detail[src] = detail

    def _fmt_source(s: str) -> str:
        iid = source_icons.get(s, "clusters")
        icon = (f'<svg class="mw-ic" style="width:15px;height:15px;color:var(--neon-blue);'
                f'vertical-align:-2px;margin-right:5px"><use href="#ic-{iid}"/></svg>')
        name = s.replace("_", " ").title()
        detail = source_detail.get(s, "")
        if detail:
            return f"{icon}{name}<span style=\"opacity:.55\"> — {html.escape(detail)}</span>"
        return f"{icon}{name}"

    sources_formatted = [_fmt_source(s) for s in sources]
    
    # Level descriptions (must match digest_generator.LEVEL_NAME exactly)
    level_names = {3: "Three-domain coincidence", 4: "Four-domain coincidence", 5: "Five-domain coincidence"}

    level_colors = {3: "var(--neon-orange)", 4: "var(--neon-orange)", 5: "var(--neon-red)"}

    # Deviation = how many times above the normal background (the honest ratio
    # the anomaly index already computed). The old code used index/5, an
    # arbitrary divisor that overstated the deviation (e.g. showed 4.3x when the
    # real figure was 1.4x).
    index_val = index_data.get("value", 0)
    deviation = round(index_data.get("baseline_ratio", 1.0), 1)
    
    # Format time in UTC
    dt = datetime.fromtimestamp(timestamp, timezone.utc)
    today = datetime.now(timezone.utc).date()
    if dt.date() == today:
        time_str = dt.strftime("%H:%M UTC")
        date_str = "Today"
    else:
        time_str = dt.strftime("%H:%M UTC")
        date_str = dt.strftime("%d %b")
    
    # System comment based on level
    comments = {
        3: "Three domains showed unusual observations within the configured window. Statistical significance is untested.",
        4: "Four domains coincided within the configured window. Statistical significance is untested.",
        5: "Five or more domains coincided. This is an observation, not evidence of causation.",
    }
    
    return {
        "id": f"level_{timestamp}",
        "level": level,
        "level_name": level_names.get(level, "Anomaly"),
        "level_icon": f'<svg class="mw-ic" style="width:14px;height:14px;color:{level_colors.get(level, "var(--neon-blue)")};vertical-align:-2px"><use href="#ic-clusters"/></svg>',
        "sources": sources,
        "sources_formatted": sources_formatted,
        "sources_str": " + ".join(sources),
        "index": round(index_val, 1),
        "deviation": deviation,
        "status": index_data.get("status", "normal"),
        "timestamp": timestamp,
        "time_str": time_str,
        "date_str": date_str,
        "comment": comments.get(level, "Anomaly detected."),
        "source_count": len(sources),
        "domain_count": level,
    }


def human_anomaly_summary(record: dict) -> tuple[str, str]:
    src = record.get("sensor_source", "unknown")
    val = record.get("value")
    z = record.get("z_score")
    meta = record.get("metadata") or {}
    direction = "jump" if (isinstance(z, (int, float)) and z >= 0) else "drop"
    if src == "earthquake":
        place = meta.get("place") or "Global"
        mag = f"M{val:.1f}" if isinstance(val, (int, float)) else "M4.5+"
        return f"Earthquake {mag} — {place}", "Recorded by USGS global seismic network"
    if src == "crypto":
        param = str(record.get("parameter") or "")
        asset = "Ethereum" if "eth" in param.lower() else "Bitcoin"
        if isinstance(val, (int, float)):
            verb = "jumped" if val >= 0 else "dropped"
            return f"{asset} {verb} {abs(val):.2f}% in 1 hour", "Much sharper move than its normal pace this week"
        return f"{asset} unusual price swing", "Sharper move than normal this week"
    if src == "solar_wind":
        param = str(record.get("parameter") or "").split(".")[-1]
        labels = {"speed": "speed", "density": "density", "bt": "magnetic strength", "bz_gsm": "magnetic tilt", "bz_south": "southward tilt"}
        nice = labels.get(param, param)
        return f"Solar wind {nice} {direction}", "Space weather reading jumped outside its weekly range"
    if src == "space_weather":
        return "Geomagnetic storm on Earth", "Earth's magnetic field was disturbed (NOAA Kp storm)"
    if src == "solar_activity":
        return "Solar flare / radiation surge", "Elevated solar activity detected by NOAA"
    if src == "quantum_rng":
        return "Quantum randomness fluctuation", "Rare statistical tail in hardware optical quantum numbers"
    if src == "blockchain":
        return "Unusual blockchain block timing", "Ethereum or Bitcoin blocks arrived noticeably slower or faster than normal"
    if src == "wikipedia_edits":
        return "Global Wikipedia editing surge", "Sharp burst in human edits across all Wikipedia languages"
    if src == "news":
        return "Breaking world news burst", "Unusually high volume of new stories across global news feeds"
    if src == "weather":
        return "Sharp weather shift", "Noticeable pressure or temperature swing outside the weekly norm"
    if src == "volcanic_activity":
        return "Volcanic activity report", "New USGS / Smithsonian weekly volcanic update"
    return f"{src.replace('_', ' ').title()} spike", "Reading stepped outside its normal weekly range"


def domain_live_metric(logs: Path, domain_id: str, now: float) -> str:
    if domain_id == "heliophysics":
        sw = _latest_reading(logs, "solar_wind", now) or {}
        sp = _latest_reading(logs, "space_weather", now) or {}
        parts = []
        if isinstance(sw.get("speed"), (int, float)):
            parts.append(f"Wind {sw['speed']:.0f} km/s")
        kp = sp.get("kp_index")
        if kp is None and isinstance(sp.get("geomagnetic"), dict):
            kp = sp["geomagnetic"].get("kp_index")
        if isinstance(kp, (int, float)):
            parts.append(f"Kp {kp:.1f}")
        return " · ".join(parts) if parts else "Monitoring NOAA feeds"
    if domain_id == "geophysics":
        eq = _latest_reading(logs, "earthquake", now) or {}
        cnt = eq.get("count")
        max_m = eq.get("max_magnitude")
        if isinstance(cnt, int) and cnt > 0 and isinstance(max_m, (int, float)) and max_m > 0:
            return f"USGS 1h: {cnt} events (max M{max_m:.1f})"
        return "USGS M4.5+ watch: quiet last hour"
    if domain_id == "atmosphere":
        wg = _latest_reading(logs, "weather_grid", now) or {}
        cells = wg.get("cells")
        if isinstance(cells, list) and cells:
            temps = [c.get("temperature_celsius") for c in cells if isinstance(c, dict) and isinstance(c.get("temperature_celsius"), (int, float))]
            if temps:
                return f"{len(temps)}-city grid: {min(temps):.0f}°C to {max(temps):.0f}°C"
        w = _latest_reading(logs, "weather", now) or {}
        if isinstance(w.get("temperature_celsius"), (int, float)):
            return f"NYC {w['temperature_celsius']:.1f}°C · {w.get('pressure_hpa', '—')} hPa"
        return "Global weather stations active"
    if domain_id == "quantum":
        q = _latest_reading(logs, "quantum_rng", now) or {}
        src = quantum_source(q)
        score = q.get("randomness_score")
        if src in ("anu_quantum", "lfdr_idq_quantum") and isinstance(score, (int, float)):
            hw = "LFDR IDQ optical" if src == "lfdr_idq_quantum" else "ANU vacuum"
            return f"{hw} · score {score:.3f}"
        return "Hardware QRNG offline"
    if domain_id == "markets":
        c = _latest_reading(logs, "crypto", now) or {}
        btc = c.get("btcusdt.price")
        eth = c.get("ethusdt.price")
        pairs = c.get("pairs")
        if isinstance(pairs, dict):
            if btc is None and isinstance(pairs.get("BTCUSDT"), dict):
                btc = pairs["BTCUSDT"].get("price")
            if eth is None and isinstance(pairs.get("ETHUSDT"), dict):
                eth = pairs["ETHUSDT"].get("price")
        parts = []
        if isinstance(btc, (int, float)):
            parts.append(f"BTC ${btc:,.0f}")
        if isinstance(eth, (int, float)):
            parts.append(f"ETH ${eth:,.0f}")
        return " · ".join(parts) if parts else "Binance live feed"
    if domain_id == "blockchain":
        b = _latest_reading(logs, "blockchain", now) or {}
        nets = b.get("networks") if isinstance(b.get("networks"), dict) else {}
        eth = nets.get("ethereum") if isinstance(nets.get("ethereum"), dict) else {}
        btc = nets.get("bitcoin") if isinstance(nets.get("bitcoin"), dict) else {}
        parts = []
        if isinstance(eth.get("block_interval_sec"), (int, float)):
            parts.append(f"ETH {eth['block_interval_sec']:.1f}s/blk")
        elif isinstance(eth.get("block_height"), int):
            parts.append(f"ETH #{eth['block_height']:,}")
        if isinstance(btc.get("block_interval_sec"), (int, float)):
            parts.append(f"BTC {btc['block_interval_sec']/60:.1f}m/blk")
        elif isinstance(btc.get("block_height"), int):
            parts.append(f"BTC #{btc['block_height']:,}")
        return " · ".join(parts) if parts else "ETH & BTC mempool/blocks"
    if domain_id == "human_activity":
        wk = _latest_reading(logs, "wikipedia_edits", now) or {}
        eps = wk.get("edits_per_sec")
        if isinstance(eps, (int, float)) and eps > 0.1:
            return f"Wikipedia {eps:.1f} human edits/s"
        return "Wikipedia & 4 global news feeds"
    return "Active"
