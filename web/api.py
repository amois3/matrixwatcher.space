"""Matrix Watcher Web API - FastAPI backend with WebSocket support."""

import asyncio
import bisect
import json
import logging
import os
import re
import time
import aiohttp
from datetime import datetime
from pathlib import Path
from typing import Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Request, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse, RedirectResponse
from fastapi.middleware.cors import CORSMiddleware
from starlette.middleware.base import BaseHTTPMiddleware

from src.analyzers.online.digest_generator import build_digest, date_str_utc
from src.monitoring.coverage import get_coverage, merge_collector_health, _latest_reading
from src.monitoring import web_push
from src.analyzers.online.cluster_detector import source_domain

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Matrix Watcher API", version="1.0.0")

# Simple cache to avoid reading files on every request
_cache = {
    "predictions": {"data": [], "timestamp": 0},
    "levels": {},  # keyed by hours window: {hours: {"data": [...], "timestamp": ts}}
}
CACHE_TTL = 5  # seconds

# A prediction is only worth showing if it beats the event's base rate by at
# least this margin (percentage points). Our 168-day out-of-sample backtest
# found no condition does — so honestly, the panel stays empty until one does.
SKILL_THRESHOLD_PP = 10.0
MIN_OBS_TO_SHOW = 30  # need enough samples before a skill estimate is trustworthy
SYSTEM_EPOCH = 1780254840.0  # detector rebuild 2026-05-31 19:14 UTC; older anomalies are from the retired detector and are hidden from the live feed

_base_rates_cache = {"data": None, "mtime": 0.0}


def _load_base_rates() -> dict:
    """Load logs/base_rates.json (event -> base rate 0..1 over the tracker's
    72h matching window). Cached, reloaded when the file changes."""
    path = Path("logs/base_rates.json")
    try:
        mtime = path.stat().st_mtime
    except OSError:
        return {}
    if _base_rates_cache["data"] is None or mtime != _base_rates_cache["mtime"]:
        try:
            with open(path) as f:
                _base_rates_cache["data"] = json.load(f).get("base_rate", {})
            _base_rates_cache["mtime"] = mtime
        except Exception:
            _base_rates_cache["data"] = {}
    return _base_rates_cache["data"] or {}


def annotate_skill(predictions: list[dict]) -> list[dict]:
    """Attach base_rate (%) and skill (pp) to each prediction.

    skill = shown probability − base rate of the same event over the same 72h
    window. A near-zero or negative skill means the condition adds nothing over
    "this happens anyway", which is the honest reality for every pattern we have.
    """
    base = _load_base_rates()
    for p in predictions:
        br = base.get(p.get("event"))
        if br is None:
            p["base_rate"] = None
            p["skill"] = None
        else:
            br_pct = round(br * 100, 1)
            p["base_rate"] = br_pct
            p["skill"] = round(p.get("probability", 0) - br_pct, 1)
    return predictions

# CORS for local dev
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# HTTPS Redirect middleware for SEO (HTTP -> HTTPS)
class HTTPSRedirectMiddleware(BaseHTTPMiddleware):
    """Redirect HTTP to HTTPS for proper SEO canonical handling."""

    async def dispatch(self, request: Request, call_next):
        # Check X-Forwarded-Proto header (set by Cloudflare/Railway)
        forwarded_proto = request.headers.get("x-forwarded-proto", "https")
        if forwarded_proto == "http" and "localhost" not in str(request.url):
            https_url = str(request.url).replace("http://", "https://", 1)
            return RedirectResponse(https_url, status_code=301)
        return await call_next(request)


app.add_middleware(HTTPSRedirectMiddleware)


class CanonicalHostMiddleware(BaseHTTPMiddleware):
    """Redirect the www alias to the canonical apex domain."""

    async def dispatch(self, request: Request, call_next):
        if request.url.hostname == "www.matrixwatcher.space":
            canonical_url = request.url.replace(
                scheme="https", netloc="matrixwatcher.space"
            )
            return RedirectResponse(str(canonical_url), status_code=301)
        return await call_next(request)


app.add_middleware(CanonicalHostMiddleware)


class NoIndexApiMiddleware(BaseHTTPMiddleware):
    """Keep live JSON endpoints out of search indexes; HTML guides are canonical."""

    async def dispatch(self, request: Request, call_next):
        response = await call_next(request)
        if request.url.path.startswith("/api/"):
            response.headers["X-Robots-Tag"] = "noindex, nofollow"
        return response


app.add_middleware(NoIndexApiMiddleware)

# WebSocket connections
connected_clients: list[WebSocket] = []

# Event queues for real-time updates
predictions_queue: asyncio.Queue = asyncio.Queue()
levels_queue: asyncio.Queue = asyncio.Queue()


class ConnectionManager:
    """Manage WebSocket connections."""
    
    def __init__(self):
        self.active_connections: list[WebSocket] = []
    
    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)
        logger.info(f"Client connected. Total: {len(self.active_connections)}")
    
    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)
        logger.info(f"Client disconnected. Total: {len(self.active_connections)}")
    
    async def broadcast(self, message: dict):
        """Send message to all connected clients."""
        disconnected = []
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except Exception:
                disconnected.append(connection)
        
        for conn in disconnected:
            self.disconnect(conn)


manager = ConnectionManager()


def _domain_level(record: dict) -> int:
    sources = {item.get("sensor_source") for item in record.get("cluster", {}).get("anomalies", [])}
    return min(5, len({source_domain(source) for source in sources if source}))


def load_recent_anomalies(hours: int = 24) -> list[dict]:
    """Load recent anomalies from logs (only level >= 3, deduplicated by minute)."""
    anomalies = []
    logs_path = Path("logs/anomalies")
    
    if not logs_path.exists():
        return anomalies
    
    cutoff = time.time() - (hours * 3600)
    
    # Read more files for longer periods
    days_to_read = max(3, (hours // 24) + 2)
    
    seen_keys = set()  # For deduplication
    
    for log_file in sorted(logs_path.glob("*.jsonl"), reverse=True)[:days_to_read]:
        try:
            with open(log_file, 'r') as f:
                for line in f:
                    try:
                        data = json.loads(line.strip())
                        level = _domain_level(data)
                        ts = data.get("timestamp", 0)
                        
                        if level >= 3 and ts > cutoff:
                            data["cluster"]["level"] = level
                            # Create dedup key: minute + level + sorted sources
                            minute = int(ts // 60)
                            sources = sorted(set(
                                a.get("sensor_source", "") 
                                for a in data.get("cluster", {}).get("anomalies", [])
                            ))
                            dedup_key = f"{minute}_{level}_{'-'.join(sources)}"
                            
                            if dedup_key not in seen_keys:
                                seen_keys.add(dedup_key)
                                anomalies.append(data)
                    except json.JSONDecodeError:
                        continue
        except Exception as e:
            logger.error(f"Error reading {log_file}: {e}")
    
    anomalies.sort(key=lambda x: x.get("timestamp", 0), reverse=True)
    return anomalies[:100]


def load_anomalies_for_date(date_str: str) -> list[dict]:
    """Load Level 3+ cluster records for a specific UTC date (YYYY-MM-DD).

    Reads the day's anomaly log (deduplicated by minute/level/sources) so any
    past day can be summarised reproducibly from raw data.
    """
    log_file = Path("logs/anomalies") / f"{date_str}.jsonl"
    if not log_file.exists():
        return []

    seen_keys: set[str] = set()
    records: list[dict] = []
    try:
        with open(log_file, "r") as f:
            for line in f:
                try:
                    data = json.loads(line.strip())
                except json.JSONDecodeError:
                    continue
                level = _domain_level(data)
                if level < 3:
                    continue
                data["cluster"]["level"] = level
                ts = data.get("timestamp", 0)
                minute = int(ts // 60)
                sources = sorted(set(
                    a.get("sensor_source", "")
                    for a in data.get("cluster", {}).get("anomalies", [])
                ))
                dedup_key = f"{minute}_{level}_{'-'.join(sources)}"
                if dedup_key not in seen_keys:
                    seen_keys.add(dedup_key)
                    records.append(data)
    except Exception as e:
        logger.error(f"Error reading anomalies for {date_str}: {e}")
    return records


def load_recent_activity(hours: int = 48, limit: int = 60) -> list[dict]:
    """Recent INDIVIDUAL anomalies — the live per-sensor activity feed, newest first.
    Unlike load_recent_anomalies (L3+ clusters only), this returns each real
    per-sensor detection so the dashboard shows what is actually happening."""
    out: list[dict] = []
    logs_path = Path("logs/anomalies")
    if not logs_path.exists():
        return out
    cutoff = time.time() - hours * 3600
    days = max(2, hours // 24 + 1)
    for log_file in sorted(logs_path.glob("*.jsonl"), reverse=True)[:days]:
        try:
            with open(log_file) as f:
                for line in f:
                    try:
                        d = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if "cluster" in d:
                        continue
                    src = d.get("sensor_source")
                    ts = d.get("timestamp", 0)
                    if not src or ts <= cutoff or ts < SYSTEM_EPOCH:
                        continue
                    if src == "wikimedia_edits":
                        continue  # renamed to wikipedia_edits 2026-06-03; hide stale entries
                    if src == "crypto":
                        try:
                            if abs(float(d.get("value"))) < 1.0:
                                continue  # a sub-1% hourly move is not a "sharp move"
                        except (TypeError, ValueError):
                            pass
                    md = d.get("metadata") or {}
                    if src == "quantum_rng" and not _verified_quantum_anomaly(d):
                        continue
                    detail, context = _activity_enrich(src, d.get("parameter", ""), d.get("value"), md.get("reason", "") or "", d.get("timestamp", ts), md)
                    out.append({
                        "timestamp": ts, "source": src,
                        "parameter": d.get("parameter", ""), "value": d.get("value"),
                        "z_score": d.get("z_score"), "reason": md.get("reason", ""),
                        "severity": md.get("severity", "medium"),
                        "method": md.get("detection_method", ""),
                        "event_id": md.get("usgs_id"),
                        "detail": detail, "context": context,
                    })
        except Exception as e:
            logger.error(f"activity read {log_file}: {e}")
    out.sort(key=lambda x: x["timestamp"], reverse=True)
    # Keep distinct USGS earthquakes visible; collapse repeats for other streams.
    grouped: dict[str, dict] = {}
    for item in out:
        src = (item["source"], item.get("event_id")) if item.get("event_id") else item["source"]
        g = grouped.get(src)
        if g is None:
            grouped[src] = {**item, "count": 1}
        else:
            g["count"] += 1
    result = sorted(grouped.values(), key=lambda x: x["timestamp"], reverse=True)
    return result[:limit]


def load_patterns() -> dict:
    """Load pattern statistics."""
    patterns_file = Path("logs/patterns/patterns.json")
    
    if not patterns_file.exists():
        return {}
    
    try:
        with open(patterns_file, 'r') as f:
            return json.load(f)
    except Exception as e:
        logger.error(f"Error loading patterns: {e}")
        return {}


def get_active_predictions(use_cache: bool = True) -> list[dict]:
    """Get active predictions from file (real-time sync with main.py).

    HONEST SYSTEM: Show only the BEST prediction for each event.
    - Group by event type
    - Select the freshest and most specific
    - Show ITS data without manipulation
    """
    # Check cache first
    if use_cache and time.time() - _cache["predictions"]["timestamp"] < CACHE_TTL:
        return _cache["predictions"]["data"]

    predictions_file = Path("logs/predictions/current.json")

    if not predictions_file.exists():
        return []

    try:
        with open(predictions_file, 'r') as f:
            data = json.load(f)

        predictions = data.get("predictions", [])
        last_update = data.get("last_update", 0)

        # Filter out old predictions (older than 24 hours)
        # AND predictions with no meaningful lead time (< 30 min)
        # A prediction of "0.0 hours" is not a prediction - it's current state
        cutoff = time.time() - (24 * 3600)
        MIN_LEAD_TIME = 0.5  # hours (30 minutes minimum for honest predictions)
        active_predictions = [
            p for p in predictions
            if p.get("timestamp", 0) > cutoff
            and p.get("avg_time_hours", 0) >= MIN_LEAD_TIME
        ]

        # DEDUPLICATION: One prediction per event
        # Group by event type
        by_event = {}
        for p in active_predictions:
            event = p.get("event", "unknown")
            if event not in by_event:
                by_event[event] = []
            by_event[event].append(p)

        # Select the BEST for each event
        best_predictions = []
        for event, preds in by_event.items():
            # Sort by priority:
            # 1. More sources in condition (more specific pattern)
            # 2. Fresher (recently created)
            # 3. More observations (more reliable)
            def score_prediction(p):
                condition = p.get("condition", "")
                source_count = condition.count("_") + 1  # L2_crypto_quantum = 2 sources
                timestamp = p.get("timestamp", 0)
                observations = p.get("observations", 0)

                # Priority: specificity > freshness > reliability
                return (
                    source_count,  # More sources = more interesting
                    timestamp,     # Fresher = more relevant
                    min(observations, 1000)  # More reliable, but don't let huge numbers dominate
                )

            best = max(preds, key=score_prediction)
            best_predictions.append(best)

        # Annotate every prediction with its base rate and skill, then keep only
        # those that genuinely beat chance. Honest by construction: if nothing
        # clears the bar (the current reality), the panel shows an empty state
        # rather than impressive-looking numbers that are really just base rates.
        annotate_skill(best_predictions)
        informative = [
            p for p in best_predictions
            if p.get("skill") is not None and p["skill"] >= SKILL_THRESHOLD_PP
            and p.get("observations", p.get("condition_count", 0)) >= MIN_OBS_TO_SHOW
            and p.get("validated_on_holdout") is True
        ]
        informative.sort(key=lambda p: p.get("skill", 0), reverse=True)

        # Cache result
        _cache["predictions"]["data"] = informative
        _cache["predictions"]["timestamp"] = time.time()

        return informative

    except Exception as e:
        logger.error(f"Error loading predictions from file: {e}")
        return _cache["predictions"]["data"]  # Return cached on error


def _flare_class(flux: float) -> str:
    """W/m² → NOAA flare class like 'M1.2' (X≥1e-4, M≥1e-5, C≥1e-6, B≥1e-7, else A)."""
    import math
    if flux is None or flux <= 0:
        return ""
    letter, base = ("A", 1e-8)
    for L, b in (("X", 1e-4), ("M", 1e-5), ("C", 1e-6), ("B", 1e-7), ("A", 1e-8)):
        if flux >= b:
            letter, base = L, b
            break
    return f"{letter}{flux / base:.1f}"


_eq_place_cache: dict[str, tuple[float, list]] = {}  # date -> (mtime, [(ts, place)...])


def _earthquake_place_at(ts: float) -> str:
    """USGS place of the strongest quake near ``ts`` (looked up from the raw
    earthquake feed, since the anomaly record only carries the magnitude).
    Returns e.g. '106 km SW of Turpan, China', or '' if unavailable."""
    try:
        ts = float(ts)
    except (TypeError, ValueError):
        return ""
    if ts <= 0:
        return ""
    date_str = datetime.utcfromtimestamp(ts).strftime("%Y-%m-%d")
    path = Path(f"logs/earthquake/{date_str}.jsonl")
    try:
        mtime = path.stat().st_mtime
    except OSError:
        return ""
    cached = _eq_place_cache.get(date_str)
    if not cached or cached[0] != mtime:
        rows = []
        try:
            with open(path) as f:
                for line in f:
                    try:
                        d = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    t = d.get("timestamp")
                    eqs = d.get("earthquakes") or []
                    if isinstance(t, (int, float)) and eqs and eqs[0].get("place"):
                        rows.append((float(t), eqs[0]["place"]))
        except OSError:
            return ""
        rows.sort()
        _eq_place_cache[date_str] = (mtime, rows)
        cached = _eq_place_cache[date_str]

    rows = cached[1]
    if not rows:
        return ""
    times = [r[0] for r in rows]
    i = bisect.bisect_left(times, ts)
    best, best_dt = "", 180.0  # accept only within 3 minutes of the cluster
    for j in (i - 1, i):
        if 0 <= j < len(rows):
            dt = abs(rows[j][0] - ts)
            if dt <= best_dt:
                best_dt, best = dt, rows[j][1]
    return best



_eq_detail_cache: dict = {}


def _earthquake_detail_at(ts: float) -> str:
    """Magnitude + place of the strongest quake near ``ts`` (raw feed): 'M4.7 · Bonin Islands, Japan region'."""
    try:
        ts = float(ts)
    except (TypeError, ValueError):
        return ""
    if ts <= 0:
        return ""
    date_str = datetime.utcfromtimestamp(ts).strftime("%Y-%m-%d")
    path = Path(f"logs/earthquake/{date_str}.jsonl")
    try:
        mtime = path.stat().st_mtime
    except OSError:
        return ""
    cached = _eq_detail_cache.get(date_str)
    if not cached or cached[0] != mtime:
        rows = []
        try:
            with open(path) as f:
                for line in f:
                    try:
                        d = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    t = d.get("timestamp")
                    eqs = d.get("earthquakes") or []
                    if isinstance(t, (int, float)) and eqs:
                        strongest = max(eqs, key=lambda e: e.get("magnitude") or 0)
                        rows.append((float(t), strongest.get("magnitude"), strongest.get("place")))
        except OSError:
            return ""
        rows.sort(key=lambda r: r[0])
        _eq_detail_cache[date_str] = (mtime, rows)
        cached = _eq_detail_cache[date_str]
    rows = cached[1]
    if not rows:
        return ""
    times = [r[0] for r in rows]
    i = bisect.bisect_left(times, ts)
    best, best_dt = None, 180.0
    for j in (i - 1, i):
        if 0 <= j < len(rows) and abs(rows[j][0] - ts) <= best_dt:
            best_dt, best = abs(rows[j][0] - ts), rows[j]
    if not best:
        return ""
    mag, place = best[1], best[2]
    s = f"M{mag:.1f}" if isinstance(mag, (int, float)) else ""
    if place:
        s = (s + " · " + place) if s else place
    return s


_bc_detail_cache: dict = {}
_BC_EXPECTED = {"bitcoin": 600.0, "ethereum": 12.0}


def _blockchain_detail_at(ts: float) -> str:
    """Which network had the irregular block and by how much: 'Bitcoin — block took 38 min (~3.8x normal)'."""
    try:
        ts = float(ts)
    except (TypeError, ValueError):
        return ""
    if ts <= 0:
        return ""
    date_str = datetime.utcfromtimestamp(ts).strftime("%Y-%m-%d")
    path = Path(f"logs/blockchain/{date_str}.jsonl")
    try:
        mtime = path.stat().st_mtime
    except OSError:
        return ""
    cached = _bc_detail_cache.get(date_str)
    if not cached or cached[0] != mtime:
        rows = []
        try:
            with open(path) as f:
                for line in f:
                    try:
                        d = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    t = d.get("timestamp")
                    nets = d.get("networks") or {}
                    if isinstance(t, (int, float)) and isinstance(nets, dict):
                        rows.append((float(t), nets))
        except OSError:
            return ""
        rows.sort(key=lambda r: r[0])
        _bc_detail_cache[date_str] = (mtime, rows)
        cached = _bc_detail_cache[date_str]
    rows = cached[1]
    if not rows:
        return ""
    times = [r[0] for r in rows]
    i = bisect.bisect_left(times, ts)
    best, best_dt = None, 300.0
    for j in (i - 1, i):
        if 0 <= j < len(rows) and abs(rows[j][0] - ts) <= best_dt:
            best_dt, best = abs(rows[j][0] - ts), rows[j][1]
    if not best:
        return ""
    chosen, chosen_score = None, -1.0
    for nm, nd in best.items():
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


_raw_record_cache: dict = {}


def _raw_record_at(source: str, ts: float, max_dt: float = 900.0):
    """Raw feed record nearest ``ts`` (within ``max_dt`` s) for a source, or None.
    Used to put a concrete WHERE/what on weather & volcanic activity cards."""
    try:
        ts = float(ts)
    except (TypeError, ValueError):
        return None
    if ts <= 0:
        return None
    date_str = datetime.utcfromtimestamp(ts).strftime("%Y-%m-%d")
    path = Path(f"logs/{source}/{date_str}.jsonl")
    try:
        mtime = path.stat().st_mtime
    except OSError:
        return None
    key = (source, date_str)
    cached = _raw_record_cache.get(key)
    if not cached or cached[0] != mtime:
        rows = []
        try:
            with open(path) as f:
                for line in f:
                    try:
                        d = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    t = d.get("timestamp")
                    if isinstance(t, (int, float)):
                        rows.append((float(t), d))
        except OSError:
            return None
        rows.sort(key=lambda r: r[0])
        _raw_record_cache[key] = (mtime, rows)
        cached = _raw_record_cache[key]
    rows = cached[1]
    if not rows:
        return None
    times = [r[0] for r in rows]
    i = bisect.bisect_left(times, ts)
    best, best_dt = None, max_dt
    for j in (i - 1, i):
        if 0 <= j < len(rows):
            dt = abs(rows[j][0] - ts)
            if dt <= best_dt:
                best_dt, best = dt, rows[j][1]
    return best


def _verified_quantum_anomaly(anomaly: dict) -> bool:
    if (anomaly.get("metadata") or {}).get("measurement_source") == "anu_quantum":
        return True
    raw = _raw_record_at("quantum_rng", anomaly.get("timestamp"), max_dt=0.001)
    return bool(raw and raw.get("source") == "anu_quantum")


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



def _activity_enrich(src, parameter, value, reason, ts, metadata=None):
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
            detail = f"{'\u2191' if v >= 0 else '\u2193'}{abs(v):.1f}%"
        rec = _raw_record_at("crypto", ts)
        d24_key = "btcusdt.price_change_24h_percent" if "btc" in pl else "ethusdt.price_change_24h_percent"
        d24 = (rec or {}).get(d24_key)
        pieces = ([coin] if coin else []) + ["over 1 hour"]
        if d24 is not None:
            pieces.append("+" + f"{abs(d24):.1f}% over 24h" if d24 >= 0 else "\u2212" + f"{abs(d24):.1f}% over 24h")
        context = " · ".join(pieces)
    elif src == "weather":
        direction, median = _robust_delta(reason)
        rec = _raw_record_at("weather", ts)
        context = (rec or {}).get("location") or "New York"
        if v is not None and median is not None and direction:
            delta = abs(v - median)
            if "pressure" in pl:
                detail = f"{v:.0f} hPa · {delta:.0f} hPa {direction} normal"
            else:
                detail = f"{v:.1f} °C · {delta:.1f}° {direction} normal"
        elif v is not None:
            detail = f"{v:.0f} hPa" if "pressure" in pl else f"{v:.1f} °C"
    elif src == "volcanic_activity":
        rec = _raw_record_at("volcanic_activity", ts)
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
           not _verified_quantum_anomaly(a)
           for a in cluster.get("anomalies", [])):
        return None
    index_data = anomaly.get("index", {})
    
    level = _domain_level(anomaly)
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
                place = (a.get("metadata") or {}).get("place") or _earthquake_place_at(a.get("timestamp", anomaly.get("timestamp", 0)))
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
            return f"{icon}{name}<span style=\"opacity:.55\"> — {detail}</span>"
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
    dt = datetime.utcfromtimestamp(timestamp)
    today = datetime.utcnow().date()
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


@app.get("/")
async def root():
    """Serve PWA."""
    return FileResponse(
        "web/static/index.html",
        headers={"Cache-Control": "no-cache, no-store, must-revalidate"},
    )


_SEO_PAGES = {
    "about": "web/static/seo/about.html",
    "methodology": "web/static/seo/methodology.html",
    "data-sources": "web/static/seo/data-sources.html",
    "research": "web/static/seo/research.html",
}


@app.get("/about/", include_in_schema=False)
async def about_page():
    return FileResponse(_SEO_PAGES["about"], headers={"Cache-Control": "public, max-age=900"})


@app.get("/methodology/", include_in_schema=False)
async def methodology_page():
    return FileResponse(_SEO_PAGES["methodology"], headers={"Cache-Control": "public, max-age=900"})


@app.get("/data-sources/", include_in_schema=False)
async def data_sources_page():
    return FileResponse(_SEO_PAGES["data-sources"], headers={"Cache-Control": "public, max-age=900"})


@app.get("/research/", include_in_schema=False)
async def research_page():
    return FileResponse(_SEO_PAGES["research"], headers={"Cache-Control": "public, max-age=900"})


@app.get("/sw.js")
async def service_worker():
    """Serve at origin root so the installed PWA is controlled at / too."""
    return FileResponse("web/static/sw.js", media_type="application/javascript",
                        headers={"Cache-Control": "no-cache"})


@app.get("/sitemap.xml")
async def sitemap():
    """Serve sitemap at root URL (Google standard)."""
    return FileResponse("web/static/sitemap.xml", media_type="application/xml")


@app.get("/favicon.ico")
async def get_favicon_ico():
    """Serve multi-size observatory favicon at root /favicon.ico."""
    return FileResponse("web/static/favicon.ico", media_type="image/x-icon", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/robots.txt")
async def robots():
    """Serve robots.txt at root URL."""
    return FileResponse("web/static/robots.txt", media_type="text/plain")


@app.get("/llms.txt")
async def llms_txt():
    """Serve llms.txt at the root URL (llmstxt.org convention) for AI assistants."""
    return FileResponse("web/static/llms.txt", media_type="text/markdown; charset=utf-8")


@app.get("/api/health")
async def health():
    """Health check."""
    return {"status": "ok", "timestamp": time.time()}


def _require_push_origin(request: Request) -> None:
    """Only this site's pages may mutate browser push subscriptions."""
    origin = request.headers.get("origin")
    if origin not in {"https://matrixwatcher.space", "http://localhost:5555",
                      "http://127.0.0.1:5555"}:
        raise HTTPException(status_code=403, detail="Same-origin request required")


async def _push_body(request: Request) -> dict:
    if int(request.headers.get("content-length") or 0) > 8192:
        raise HTTPException(status_code=413, detail="Request too large")
    body = await request.body()
    if len(body) > 8192:
        raise HTTPException(status_code=413, detail="Request too large")
    try:
        value = json.loads(body)
    except (ValueError, UnicodeDecodeError):
        raise HTTPException(status_code=400, detail="Invalid JSON")
    if not isinstance(value, dict):
        raise HTTPException(status_code=400, detail="Invalid request")
    return value


@app.get("/api/push/config")
async def push_config():
    """Expose only the public VAPID key, never the private signing key."""
    key = web_push.public_key()
    return {"enabled": bool(key), "public_key": key,
            "topics": ["research", "observations"]}


@app.post("/api/push/subscriptions")
async def push_subscribe(request: Request):
    _require_push_origin(request)
    body = await _push_body(request)
    if not web_push.public_key():
        raise HTTPException(status_code=503, detail="Push is not configured")
    try:
        await asyncio.to_thread(web_push.subscribe, body.get("subscription"), body.get("topics"))
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    return {"subscribed": True}


@app.delete("/api/push/subscriptions")
async def push_unsubscribe(request: Request):
    _require_push_origin(request)
    body = await _push_body(request)
    try:
        await asyncio.to_thread(web_push.unsubscribe, body.get("endpoint"))
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    return {"subscribed": False}


@app.post("/api/push/subscriptions/status")
async def push_subscription_status(request: Request):
    _require_push_origin(request)
    body = await _push_body(request)
    try:
        topics = await asyncio.to_thread(web_push.subscription_topics, body.get("endpoint"))
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    return {"subscribed": topics is not None, "topics": topics or []}


@app.post("/api/push/test")
async def push_test(request: Request):
    _require_push_origin(request)
    body = await _push_body(request)
    try:
        delivered = await asyncio.to_thread(web_push.test_subscription, body.get("endpoint"))
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    except Exception:
        logger.exception("Push test failed")
        raise HTTPException(status_code=502, detail="Push service did not accept the message")
    if not delivered:
        raise HTTPException(status_code=502, detail="Push service did not accept the message")
    return {"accepted": True}


@app.get("/api/coverage")
async def coverage():
    """Collector freshness, completeness and actual processing health."""
    port = int(os.environ.get("MATRIX_WATCHER_HEALTH_PORT", "8080"))
    live_health = None
    try:
        timeout = aiohttp.ClientTimeout(total=1.0)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(f"http://127.0.0.1:{port}/health") as response:
                if response.status == 200:
                    live_health = await response.json()
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
        pass
    return merge_collector_health(get_coverage(), live_health)


@app.get("/api/evidence")
async def evidence():
    """Read the last scheduled, explicitly exploratory multi-window analysis."""
    try:
        report_path = Path(os.environ.get("MATRIX_WATCHER_EVIDENCE_PATH", "logs/evidence/current.json"))
        report = json.loads(report_path.read_text())
        if time.time() - report.get("generated_at", 0) > 172800:
            return {"status": "stale", "generated_at": report.get("generated_at")}
        return report
    except (OSError, json.JSONDecodeError):
        return {"status": "unavailable"}


@app.get("/api/research/quality")
async def research_quality():
    """Last scheduled sampling audit, with cache metadata kept server-side."""
    try:
        report = json.loads(Path("logs/research/quality.json").read_text())
        report.pop("files", None)
        if time.time() - report.get("generated_at", 0) > 172800:
            return {"status": "stale", "generated_at": report.get("generated_at")}
        return report
    except (OSError, json.JSONDecodeError):
        return {"status": "unavailable"}


@app.get("/api/research/lags")
async def research_lags():
    """Fixed-family exploratory lag comparisons; no predictive claims."""
    try:
        report = json.loads(Path("logs/research/lags.json").read_text())
        if time.time() - report.get("generated_at", 0) > 172800:
            return {"status": "stale", "generated_at": report.get("generated_at")}
        return report
    except (OSError, json.JSONDecodeError):
        return {"status": "unavailable"}


@app.get("/api/research/prospective-multiscale")
async def research_prospective_multiscale():
    """Frozen future screen; no interim significance or validated claim."""
    try:
        report = json.loads(Path("logs/research/prospective-multiscale.json").read_text())
        if (report.get("status") == "collecting_no_interim_test"
                and time.time() - report.get("generated_at", 0) > 172800):
            return {"status": "stale", "generated_at": report.get("generated_at")}
        return report
    except (OSError, json.JSONDecodeError):
        return {"status": "unavailable"}


@app.get("/api/research/findings")
async def research_findings():
    """Manually published findings with independent replication evidence."""
    return {"status": "published_registry", "findings": web_push.public_findings()}

@app.get("/api/research/matrix")
async def research_matrix():
    """Pairwise 7x7 cross-domain coincidence and lag matrix."""
    try:
        report = json.loads(Path("logs/research/matrix.json").read_text())
        if time.time() - report.get("generated_at", 0) > 172800:
            return {"status": "stale", "generated_at": report.get("generated_at")}
        return report
    except (OSError, json.JSONDecodeError):
        return {"status": "unavailable"}


@app.get("/api/research/ml-probe")
async def research_ml_probe():
    """Walk-forward nonlinear ML cross-domain probe results."""
    try:
        return json.loads(Path("logs/research/ml_probe.json").read_text())
    except (OSError, json.JSONDecodeError):
        return {"status": "not_run_yet"}


_sw_forecast_cache: dict = {"at": 0.0, "data": None}


@app.get("/api/forecast/space-weather")
async def forecast_space_weather():
    """Live calibrated 1-6h geomagnetic storm (Kp) ML forecast & self-scoring ledger."""
    now = time.time()
    if _sw_forecast_cache["data"] is not None and now - _sw_forecast_cache["at"] < 60:
        return _sw_forecast_cache["data"]
    snap_path = Path("logs/models/kp_live_forecast.json")
    try:
        if snap_path.exists():
            snap = json.loads(snap_path.read_text(encoding="utf-8"))
            if now - snap.get("generated_at", 0) < 360:
                _sw_forecast_cache["at"] = now
                _sw_forecast_cache["data"] = snap
                return snap
    except (OSError, json.JSONDecodeError):
        pass
    try:
        from src.analyzers.offline.space_weather_model import predict_and_score_live
        snap = await asyncio.to_thread(predict_and_score_live, Path("logs"), Path("logs/models"), False)
        _sw_forecast_cache["at"] = now
        _sw_forecast_cache["data"] = snap
        return snap
    except Exception:
        return {"status": "unavailable"}


def _human_anomaly_summary(record: dict) -> tuple[str, str]:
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


def _domain_live_metric(logs: Path, domain_id: str, now: float) -> str:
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
        src = q.get("source")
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


@app.get("/api/observatory")
async def observatory():
    """Unified, plain-language observatory snapshot for the main dashboard."""
    from datetime import timezone
    from src.analyzers.offline.evidence import is_wikipedia_zero_dropout
    from src.analyzers.online.cluster_detector import source_domain

    now = time.time()
    logs = Path("logs")
    cov = await coverage()
    ev = await evidence()
    lags = await research_lags()
    prosp = await research_prospective_multiscale()
    mat = await research_matrix()
    findings = web_push.public_findings()

    # Load clean non-dropout anomalies from last 24h
    cutoff = now - 86400
    timeline = []
    counts_24h: dict[str, int] = {}
    for offset in (0, 1):
        day_str = datetime.fromtimestamp(now - offset * 86400, tz=timezone.utc).strftime("%Y-%m-%d")
        p = logs / "anomalies" / f"{day_str}.jsonl"
        if not p.exists():
            continue
        try:
            for line in p.open(encoding="utf-8"):
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if "cluster" in rec or is_wikipedia_zero_dropout(rec):
                    continue
                ts = rec.get("observed_at") or rec.get("timestamp")
                if not isinstance(ts, (int, float)) or ts < cutoff:
                    continue
                src = rec.get("sensor_source")
                if not src or src == "wikimedia_edits":
                    continue
                dom = source_domain(src)
                counts_24h[dom] = counts_24h.get(dom, 0) + 1
                title, detail = _human_anomaly_summary(rec)
                sev = (rec.get("metadata") or {}).get("severity", "medium")
                timeline.append({
                    "timestamp": ts,
                    "domain": dom,
                    "source": src,
                    "title": title,
                    "detail": detail,
                    "severity": sev,
                })
        except OSError:
            continue
    timeline.sort(key=lambda x: x["timestamp"], reverse=True)

    domain_specs = [
        ("heliophysics", "Space & Sun", "Solar wind, flares & Earth's magnetic field (NOAA)", ("solar_wind", "space_weather", "solar_activity")),
        ("geophysics", "Earth & Seismic", "Global M4.5+ earthquakes & volcanic bulletins (USGS)", ("earthquake", "volcanic_activity")),
        ("atmosphere", "Atmosphere", "Global 6-city grid & regional weather stations", ("weather", "weather_grid", "remote_stations")),
        ("quantum", "Quantum Noise", "Hardware optical quantum random number generator", ("quantum_rng",)),
        ("markets", "Global Markets", "2-second BTC & ETH volatility tracking (Binance)", ("crypto",)),
        ("blockchain", "Blockchain", "Ethereum & Bitcoin block timing networks", ("blockchain",)),
        ("human_activity", "Human Pulse", "Global Wikipedia human edits & world news RSS", ("wikipedia_edits", "news")),
    ]
    sensors_cov = cov.get("sensors") or {}
    domains = []
    for dom_id, label, desc, sensor_names in domain_specs:
        statuses = [sensors_cov.get(s, {}).get("status", "missing") for s in sensor_names]
        if all(st in ("missing", "stale", "disabled") for st in statuses):
            state = "offline"
        elif any(st in ("partial", "stale", "missing") for st in statuses):
            state = "degraded"
        elif counts_24h.get(dom_id, 0) > 0:
            state = "active"
        else:
            state = "calm"
        domains.append({
            "id": dom_id,
            "name": label,
            "description": desc,
            "status": state,
            "anomalies_24h": counts_24h.get(dom_id, 0),
            "live_metric": _domain_live_metric(logs, dom_id, now),
            "sensors": {s: sensors_cov.get(s, {}) for s in sensor_names if s in sensors_cov},
        })

    # Plain-language verdict
    cal = (mat.get("calibration") if isinstance(mat, dict) else None) or {}
    if not cal.get("observed") and isinstance(lags, dict):
        for t in lags.get("tests", []):
            if t.get("source") == "solar_wind" and t.get("target") == "space_weather" and t.get("lag_max_seconds") == 21600:
                cal = {
                    "observed": t.get("observed_matches", 0),
                    "null_mean": t.get("null_mean_matches"),
                    "ratio": round(t["observed_matches"] / t["null_mean_matches"], 2) if t.get("null_mean_matches") else None,
                    "p_value": t.get("p_value"),
                    "detected": (t.get("p_holm", 1.0) < 0.05),
                }
                break

    ev_windows = (ev.get("windows") if isinstance(ev, dict) else None) or []
    sim_sig = 0
    if isinstance(mat, dict) and isinstance(mat.get("simultaneous_pairs"), list):
        sim_sig = sum(1 for row in mat["simultaneous_pairs"] if (row.get("p_holm") or 1.0) < 0.05)

    return {
        "updated_at": now,
        "verdict": {
            "physics_control_detected": bool(cal.get("detected")),
            "physics_control_ratio": cal.get("ratio"),
            "physics_control_observed": cal.get("observed"),
            "physics_control_null": cal.get("null_mean"),
            "physics_control_p": cal.get("p_value"),
            "unexplained_findings_count": len(findings),
            "pairwise_significant_count": sim_sig,
            "evidence_windows": ev_windows,
            "study_days_complete": prosp.get("complete_days") if isinstance(prosp, dict) else None,
            "study_days_total": 120,
            "study_end_utc": "2027-01-23",
            "study_status": prosp.get("status") if isinstance(prosp, dict) else "unknown",
            "pipeline_status": (cov.get("pipeline") or {}).get("status", "unknown"),
            "events_processed": (cov.get("pipeline") or {}).get("events_processed"),
        },
        "domains": domains,
        "timeline_24h": timeline[:120],
        "matrix": mat,
        "ml_probe": await research_ml_probe(),
        "space_weather_forecast": await forecast_space_weather(),
    }



@app.get("/api/context/fireballs")
async def context_fireballs():
    """Delayed NASA catalogue entries; publication lag is deliberately visible."""
    record = _latest_reading(Path("logs"), "fireball", time.time())
    if not record:
        return {"status": "unavailable", "events": []}
    return {"status": "context_only", "retrieved_at": record.get("timestamp"),
            "events": (record.get("events") or [])[:5],
            "source_url": "https://ssd-api.jpl.nasa.gov/doc/fireball.html"}


@app.get("/api/context/network")
async def context_network():
    """Two frozen RIPE Atlas targets, with a future fixed reference window."""
    record = _latest_reading(Path("logs"), "ripe_atlas", time.time())
    if not record:
        return {"status": "unavailable", "regions": {}}
    baseline_path = Path("logs/research/ripe-baseline.json")
    if not baseline_path.exists():
        baseline_path = Path("logs/research/ripe-baseline-progress.json")
    try:
        baseline = json.loads(baseline_path.read_text())
    except (OSError, json.JSONDecodeError):
        baseline = {"status": "awaiting_reference_start", "complete_days": 0}
    return {"status": "context_only", "retrieved_at": record.get("timestamp"),
            "measurement_id": record.get("measurement_id"),
            "target": record.get("target"),
            "targets": record.get("targets") or {},
            "paired_probes": record.get("paired_probes"),
            "baseline": baseline,
            "fresh_probes": record.get("fresh_probes", 0),
            "expected_probes": record.get("expected_probes", 0),
            "quality": record.get("quality"),
            "regions": record.get("regions") or {},
            "source_url": "https://atlas.ripe.net/docs/getting-started/built-in-measurements/"}


@app.get("/api/context/weather-grid")
async def context_weather_grid():
    """Fixed six-city model panel; model valid time is distinct from retrieval."""
    record = _latest_reading(Path("logs"), "weather_grid", time.time())
    if not record:
        return {"status": "unavailable", "cells": []}
    return {"status": "context_only", "retrieved_at": record.get("timestamp"),
            "data_kind": record.get("data_kind"), "cells": record.get("cells") or [],
            "fresh_locations": record.get("fresh_locations", 0),
            "expected_locations": record.get("expected_locations", 0),
            "quality": record.get("quality"),
            "source_url": "https://open-meteo.com/en/docs"}


@app.get("/api/context/stations")
async def context_stations():
    """Global METAR reports with observation time and source delay visible."""
    now = time.time()
    record = _latest_reading(Path("logs"), "remote_stations", now)
    if not record:
        return {"status": "unavailable", "stations": []}
    if record.get("data_kind") != "global_metar_observation":
        return {"status": "unavailable", "stations": []}
    from src.sensors.remote_stations_sensor import MAX_OBSERVATION_AGE_SECONDS

    # A stored "latest" report expires even if the collector stops updating.
    retrieved_at = record.get("timestamp")
    collector_fresh = (isinstance(retrieved_at, (int, float))
                       and -120 <= now - retrieved_at <= 1800)
    stations = []
    missing = []
    for original in record.get("stations") or []:
        station = dict(original)
        observed_at = station.get("observed_at")
        source_fresh = (isinstance(observed_at, (int, float))
                        and -120 <= now - observed_at <= MAX_OBSERVATION_AGE_SECONDS)
        if station.get("status") != "ok" or not collector_fresh or not source_fresh:
            station["status"] = "missing"
            for field in ("temperature_celsius", "dewpoint_celsius", "altimeter_hpa"):
                station[field] = None
            missing.append(station.get("id", "unknown"))
        elif source_fresh:
            station["reporting_lag_seconds"] = round(now - observed_at)
        stations.append(station)
    return {"status": "context_only", "retrieved_at": record.get("timestamp"),
            "data_kind": record.get("data_kind"),
            "stations": stations,
            "fresh_stations": len(stations) - len(missing),
            "expected_stations": record.get("expected_stations", 0),
            "quality": {"complete": not missing,
                        "missing_fields": [f"{station}: missing or stale METAR" for station in missing]},
            "source_url": "https://aviationweather.gov/data/api/"}


@app.get("/api/research/forecast-audit")
async def research_forecast_audit():
    """Prospective binary scoring for the frozen exploratory forecast family."""
    from src.analyzers.online.forecast_ledger import ForecastLedger
    return ForecastLedger().report()


@app.get("/api/predictions")
async def get_predictions():
    """Get active predictions."""
    return {"predictions": get_active_predictions()}


def get_cached_levels(hours: int = 24) -> list[dict]:
    """Get Level 3+ events over the last ``hours``, cached per time window.

    The time-range buttons (1H/24H/3D/7D) pass ``hours``; we must honour it and
    cache per window, otherwise every button returns the same (24h) data.
    """
    # Clamp to the windows the UI actually offers (1h..7d) to avoid silly inputs.
    hours = max(1, min(int(hours), 168))
    slot = _cache["levels"].get(hours)
    if slot and time.time() - slot["timestamp"] < CACHE_TTL:
        return slot["data"]

    anomalies = load_recent_anomalies(hours)
    levels = []
    for a in anomalies:
        formatted = format_level_event(a)
        if formatted:
            levels.append(formatted)
    levels = levels[:50]

    _cache["levels"][hours] = {"data": levels, "timestamp": time.time()}
    return levels


@app.get("/api/levels")
async def get_levels(hours: int = 24):
    """Get recent Level 3+ events over the last ``hours`` (default 24)."""
    return {"levels": get_cached_levels(hours)}


@app.get("/api/activity")
async def get_activity(hours: int = 48, limit: int = 60):
    """Live per-sensor anomaly feed (real detections, newest first)."""
    return {"activity": load_recent_activity(hours, limit)}


@app.get("/api/stats")
async def get_stats():
    """Get system statistics."""
    patterns = load_patterns()
    
    total_patterns = 0
    crypto_patterns = 0
    
    for cond_key, events in patterns.items():
        for event_type, pattern in events.items():
            if pattern["condition_count"] >= 5:
                total_patterns += 1
                if any(x in event_type for x in ["btc", "eth", "blockchain"]):
                    crypto_patterns += 1
    
    return {
        "total_patterns": total_patterns,
        "crypto_patterns": crypto_patterns,
        "pattern_groups": len(patterns),
        "timestamp": time.time()
    }


def load_single_anomaly_sources(date_str: str) -> dict:
    """Per-source count of SOLO (non-cluster) anomalies for a UTC date.

    The digest narrative needs to know whether individual sensors stepped out
    of range on their own, even on days with no cross-domain (L3+) clusters --
    otherwise it would wrongly claim "every source stayed within its normal
    range" on a day that was actually busy with independent anomalies.
    """
    from collections import Counter
    log_file = Path("logs/anomalies") / f"{date_str}.jsonl"
    if not log_file.exists():
        return {}
    counts: Counter = Counter()
    try:
        with open(log_file) as f:
            for line in f:
                try:
                    d = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if "cluster" in d:
                    continue
                src = d.get("sensor_source")
                if src and src != "wikimedia_edits":  # skip only the dead renamed key
                    counts[src] += 1
    except OSError:
        return {}
    return dict(counts)


@app.get("/api/digest")
async def get_digest(date: str | None = None):
    """Daily digest: an honest narrative summary of a day's observations.

    Query param ``date`` (YYYY-MM-DD, UTC) selects a past day; defaults to today.
    Built straight from the raw anomaly log and current predictions.
    """
    date_str = date or date_str_utc()
    clusters = load_anomalies_for_date(date_str)
    # Predictions are only meaningful for "today"; omit for historical dates.
    predictions = get_active_predictions() if date_str == date_str_utc() else []
    single_sources = load_single_anomaly_sources(date_str)
    digest = build_digest(date_str, clusters, predictions,
                          single_source_activity=single_sources)
    # 'Most active' mirrors the Recent Activity feed (same window the dashboard
    # shows), by real activity with nothing suppressed — now that blockchain is
    # counted correctly it no longer drowns out the rest.
    if date_str == date_str_utc():
        recent = load_recent_activity(hours=72)
        if recent:
            top = max(recent, key=lambda r: r.get("count", 0) or 0)
            digest["most_active_source"] = top["source"]
            digest["most_active_count"] = top.get("count", 0) or 0
    return digest


@app.get("/api/all")
async def get_all_data(hours: int = 72):
    """Get all data in one request. ``hours`` selects the levels time window
    (the 1H/24H/3D/7D buttons)."""
    return {
        "predictions": get_active_predictions(),
        "levels": get_cached_levels(hours),
        "timestamp": time.time()
    }


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket for real-time updates."""
    await manager.connect(websocket)

    try:
        # Send initial data (using cache)
        await websocket.send_json({
            "type": "init",
            "predictions": get_active_predictions(),
            "levels": get_cached_levels()
        })

        # Keep connection alive and listen for messages
        while True:
            try:
                # Wait for message with timeout (60 sec to reduce load)
                data = await asyncio.wait_for(websocket.receive_text(), timeout=60)

                if data == "ping":
                    await websocket.send_json({"type": "pong"})
                elif data == "refresh":
                    await websocket.send_json({
                        "type": "refresh",
                        "predictions": get_active_predictions(),
                        "levels": get_cached_levels()
                    })
            except asyncio.TimeoutError:
                # Send lightweight heartbeat
                await websocket.send_json({"type": "heartbeat"})
                
    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception as e:
        logger.error(f"WebSocket error: {e}")
        manager.disconnect(websocket)


# Broadcast function for main.py to call
async def broadcast_prediction(prediction: dict):
    """Broadcast new prediction to all clients."""
    await manager.broadcast({
        "type": "prediction",
        "data": prediction
    })


async def broadcast_level(level: dict):
    """Broadcast new level event to all clients."""
    await manager.broadcast({
        "type": "level",
        "data": level
    })


# Mount static files
@app.get("/static/manifest.json")
async def get_static_manifest():
    """Serve PWA manifest without stale CDN or browser caching."""
    return FileResponse(
        "web/static/manifest.json",
        media_type="application/manifest+json",
        headers={"Cache-Control": "no-cache, no-store, must-revalidate"},
    )


@app.get("/static/sw.js")
async def service_worker():
    """Serve the service worker with no-cache headers so PWA updates reach
    clients promptly instead of being held in the browser cache for a day.
    This explicit route takes precedence over the /static mount below."""
    return FileResponse(
        "web/static/sw.js",
        media_type="application/javascript",
        headers={"Cache-Control": "no-cache, no-store, must-revalidate"},
    )


app.mount("/static", StaticFiles(directory="web/static"), name="static")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8888)
