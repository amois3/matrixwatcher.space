"""Matrix Watcher web API.

The collector writes the logs, this process only reads them. Rules that keep
the public site responsive:

* anything that reads more than one small report runs in a worker thread;
* expensive answers are shared through ``SharedCache``, so a thousand visitors
  cause one read, not a thousand;
* every query parameter is bounded before it reaches the disk.
"""

import asyncio
import json
import logging
import os
import time
from collections import Counter, OrderedDict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import aiohttp
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, RedirectResponse, Response
from fastapi.staticfiles import StaticFiles
from starlette.middleware.gzip import GZipMiddleware

from src.analyzers.offline.evidence import is_wikipedia_zero_dropout
from src.analyzers.online.cluster_detector import source_domain
from src.analyzers.online.digest_generator import build_digest, date_str_utc
from src.monitoring import site_data, web_push
from src.monitoring.coverage import _latest_reading, get_coverage, merge_collector_health
from src.storage import daylog
from web import site_files
from web.report_routes import kp_benchmark, router as report_router
from web.formatting import (
    activity_enrich, domain_level, domain_live_metric, format_level_event,
    human_anomaly_summary, verified_quantum_anomaly,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# The interactive docs are a development tool; the public API is described in
# the repository.
app = FastAPI(title="Matrix Watcher API", version="1.1.0",
              docs_url=None, redoc_url=None, openapi_url=None)
app.include_router(report_router)
app.include_router(site_files.router)

STATIC = Path("web/static")
ANOMALIES = Path("logs/anomalies")
REPORT_MAX_AGE = 172800
MAX_WINDOW_HOURS = 168
MIN_LEVEL = 3
# Rows older than the detector rebuild (2026-05-31 19:14 UTC) came from the
# retired detector and stay out of the live feed.
SYSTEM_EPOCH = 1780254840.0
# A forecast is listed only when it passed a holdout test, has enough scored
# cases and beats the base rate by this many percentage points.
SKILL_THRESHOLD_PP = 10.0
MIN_OBS_TO_SHOW = 30


class SharedCache:
    """Small time-limited cache in which one caller computes and the rest wait."""

    def __init__(self, max_items: int = 64):
        self.max_items = max_items
        self._values: OrderedDict[Any, tuple[float, Any]] = OrderedDict()
        self._locks: dict[Any, asyncio.Lock] = {}

    def clear(self) -> None:
        self._values.clear()
        self._locks.clear()

    def _fresh(self, key: Any, ttl: float) -> tuple[bool, Any]:
        stored = self._values.get(key)
        if stored and time.monotonic() - stored[0] < ttl:
            self._values.move_to_end(key)
            return True, stored[1]
        return False, None

    async def get(self, key: Any, ttl: float, build: Callable[..., Any], *args: Any) -> Any:
        """Return the shared value; ``build`` runs in a thread unless it is async."""
        hit, value = self._fresh(key, ttl)
        if hit:
            return value
        async with self._locks.setdefault(key, asyncio.Lock()):
            hit, value = self._fresh(key, ttl)
            if hit:
                return value
            if asyncio.iscoroutinefunction(build):
                value = await build(*args)
            else:
                value = await asyncio.to_thread(build, *args)
            self._values[key] = (time.monotonic(), value)
            while len(self._values) > self.max_items:
                oldest, _ = self._values.popitem(last=False)
                if not self._locks[oldest].locked():
                    del self._locks[oldest]
        return value


shared = SharedCache()

# Read-only data for any site; the push endpoints check the origin themselves.
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=False,
                   allow_methods=["GET", "HEAD"], allow_headers=["Content-Type"])
app.add_middleware(GZipMiddleware, minimum_size=1024)

_CSP = "; ".join((
    "default-src 'self'",
    # The remote hosts are the optional analytics, loaded only after the visitor
    # agrees, and Cloudflare's own visit counter.
    "script-src 'self' https://www.googletagmanager.com https://static.cloudflareinsights.com",
    "style-src 'self'", "font-src 'self'",
    "img-src 'self' data: https://*.google-analytics.com https://www.googletagmanager.com",
    "connect-src 'self' https://*.google-analytics.com https://*.analytics.google.com https://cloudflareinsights.com",
    "object-src 'none'", "base-uri 'self'", "form-action 'self'", "frame-ancestors 'none'",
))
_SECURITY_HEADERS = {
    "Content-Security-Policy": _CSP,
    "Strict-Transport-Security": "max-age=31536000",
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "strict-origin-when-cross-origin",
    "Permissions-Policy": "camera=(), microphone=(), geolocation=(), payment=(), usb=()",
}


@app.middleware("http")
async def site_policy(request: Request, call_next):
    """Canonical host, HTTPS, and headers that apply to every answer."""
    url = request.url
    if url.hostname == "www.matrixwatcher.space":
        return RedirectResponse(str(url.replace(scheme="https", netloc="matrixwatcher.space")), status_code=301)
    if (request.headers.get("x-forwarded-proto") == "http"
            and url.hostname not in ("localhost", "127.0.0.1")):
        return RedirectResponse(str(url.replace(scheme="https")), status_code=301)
    response = await call_next(request)
    for name, value in _SECURITY_HEADERS.items():
        response.headers.setdefault(name, value)
    if url.path.startswith("/api/"):
        response.headers["X-Robots-Tag"] = "noindex, nofollow"
        response.headers.setdefault("Cache-Control", "no-store")
    elif url.path.startswith("/static/"):
        # The site's own files carry their version in the address and set their
        # own header (web/site_files.py). Nobody may remember a missing file.
        found = response.status_code in (200, 304)
        response.headers.setdefault("Cache-Control", "public, max-age=86400" if found else "no-store")
    return response


def _shown_level(record: dict) -> int:
    """Domain level of a stored cluster, or 0 when it is not shown."""
    level = domain_level(record) if "cluster" in record else 0
    return level if level >= MIN_LEVEL else 0


def _unique_clusters(records) -> list[dict]:
    """Keep one record per minute, level and set of sources."""
    seen, unique = set(), []
    for record in records:
        level = _shown_level(record)
        if not level:
            continue
        cluster = record["cluster"]
        sources = tuple(sorted({item.get("sensor_source", "") for item in cluster.get("anomalies", [])}))
        key = (int(record["timestamp"] // 60), level, sources)
        if key not in seen:
            seen.add(key)
            unique.append({**record, "cluster": {**cluster, "level": level}})
    return unique


def load_recent_anomalies(hours: int = 24) -> list[dict]:
    """Clusters of three or more domains in the last ``hours``, newest first."""
    now = time.time()
    records = _unique_clusters(daylog.iter_records(ANOMALIES, now - hours * 3600, now + 60))
    records.sort(key=lambda record: record["timestamp"], reverse=True)
    return records[:100]


def _shown_in_activity(record: dict) -> bool:
    source = record.get("sensor_source")
    if "cluster" in record or not source or source == "wikimedia_edits":
        return False  # wikimedia_edits was renamed to wikipedia_edits on 2026-06-03
    if is_wikipedia_zero_dropout(record):
        return False
    if source == "crypto":
        try:
            return abs(float(record.get("value"))) >= 1.0  # below 1% an hour is not a sharp move
        except (TypeError, ValueError):
            return True
    return source != "quantum_rng" or verified_quantum_anomaly(record)


def load_recent_activity(hours: int = 48, limit: int = 60) -> list[dict]:
    """Newest individual detection per source, with the number of detections.

    Distinct USGS earthquakes stay separate rows. Records are grouped first and
    only the rows that are returned get their texts, so the cost does not grow
    with the length of the window.
    """
    now = time.time()
    newest: dict[Any, dict] = {}
    counts: Counter = Counter()
    for record in daylog.iter_records(ANOMALIES, max(SYSTEM_EPOCH, now - hours * 3600), now + 60):
        if not _shown_in_activity(record):
            continue
        source = record["sensor_source"]
        event_id = (record.get("metadata") or {}).get("usgs_id")
        key = (source, event_id) if event_id else source
        counts[key] += 1
        if key not in newest or record["timestamp"] > newest[key]["timestamp"]:
            newest[key] = record
    rows = []
    for key in sorted(newest, key=lambda item: newest[item]["timestamp"], reverse=True)[:limit]:
        record = newest[key]
        metadata = record.get("metadata") or {}
        source, reason = record["sensor_source"], metadata.get("reason") or ""
        detail, context = activity_enrich(source, record.get("parameter", ""), record.get("value"),
                                          reason, record["timestamp"], metadata)
        rows.append({
            "timestamp": record["timestamp"], "source": source,
            "parameter": record.get("parameter", ""), "value": record.get("value"),
            "z_score": record.get("z_score"), "reason": reason,
            "severity": metadata.get("severity", "medium"),
            "method": metadata.get("detection_method", ""),
            "event_id": metadata.get("usgs_id"),
            "detail": detail, "context": context, "count": counts[key],
        })
    return rows


def _load_day(day) -> tuple[list[dict], dict[str, int], int]:
    """Clusters, solo detections per source and number of stored rows of a UTC day."""
    start = daylog.day_start(day)
    clusters, solo, rows = [], Counter(), 0
    for record in daylog.iter_records(ANOMALIES, start, start + daylog.DAY_SECONDS):
        rows += 1
        if "cluster" in record:
            clusters.append(record)
        elif record.get("sensor_source") not in (None, "wikimedia_edits"):
            solo[record["sensor_source"]] += 1
    return _unique_clusters(clusters), dict(solo), rows


def get_active_predictions(use_cache: bool = True) -> list[dict]:
    """Forecasts that passed the public gate, best skill first.

    The gate is deliberately strict: a pattern found while searching the logs
    is not listed until someone has tested it on later data and recorded
    ``validated_on_holdout`` together with the event's ``base_rate``. Nothing
    has passed so far, so the list is empty. ``use_cache`` is kept for callers;
    the file is small and always read fresh.
    """
    try:
        stored = json.loads(Path("logs/predictions/current.json").read_text(encoding="utf-8"))
        candidates = stored.get("predictions") or []
    except (OSError, ValueError, AttributeError):
        return []
    best: dict[str, dict] = {}
    cutoff = time.time() - 86400
    for item in candidates:
        base_rate = item.get("base_rate")
        if (item.get("validated_on_holdout") is not True or not isinstance(base_rate, (int, float))
                or item.get("timestamp", 0) <= cutoff or item.get("avg_time_hours", 0) < 0.5
                or item.get("observations", item.get("condition_count", 0)) < MIN_OBS_TO_SHOW):
            continue
        skill = round(item.get("probability", 0) - base_rate, 1)
        event = item.get("event", "unknown")
        if skill >= SKILL_THRESHOLD_PP and skill > best.get(event, {}).get("skill", float("-inf")):
            best[event] = {**item, "skill": skill}
    return sorted(best.values(), key=lambda item: item["skill"], reverse=True)


# ---------------------------------------------------------------- pages

_NO_CACHE = {"Cache-Control": "no-cache, no-store, must-revalidate"}
_DAY = {"Cache-Control": "public, max-age=86400"}
_FILES = {
    "/": ("index.html", None, _NO_CACHE),
    "/about/": ("seo/about.html", None, {"Cache-Control": "public, max-age=900"}),
    "/methodology/": ("seo/methodology.html", None, {"Cache-Control": "public, max-age=900"}),
    "/data-sources/": ("seo/data-sources.html", None, {"Cache-Control": "public, max-age=900"}),
    "/research/": ("seo/research.html", None, {"Cache-Control": "public, max-age=900"}),
    # At the origin root so that the installed app is controlled at / too.
    "/sw.js": ("sw.js", "application/javascript", _NO_CACHE),
    "/static/sw.js": ("sw.js", "application/javascript", _NO_CACHE),
    "/static/manifest.json": ("manifest.json", "application/manifest+json", _NO_CACHE),
    "/sitemap.xml": ("sitemap.xml", "application/xml", None),
    "/robots.txt": ("robots.txt", "text/plain", None),
    "/llms.txt": ("llms.txt", "text/markdown; charset=utf-8", None),
    # Search engines want a site icon whose address does not change, so these
    # stay outside the versioned folder.
    "/favicon.ico": ("favicon.ico", "image/x-icon", _DAY),
    "/favicon.svg": ("site/icon.svg", "image/svg+xml", _DAY),
    "/favicon-192.png": ("site/icon-192.png", "image/png", _DAY),
    "/apple-touch-icon.png": ("site/icon-180.png", "image/png", _DAY),
}


def _serve_file(route: str) -> None:
    name, media_type, headers = _FILES[route]
    # Read at start, together with the files these pages ask for.
    if name.endswith(".html") or name == "sw.js":
        body = site_files.versioned(name)

        async def serve():
            return Response(body, media_type=media_type or "text/html", headers=headers)
    else:
        async def serve():
            return FileResponse(STATIC / name, media_type=media_type, headers=headers)

    app.add_api_route(route, serve, methods=["GET", "HEAD"], name=route)


for _route in _FILES:
    _serve_file(_route)


@app.api_route("/api/health", methods=["GET", "HEAD"])
async def health():
    """The web process answers. Collector health is in /api/coverage."""
    return {"status": "ok", "timestamp": time.time()}


# ---------------------------------------------------------------- push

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


# ---------------------------------------------------------------- collection

async def _collector_health() -> dict | None:
    port = int(os.environ.get("MATRIX_WATCHER_HEALTH_PORT", "8080"))
    try:
        timeout = aiohttp.ClientTimeout(total=1.0)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(f"http://127.0.0.1:{port}/health") as response:
                return await response.json() if response.status == 200 else None
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
        return None


async def _build_coverage() -> dict:
    report, live = await asyncio.gather(asyncio.to_thread(get_coverage), _collector_health())
    return merge_collector_health(report, live)


@app.get("/api/coverage")
async def coverage():
    """Collector freshness, completeness and actual processing health."""
    return await shared.get("coverage", 10, _build_coverage)


# ---------------------------------------------------------------- research

def _report(path: str | Path, missing: str = "unavailable", max_age: float | None = REPORT_MAX_AGE,
            ages_when: str | None = None) -> dict:
    """Read a scheduled report. An old one is reported as stale, never shown as current."""
    try:
        report = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {"status": missing}
    if not isinstance(report, dict):
        return {"status": missing}
    ages = max_age is not None and (ages_when is None or report.get("status") == ages_when)
    if ages and time.time() - report.get("generated_at", 0) > max_age:
        return {"status": "stale", "generated_at": report.get("generated_at")}
    return report


@app.get("/api/evidence")
def evidence():
    """Read the last scheduled, explicitly exploratory multi-window analysis."""
    return _report(os.environ.get("MATRIX_WATCHER_EVIDENCE_PATH", "logs/evidence/current.json"))


@app.get("/api/research/quality")
def research_quality():
    """Last scheduled sampling audit, with cache metadata kept server-side."""
    report = _report("logs/research/quality.json")
    report.pop("files", None)
    return report


@app.get("/api/research/lags")
def research_lags():
    """Fixed-family exploratory lag comparisons; no predictive claims."""
    return _report("logs/research/lags.json")


@app.get("/api/research/prospective-multiscale")
def research_prospective_multiscale():
    """Frozen future screen; no interim significance or validated claim."""
    return _report("logs/research/prospective-multiscale.json", ages_when="collecting_no_interim_test")


@app.get("/api/research/findings")
def research_findings():
    """Manually published findings with independent replication evidence."""
    return {"status": "published_registry", "findings": web_push.public_findings()}


@app.get("/api/research/matrix")
def research_matrix():
    """Pairwise 7x7 cross-domain coincidence and lag matrix."""
    return _report("logs/research/matrix.json")


@app.get("/api/research/ml-probe")
def research_ml_probe():
    """Walk-forward nonlinear ML cross-domain probe results (weekly run)."""
    return _report("logs/research/ml_probe.json", missing="not_run_yet", max_age=None)


def _build_forecast() -> dict:
    snapshot = _report("logs/models/kp_live_forecast.json", max_age=360)
    if snapshot.get("generated_at") and snapshot.get("status") != "stale":
        return snapshot
    try:
        from src.analyzers.offline.space_weather_model import predict_and_score_live
        return predict_and_score_live(Path("logs"), Path("logs/models"), False)
    except Exception:
        logger.exception("Space weather forecast is unavailable")
        return {"status": "unavailable"}


@app.get("/api/forecast/space-weather")
async def forecast_space_weather():
    """Live calibrated 1-6h geomagnetic storm (Kp) ML forecast & self-scoring ledger."""
    return await shared.get("forecast", 60, _build_forecast)


def _build_forecast_audit() -> dict:
    from src.analyzers.online.forecast_ledger import ForecastLedger
    return ForecastLedger().report()


@app.get("/api/research/forecast-audit")
async def research_forecast_audit():
    """Prospective binary scoring for the frozen exploratory forecast family."""
    return await shared.get("forecast-audit", 60, _build_forecast_audit)


# ---------------------------------------------------------------- observatory

TIMELINE_PER_DOMAIN = 40


def _load_timeline(now: float) -> tuple[list[dict], dict[str, int]]:
    """Individual detections of the last 24 hours and their number per domain."""
    timeline: dict[str, list[dict]] = {}
    for record in daylog.iter_records(ANOMALIES, now - 86400, now + 60):
        source = record.get("sensor_source")
        if ("cluster" in record or not source or source == "wikimedia_edits"
                or is_wikipedia_zero_dropout(record)):
            continue
        domain = source_domain(source)
        title, detail = human_anomaly_summary(record)
        timeline.setdefault(domain, []).append({
            "timestamp": record.get("observed_at") or record["timestamp"],
            "domain": domain, "source": source, "title": title, "detail": detail,
            "severity": (record.get("metadata") or {}).get("severity", "medium"),
        })
    counts = {domain: len(rows) for domain, rows in timeline.items()}
    shown = []
    for rows in timeline.values():
        # A busy stream must not push the rare ones off the chart.
        shown += sorted(rows, key=lambda row: row["timestamp"], reverse=True)[:TIMELINE_PER_DOMAIN]
    return sorted(shown, key=lambda row: row["timestamp"], reverse=True), counts


def _build_observatory(cov: dict, forecast: dict) -> dict:
    now, logs = time.time(), Path("logs")
    ev, lags, prosp, mat = evidence(), research_lags(), research_prospective_multiscale(), research_matrix()
    findings = web_push.public_findings()
    timeline, counts_24h = _load_timeline(now)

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
            "live_metric": domain_live_metric(logs, dom_id, now),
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
        "timeline_24h": timeline,
        "matrix": mat,
        "ml_probe": research_ml_probe(),
        "space_weather_forecast": forecast,
    }


async def _observatory() -> dict:
    cov, forecast = await asyncio.gather(coverage(), forecast_space_weather())
    return await asyncio.to_thread(_build_observatory, cov, forecast)


@app.get("/api/observatory")
async def observatory():
    """Unified, plain-language summary of all streams and studies."""
    return await shared.get("observatory", 15, _observatory)


_readings = site_data.EventStore(verified_quantum_anomaly)


async def _site() -> dict:
    reports = {
        "coverage": await coverage(), "forecast": await forecast_space_weather(),
        "evidence": evidence(), "matrix": research_matrix(), "study": research_prospective_multiscale(),
        "benchmark": kp_benchmark(), "findings": web_push.public_findings(),
    }
    return await asyncio.to_thread(site_data.build, Path("logs"), _readings, reports, time.time())


@app.get("/api/site")
async def site():
    """Readings, coverage and finished numbers behind the public page."""
    return await shared.get("site", 30, _site)


# ---------------------------------------------------------------- context

@app.get("/api/context/fireballs")
def context_fireballs():
    """Delayed NASA catalogue entries; publication lag is deliberately visible."""
    record = _latest_reading(Path("logs"), "fireball", time.time())
    if not record:
        return {"status": "unavailable", "events": []}
    return {"status": "context_only", "retrieved_at": record.get("timestamp"),
            "events": (record.get("events") or [])[:5],
            "source_url": "https://ssd-api.jpl.nasa.gov/doc/fireball.html"}


@app.get("/api/context/network")
def context_network():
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
def context_weather_grid():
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
def context_stations():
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


# ---------------------------------------------------------------- events

def get_cached_levels(hours: int = 24) -> list[dict]:
    """Up to 50 events of level 3 and more over the last ``hours``."""
    events = (format_level_event(record) for record in load_recent_anomalies(hours))
    return [event for event in events if event][:50]


async def _levels(hours: int) -> list[dict]:
    return await shared.get(("levels", hours), 15, get_cached_levels, hours)


@app.get("/api/predictions")
def get_predictions():
    """Forecasts that passed the public gate; normally none."""
    return {"predictions": get_active_predictions()}


@app.get("/api/levels")
async def get_levels(hours: int = Query(24, ge=1, le=MAX_WINDOW_HOURS)):
    """Level 3+ events over the last ``hours`` (at most a week)."""
    return {"levels": await _levels(hours)}


@app.get("/api/activity")
async def get_activity(hours: int = Query(48, ge=1, le=MAX_WINDOW_HOURS),
                       limit: int = Query(60, ge=1, le=100)):
    """Live per-sensor detections, newest first."""
    rows = await shared.get(("activity", hours), 15, load_recent_activity, hours, 100)
    return {"activity": rows[:limit]}


@app.get("/api/all")
async def get_all_data(hours: int = Query(72, ge=1, le=MAX_WINDOW_HOURS)):
    """Forecasts and level 3+ events in one request."""
    return {"predictions": await asyncio.to_thread(get_active_predictions),
            "levels": await _levels(hours), "timestamp": time.time()}


def _build_stats() -> dict:
    patterns = _report("logs/patterns/patterns.json", max_age=None)
    if "status" in patterns:
        patterns = {}
    kept = [event for events in patterns.values() if isinstance(events, dict)
            for event, pattern in events.items() if pattern.get("condition_count", 0) >= 5]
    return {
        "total_patterns": len(kept),
        "crypto_patterns": sum(any(name in event for name in ("btc", "eth", "blockchain")) for event in kept),
        "pattern_groups": len(patterns),
        "timestamp": time.time(),
    }


@app.get("/api/stats")
async def get_stats():
    """Size of the pattern table."""
    return await shared.get("stats", 60, _build_stats)


def _build_digest(date: str) -> dict | None:
    today = date == date_str_utc()
    clusters, solo, rows = _load_day(daylog.parse_day(date))
    if not rows and not today:
        return None
    digest = build_digest(date, clusters, get_active_predictions() if today else [],
                          single_source_activity=solo)
    if today:
        recent = load_recent_activity(hours=72)
        if recent:
            top = max(recent, key=lambda row: row["count"])
            digest["most_active_source"], digest["most_active_count"] = top["source"], top["count"]
    return digest


@app.get("/api/digest")
async def get_digest(date: str | None = None):
    """Plain summary of one UTC day (``date`` as YYYY-MM-DD, today by default)."""
    wanted = date or date_str_utc()
    day = daylog.parse_day(wanted)
    if day is None:
        raise HTTPException(status_code=422, detail="date must be YYYY-MM-DD")
    digest = None
    if day <= datetime.now(timezone.utc).date():
        digest = await shared.get(("digest", wanted), 60, _build_digest, wanted)
    if digest is None:
        raise HTTPException(status_code=404, detail="No observations are stored for this day")
    return digest


app.mount("/static", StaticFiles(directory=STATIC), name="static")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host=os.environ.get("MATRIX_WATCHER_WEB_HOST", "127.0.0.1"),
                port=int(os.environ.get("MATRIX_WATCHER_WEB_PORT", "8888")))
