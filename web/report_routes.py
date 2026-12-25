"""Read-only routes for finished reports and their saved snapshots."""

import json
from pathlib import Path

from fastapi import APIRouter, HTTPException
from fastapi.responses import FileResponse

from src.monitoring.snapshots import SNAPSHOTS

router = APIRouter()
RESEARCH = Path("logs/research")
SNAPSHOT_DIR = Path("logs/snapshots")
# Browsers and Cloudflare may keep a copy for half a minute, and may go on
# showing it for a day if this server stops answering.
CACHE = "public, max-age=30, stale-while-revalidate=60, stale-if-error=86400"


def _report(name: str) -> dict:
    try:
        return json.loads((RESEARCH / f"{name}.json").read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {"status": "unavailable"}


@router.get("/api/research/kp-benchmark")
def kp_benchmark():
    """Storm forecast against NOAA and a rule that sees only the current Kp."""
    return _report("kp-benchmark")


@router.get("/api/research/control-links")
def control_links():
    """Known links and planted coincidences the method is expected to find."""
    return _report("control-links")


@router.get("/api/research/coincidence-year")
def coincidence_year():
    """Status of the one-year coincidence study."""
    return _report("coincidence-year")


@router.get("/api/research/predictions")
def open_predictions():
    """Predictions made before the event, their outcomes and the suspects."""
    return _report("predictions")


@router.get("/api/research/moments")
def strange_moments():
    """Unusual events of several domains close in time. Not evidence."""
    return _report("moments")


@router.head("/snapshots/{name}.json", include_in_schema=False)
@router.get("/snapshots/{name}.json")
def snapshot(name: str):
    if name != "index" and name not in SNAPSHOTS:
        raise HTTPException(status_code=404)
    path = SNAPSHOT_DIR / f"{name}.json"
    if not path.is_file():
        raise HTTPException(status_code=404)
    return FileResponse(path, media_type="application/json", headers={"Cache-Control": CACHE})
