"""The public API must stay correct and cheap whatever is asked."""

import asyncio
import json
import threading
import time

import pytest
from fastapi.testclient import TestClient

from src.storage import daylog
from web import api


@pytest.fixture
def client(tmp_path, monkeypatch):
    """Run the API on empty logs; the pages still come from the repository."""
    monkeypatch.setattr(api, "ANOMALIES", tmp_path / "logs/anomalies")
    monkeypatch.setattr(api, "STATIC", api.STATIC.resolve())
    monkeypatch.chdir(tmp_path)
    api.shared.clear()
    with TestClient(api.app) as test_client:
        yield test_client


def store(tmp_path, records, stream="anomalies"):
    folder = tmp_path / "logs" / stream
    folder.mkdir(parents=True, exist_ok=True)
    for record in records:
        with (folder / f"{daylog.utc_day(record['timestamp'])}.jsonl").open("a") as file:
            file.write(json.dumps(record) + "\n")


def detection(ts, source, **extra):
    return {"timestamp": ts, "sensor_source": source, "parameter": f"{source}.x", "value": 5.0, "z_score": 6.0,
            "metadata": {}, **extra}


def test_activity_is_grouped_counted_and_enriched_only_for_returned_rows(client, tmp_path, monkeypatch):
    now = time.time()
    store(tmp_path, [detection(now - 9000 + index, "news") for index in range(300)]
          + [detection(now - 50, "earthquake", metadata={"usgs_id": name, "place": "Sea"}) for name in "ab"])
    calls = []
    monkeypatch.setattr(api, "activity_enrich", lambda *args: calls.append(args) or ("", ""))
    rows = client.get("/api/activity?hours=168").json()["activity"]
    assert sorted((row["source"], row["count"]) for row in rows) == [("earthquake", 1), ("earthquake", 1), ("news", 300)]
    assert len(calls) == 3
    assert len(client.get("/api/activity?hours=168&limit=1").json()["activity"]) == 1
    assert len(calls) == 3  # the second answer came from the shared cache


@pytest.mark.parametrize("path", [
    "/api/activity?hours=169", "/api/activity?hours=0", "/api/activity?limit=1000", "/api/activity?hours=x",
    "/api/levels?hours=100000", "/api/all?hours=-1", "/api/digest?date=../../config", "/api/digest?date=2026-02-30",
])
def test_out_of_range_parameters_are_refused(client, path):
    assert client.get(path).status_code == 422


def test_unverified_quantum_readings_are_hidden(client, tmp_path):
    now = time.time()
    store(tmp_path, [
        detection(now - 10, "quantum_rng", metadata={"measurement_source": "lfdr_idq_quantum"}),
        detection(now - 5, "quantum_rng", metadata={"measurement_source": "random_org_atmospheric"}),
    ])
    rows = client.get("/api/activity").json()["activity"]
    assert [row["count"] for row in rows] == [1]


def test_digest_knows_a_day_without_data_from_a_quiet_day(client, tmp_path):
    day = "2026-12-10"
    start = daylog.day_start(daylog.parse_day(day))
    assert client.get(f"/api/digest?date={day}").status_code == 404
    assert client.get("/api/digest?date=2099-01-01").status_code == 404
    store(tmp_path, [detection(start + 60, "news")])
    api.shared.clear()
    assert client.get(f"/api/digest?date={day}").status_code == 200


def test_place_names_cannot_inject_markup(client, tmp_path):
    now = time.time()
    members = [detection(now, "crypto"), detection(now, "solar_wind"),
               {**detection(now, "earthquake"), "parameter": "earthquake.max_magnitude",
                "metadata": {"place": "<img src=x onerror=alert(1)>"}}]
    store(tmp_path, [{"timestamp": now, "cluster": {"anomalies": members}, "index": {"value": 1}}])
    levels = client.get("/api/levels").json()["levels"]
    assert len(levels) == 1
    assert "<img" not in "".join(levels[0]["sources_formatted"])


def test_a_busy_stream_does_not_push_others_off_the_timeline(client, tmp_path):
    now = time.time()
    store(tmp_path, [detection(now - 80000, "earthquake")]
          + [detection(now - index, "news") for index in range(500)])
    snapshot = client.get("/api/observatory").json()
    domains = {row["domain"] for row in snapshot["timeline_24h"]}
    assert {"geophysics", "human_activity"} <= domains
    counts = {item["id"]: item["anomalies_24h"] for item in snapshot["domains"]}
    assert counts["human_activity"] == 500


def test_no_forecast_is_listed_without_a_holdout_test(client, tmp_path):
    folder = tmp_path / "logs/predictions"
    folder.mkdir(parents=True)
    good = {"event": "e", "timestamp": time.time(), "avg_time_hours": 2, "observations": 50,
            "probability": 80.0, "base_rate": 20.0}
    (folder / "current.json").write_text(json.dumps({"predictions": [good]}))
    assert client.get("/api/predictions").json() == {"predictions": []}
    (folder / "current.json").write_text(json.dumps({"predictions": [{**good, "validated_on_holdout": True}]}))
    assert client.get("/api/predictions").json()["predictions"][0]["skill"] == 60.0


def test_headers_docs_and_head_requests(client):
    page = client.head("/")
    assert page.status_code == 200
    assert "frame-ancestors 'none'" in page.headers["content-security-policy"]
    assert page.headers["x-content-type-options"] == "nosniff"
    assert client.get("/docs").status_code == client.get("/openapi.json").status_code == 404
    answer = client.get("/api/health", headers={"origin": "https://example.org"})
    assert answer.headers["access-control-allow-origin"] == "*"
    assert "access-control-allow-credentials" not in answer.headers


def test_plain_http_is_redirected_behind_the_tunnel(client):
    answer = client.get("/about/?a=1", headers={"host": "matrixwatcher.space", "x-forwarded-proto": "http"},
                        follow_redirects=False)
    assert answer.status_code == 301
    assert answer.headers["location"] == "https://matrixwatcher.space/about/?a=1"


def test_many_callers_share_one_computation():
    started, running = [], threading.Event()

    def slow():
        started.append(1)
        running.wait(0.1)
        return "value"

    async def ask():
        cache = api.SharedCache(max_items=2)
        values = await asyncio.gather(*(cache.get("key", 60, slow) for _ in range(20)))
        for key in range(5):
            await cache.get(key, 60, lambda: None)
        return values, len(cache._values)

    values, kept = asyncio.run(ask())
    assert values == ["value"] * 20 and len(started) == 1 and kept == 2


def test_a_failed_computation_is_not_cached():
    async def ask():
        cache, answers = api.SharedCache(), iter([ValueError("no"), "yes"])

        def build():
            value = next(answers)
            if isinstance(value, Exception):
                raise value
            return value

        with pytest.raises(ValueError):
            await cache.get("key", 60, build)
        return await cache.get("key", 60, build)

    assert asyncio.run(ask()) == "yes"
