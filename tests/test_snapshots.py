import json

import pytest
import requests
from fastapi import FastAPI
from fastapi.testclient import TestClient

from src.monitoring import snapshots
from web import report_routes


class Answer:
    def __init__(self, value, error=False):
        self.value, self.error = value, error
        self.content = json.dumps(value).encode()

    def raise_for_status(self):
        if self.error:
            raise requests.HTTPError("502")

    def json(self):
        return self.value


def test_failed_refresh_keeps_the_last_good_copy(tmp_path):
    snapshots.refresh(tmp_path, "http://x", 100.0, lambda url, timeout: Answer({"v": 1}))
    index = snapshots.refresh(tmp_path, "http://x", 200.0,
                              lambda url, timeout: Answer({"v": 2}, error=url.endswith("/coverage")))
    assert json.loads((tmp_path / "coverage.json").read_text()) == {"v": 1}
    assert json.loads((tmp_path / "forecast.json").read_text()) == {"v": 2}
    entry = index["snapshots"]["coverage"]
    assert entry["ok"] is False and entry["updated_at"] == 100.0


def test_only_wrong_answers_fail_the_job(tmp_path, monkeypatch):
    monkeypatch.setattr("sys.argv", ["snapshots", "--out", str(tmp_path)])

    def fail_with(error):
        def get(url, timeout):
            raise error
        monkeypatch.setattr(snapshots.refresh, "__defaults__", (None, get))

    fail_with(requests.ConnectionError("refused"))
    snapshots.main()
    assert json.loads((tmp_path / "index.json").read_text())["snapshots"]["coverage"]["ok"] is False
    fail_with(requests.HTTPError("500"))
    with pytest.raises(SystemExit):
        snapshots.main()


def test_routes(tmp_path, monkeypatch):
    monkeypatch.setattr(report_routes, "SNAPSHOT_DIR", tmp_path)
    monkeypatch.setattr(report_routes, "RESEARCH", tmp_path)
    app = FastAPI()
    app.include_router(report_routes.router)
    client = TestClient(app)
    assert client.get("/api/research/kp-benchmark").json() == {"status": "unavailable"}
    assert client.get("/snapshots/coverage.json").status_code == 404
    (tmp_path / "coverage.json").write_text('{"v":1}')
    (tmp_path / "secret.json").write_text("{}")
    answer = client.get("/snapshots/coverage.json")
    assert answer.json() == {"v": 1} and "stale-if-error" in answer.headers["cache-control"]
    assert client.head("/snapshots/coverage.json").status_code == 200
    for name in ("secret", "..%2fsecret", "%2e%2e%2fsecret"):
        assert client.get(f"/snapshots/{name}.json").status_code == 404


def test_every_snapshot_points_to_a_real_route():
    from web.api import app
    paths = set(app.openapi()["paths"])
    assert set(snapshots.SNAPSHOTS.values()) <= paths
