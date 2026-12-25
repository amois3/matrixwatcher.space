"""Tests for the calibrated 1-6h geomagnetic storm ML forecast and API."""

import json
import time

import numpy as np
import pandas as pd

from src.analyzers.offline.space_weather_model import (
    FEATURE_COLS,
    _apply_platt,
    _fit_platt,
    _status_label,
    build_hourly_feature_frame,
    train_model,
)
from src.storage import daylog


def test_build_hourly_features_and_targets():
    n = 30
    df = pd.DataFrame({
        "hour_utc": [1790000000 + i * 3600 for i in range(n)],
        "kp_index": [1.0] * 15 + [5.5] + [2.0] * 14,
        "solar_wind_speed": [400.0 + i * 5 for i in range(n)],
        "solar_wind_density": [3.0] * n,
        "solar_wind_bt": [6.0] * n,
        "solar_wind_bz_gsm": [-2.0] * n,
        "f107_flux": [140.0] * n,
    })
    feat = build_hourly_feature_frame(df)
    for col in FEATURE_COLS:
        assert col in feat.columns
    # Hour 12 looks ahead to hours 13..18, which includes index 15 (Kp=5.5)
    assert feat.loc[12, "target_kp5"] == 1.0
    assert feat.loc[12, "target_kp4"] == 1.0
    # Hour 16 looks ahead to hours 17..22 (all Kp=2.0)
    assert feat.loc[16, "target_kp5"] == 0.0
    assert feat.loc[16, "target_kp4"] == 0.0


def test_platt_calibration_and_status_labels():
    probs = np.array([0.05, 0.1, 0.2, 0.8, 0.9, 0.95])
    y = np.array([0.0, 0.0, 0.0, 1.0, 1.0, 1.0])
    cal = _fit_platt(probs, y)
    out = _apply_platt(probs, cal)
    assert np.all((out > 0.0) & (out < 1.0))
    assert out[-1] > out[0]
    assert _status_label(0.02, 0.05) == ("Quiet", "quiet")
    assert _status_label(0.30, 0.60) == ("Storm Watch", "elevated")
    assert _status_label(0.65, 0.80) == ("Storm Likely", "high")


def test_forecast_endpoint_without_and_with_a_trained_model(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from web import api

    monkeypatch.setattr(api, "STATIC", api.STATIC.resolve())
    monkeypatch.chdir(tmp_path)
    api.shared.clear()
    with TestClient(api.app) as client:
        assert client.get("/api/forecast/space-weather").json() == {"status": "model_not_trained"}

        rng, hours = np.random.default_rng(1), 24 * 100
        start = 1780272000  # 2026-06-01 00:00 UTC
        bz = 6 * np.sin(np.arange(hours) / 9) + rng.normal(0, 1, hours)
        pd.DataFrame({
            "hour_utc": start + np.arange(hours) * 3600,
            "kp_index": np.clip(2 - np.roll(bz, 3) / 2, 0, 9),
            "solar_wind_speed": 420 + rng.normal(0, 30, hours),
            "solar_wind_density": 5 + rng.random(hours),
            "solar_wind_bt": np.abs(bz) + 1,
            "solar_wind_bz_gsm": bz,
            "f107_flux": 140.0,
        }).to_parquet(tmp_path / "hours.parquet")
        train_model(tmp_path / "hours.parquet", tmp_path / "logs/models")

        now = time.time()
        for stream, reading in {
            "solar_wind": {"speed": 500.0, "density": 5.0, "bt": 7.0, "bz_gsm": -6.0},
            "space_weather": {"kp_index": 3.0},
        }.items():
            folder = tmp_path / "logs" / stream
            folder.mkdir(parents=True)
            lines = [json.dumps({"timestamp": now - 300 * step, **reading}) for step in range(5, 0, -1)]
            (folder / f"{daylog.utc_day(now)}.jsonl").write_text("\n".join(lines) + "\n")
        api.shared.clear()
        data = client.get("/api/forecast/space-weather").json()
        assert data["status"] == "ok"
        assert 0.0 <= data["storm_g1_prob"] <= data["active_kp4_prob"] <= 1.0
        assert client.get("/api/observatory").json()["space_weather_forecast"] == data
        # Reading the forecast on the site must not add an entry to the record.
        assert not (tmp_path / "logs/models/kp_live_ledger.jsonl").exists()
