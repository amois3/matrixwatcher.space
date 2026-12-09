"""Tests for the calibrated 1-6h geomagnetic storm ML forecast and API."""

import numpy as np
import pandas as pd

from src.analyzers.offline.space_weather_model import (
    FEATURE_COLS,
    _apply_platt,
    _fit_platt,
    _status_label,
    build_hourly_feature_frame,
)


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


def test_space_weather_forecast_endpoint_and_observatory():
    from fastapi.testclient import TestClient
    from web.api import app

    with TestClient(app) as client:
        fc = client.get("/api/forecast/space-weather")
        obs = client.get("/api/observatory")
    assert fc.status_code == 200
    assert obs.status_code == 200
    data = fc.json()
    assert data.get("status") == "ok"
    assert 0.0 <= data["storm_g1_prob"] <= data["active_kp4_prob"] <= 1.0
    assert "space_weather_forecast" in obs.json()
