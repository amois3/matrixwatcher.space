"""Regression tests for sensor reliability, detector window, lag shift, and pairwise matrix."""

import asyncio
import re
from datetime import datetime, timezone
from pathlib import Path

from src.analyzers.offline.evidence import domain_events, is_wikipedia_zero_dropout
from src.analyzers.offline.lag_lab import shifted_days
from src.analyzers.offline.pairwise_matrix import analyze_matrix
from src.analyzers.online.anomaly_detector import OnlineAnomalyDetector
from src.analyzers.online.hybrid_detector import HybridDetector
from src.core.types import Event, EventType
from src.sensors.quantum_rng_sensor import QuantumRNGSensor, VERIFIED_QUANTUM_SOURCES


def test_lfdr_quantum_provider_tags_verified_hardware_source():
    sensor = QuantumRNGSensor(sample_size=64, provider="lfdr")

    async def fake_lfdr():
        return list(range(64))

    sensor._fetch_lfdr_quantum = fake_lfdr
    reading = asyncio.run(sensor.collect())
    assert reading.data["source"] == "lfdr_idq_quantum"
    assert reading.data["source"] in VERIFIED_QUANTUM_SOURCES
    assert reading.data["quality"]["complete"] is True


def test_lfdr_quantum_passes_hybrid_detector_gate():
    detector = HybridDetector()
    base_ts = 1796000000.0
    for i in range(45):
        evt = Event(
            timestamp=base_ts + i * 300,
            source="quantum_rng",
            event_type=EventType.DATA,
            payload={"source": "lfdr_idq_quantum", "randomness_score": 0.92 + (i % 3) * 0.005},
        )
        detector.process(evt)
    spike = Event(
        timestamp=base_ts + 46 * 300,
        source="quantum_rng",
        event_type=EventType.DATA,
        payload={"source": "lfdr_idq_quantum", "randomness_score": 0.50},
    )
    anomalies = detector.process(spike)
    assert len(anomalies) == 1
    assert anomalies[0].metadata["measurement_source"] == "lfdr_idq_quantum"


def test_wikipedia_zero_dropout_is_rejected_by_detector_and_offline_filter():
    detector = HybridDetector()
    base_ts = 1796000000.0
    for i in range(45):
        detector.process(Event(
            timestamp=base_ts + i * 60,
            source="wikipedia_edits",
            event_type=EventType.DATA,
            payload={"edits_per_sec": 3.5 + (i % 3) * 0.1, "human_edits": 210, "sample_seconds": 60.0, "quality": {"complete": True}},
        ))
    dropout = Event(
        timestamp=base_ts + 46 * 60,
        source="wikipedia_edits",
        event_type=EventType.DATA,
        payload={"edits_per_sec": 0.0, "human_edits": 0, "sample_seconds": 60.0, "quality": {"complete": False}},
    )
    assert detector.process(dropout) == []

    legacy_dropout = {
        "timestamp": 1796000000.0,
        "sensor_source": "wikipedia_edits",
        "value": 0.0,
        "z_score": -3.5,
    }
    legacy_real = {
        "timestamp": 1796000060.0,
        "sensor_source": "wikipedia_edits",
        "value": 8.4,
        "z_score": 4.2,
    }
    assert is_wikipedia_zero_dropout(legacy_dropout) is True
    assert is_wikipedia_zero_dropout(legacy_real) is False
    assert domain_events([legacy_dropout, legacy_real]) == [(1796000060.0, "human_activity")]


def test_online_detector_preserves_full_7d_window_on_high_frequency_stream():
    t0 = 1790000000.0
    # Simulate 2-second ticks across 3 full days (129,600 polls) — sample every 10s here for test speed
    # Using max_points=200 and window_seconds=2000 so thinning kicks in after 100 points at step=10s
    fast = OnlineAnomalyDetector(window_seconds=2000, max_points=200, min_obs=20)
    for i in range(1500):
        fast.process(Event(timestamp=t0 + i * 2.0, source="crypto", event_type=EventType.DATA, payload={"x": float(i % 5)}))
    win = fast._win["crypto.x"]
    span = win[-1][0] - win[0][0]
    assert span >= 1900.0, f"expected ~2000s span, got {span}s"


def test_lag_lab_partial_month_shift_stays_within_observed_days():
    import random
    # Only days 1..5 of December observed
    base = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc).timestamp()
    times = [base + d * 86400 for d in range(5)]
    bounds = {(2026, 12): (int(base // 86400), int((base + 4 * 86400) // 86400))}
    rng = random.Random(123)
    for _ in range(50):
        shifted = shifted_days(times, rng, bounds)
        for ts in shifted:
            dt = datetime.fromtimestamp(ts, timezone.utc)
            assert 1 <= dt.day <= 5, f"shifted outside observed partial month: day={dt.day}"


def test_pairwise_matrix_and_observatory_api():
    base = 1790300000.0
    records = [
        {"timestamp": base + 10, "sensor_source": "solar_wind"},
        {"timestamp": base + 7200, "sensor_source": "space_weather"},
        {"timestamp": base + 20, "sensor_source": "crypto"},
        {"timestamp": base + 30, "sensor_source": "earthquake"},
    ]
    mat = analyze_matrix(records, after=base - 10, iterations=10)
    assert len(mat["domains"]) == 7
    assert len(mat["simultaneous_pairs"]) == 21
    assert len(mat["directed_pairs"]) == 42
    assert mat["calibration"]["source"] == "solar_wind"
    assert mat["calibration"]["target"] == "space_weather"

    from fastapi.testclient import TestClient
    from web.api import app

    with TestClient(app) as client:
        resp = client.get("/api/observatory")
    assert resp.status_code == 200
    data = resp.json()
    assert len(data["domains"]) == 7
    assert "verdict" in data
    assert "timeline_24h" in data


def test_planned_number_of_shifts_lets_a_real_link_pass_the_correction():
    unit = (Path(__file__).resolve().parents[1] / "ops/systemd/matrix-watcher-research.service").read_text()
    shifts = int(re.search(r"pairwise_matrix .*--iterations (\d+)", unit).group(1))
    assert 42 / (shifts + 1) < 0.05
