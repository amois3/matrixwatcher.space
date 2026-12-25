"""Tests for the Open-Meteo WeatherSensor.

Pure-function tests (no network) cover the WMO code mapping and the
Open-Meteo response parsing. An optional test verifies a
real fetch when MATRIX_WATCHER_LIVE_TESTS=1 is set: the free API has a daily limit
per address, which shared test machines often use up.
"""

import asyncio
import os
import time

import pytest

from src.sensors.weather_sensor import WeatherSensor, wmo_to_text, parse_open_meteo


# ---------------------------------------------------------------------------
# Pure functions
# ---------------------------------------------------------------------------

def test_wmo_to_text_known_codes():
    assert wmo_to_text(0) == ("Clear", "clear sky")
    assert wmo_to_text(3) == ("Clouds", "overcast")
    assert wmo_to_text(95) == ("Thunderstorm", "thunderstorm")


def test_wmo_to_text_unknown_and_none():
    assert wmo_to_text(None) == ("", "")
    main, desc = wmo_to_text(1234)
    assert main == "Unknown"
    assert "1234" in desc


def test_parse_open_meteo_maps_all_fields():
    payload = {
        "current": {
            "temperature_2m": 12.345,
            "apparent_temperature": 10.0,
            "relative_humidity_2m": 80,
            "surface_pressure": 1013.27,
            "cloud_cover": 75,
            "wind_speed_10m": 4.56,
            "wind_direction_10m": 200,
            "weather_code": 3,
        }
    }
    out = parse_open_meteo(payload, "London", "GB")

    assert out["location"] == "London"
    assert out["country"] == "GB"
    assert out["temperature_celsius"] == 12.3      # rounded to 1 dp
    assert out["feels_like_celsius"] == 10.0
    assert out["humidity_percent"] == 80
    assert out["pressure_hpa"] == 1013.3
    assert out["clouds_percent"] == 75
    assert out["wind_speed_ms"] == 4.6
    assert out["wind_direction_deg"] == 200
    assert out["weather_code"] == 3
    assert out["weather_main"] == "Clouds"
    assert out["weather_description"] == "overcast"


def test_parse_open_meteo_handles_missing_current():
    out = parse_open_meteo({}, "Nowhere", "")
    # No fabricated numbers — missing values stay None
    assert out["temperature_celsius"] is None
    assert out["pressure_hpa"] is None
    assert out["weather_code"] is None
    assert out["location"] == "Nowhere"


# ---------------------------------------------------------------------------
# No-key contract: sensor must NOT require an API key
# ---------------------------------------------------------------------------

def test_sensor_constructs_without_api_key():
    sensor = WeatherSensor(location="New York,US")
    assert sensor._place_name == "New York"
    # api_key path is gone — collect() must not short-circuit on a missing key.


# ---------------------------------------------------------------------------
# Live integration (skipped when offline)
# ---------------------------------------------------------------------------

class _FakeSession:
    """Answers the geocoding and the forecast request like Open-Meteo."""

    forecast_status = 200

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return None

    def get(self, url, **_kwargs):
        body = {"results": [{"latitude": 40.7, "longitude": -74.0, "name": "New York", "country_code": "US"}]}
        status = 200
        if "geocoding" not in url:
            status = self.forecast_status
            body = {
                "current": {"time": int(time.time()) - 300, "interval": 900, "temperature_2m": 3.5,
                            "relative_humidity_2m": 60, "apparent_temperature": 1.0, "surface_pressure": 1012.0,
                            "cloud_cover": 20, "wind_speed_10m": 4.0, "wind_direction_10m": 200, "weather_code": 1},
                "current_units": {"temperature_2m": "°C", "surface_pressure": "hPa", "wind_speed_10m": "m/s"},
            }

        class Reply(_FakeSession):
            async def json(self):
                return body

        reply = Reply()
        reply.status = status
        return reply


def test_collect_reads_the_configured_place(monkeypatch):
    monkeypatch.setattr("src.sensors.weather_sensor.aiohttp.ClientSession", _FakeSession)
    data = asyncio.run(WeatherSensor(location="New York,US").collect()).data
    assert data["error"] is None and data["from_cache"] is False
    assert data["temperature_celsius"] == 3.5 and data["pressure_hpa"] == 1012.0


def test_refused_request_is_reported_as_an_error(monkeypatch):
    monkeypatch.setattr("src.sensors.weather_sensor.aiohttp.ClientSession", _FakeSession)
    monkeypatch.setattr(_FakeSession, "forecast_status", 429)
    data = asyncio.run(WeatherSensor(location="New York,US").collect()).data
    assert data["error"] and data["temperature_celsius"] is None


@pytest.mark.skipif(os.environ.get("MATRIX_WATCHER_LIVE_TESTS") != "1", reason="needs MATRIX_WATCHER_LIVE_TESTS=1")
def test_live_collect_returns_real_data():
    sensor = WeatherSensor(location="New York,US")
    reading = asyncio.run(sensor.collect())

    assert reading.data["error"] is None, f"fetch failed: {reading.data.get('error')}"
    assert reading.data["from_cache"] is False
    temp = reading.data["temperature_celsius"]
    assert temp is not None and -90.0 < temp < 60.0
    assert reading.data["pressure_hpa"] is not None
