"""Outages and restarts must not lose data or invent events."""

import asyncio
import json
import time
from unittest.mock import AsyncMock

import pytest

from src.analyzers.online.hybrid_detector import HybridDetector
from src.config.config_manager import ConfigManager
from src.core.scheduler import Scheduler
from src.core.types import Event, EventType
from src.sensors import blockchain_sensor
from src.sensors.blockchain_sensor import BlockchainSensor
from src.sensors.crypto_sensor import CryptoSensor
from src.sensors.news_sensor import NewsSensor
from src.sensors.quantum_rng_sensor import QuantumRNGSensor, quantum_source


def test_live_quantum_event_reaches_the_detector():
    """The event's own ``source`` field once hid the device name."""
    sensor = QuantumRNGSensor(sample_size=512, provider="lfdr")
    sensor._fetch_lfdr_quantum = AsyncMock(return_value=[index * 97 % 256 for index in range(512)])
    event = asyncio.run(sensor.collect()).to_event()
    assert quantum_source(event.payload) == "lfdr_idq_quantum"
    detector = HybridDetector()
    detector.process(event)
    assert detector.state()["adaptive"]["windows"]


def test_blockchain_uses_the_next_provider_and_rests_the_failed_one():
    sensor = BlockchainSensor(networks=["ethereum"])
    broken, working = AsyncMock(side_effect=RuntimeError("down")), AsyncMock(return_value={"block_height": 5, "block_time": 1000.0})
    providers = [("first", broken), ("second", working)]
    for _ in range(3):
        assert asyncio.run(sensor._first_available("ethereum", providers))["block_height"] == 5
    assert broken.await_count == 1 and working.await_count == 3


def test_blockchain_still_tries_when_every_provider_rests():
    sensor = BlockchainSensor(networks=["ethereum"])
    broken = AsyncMock(side_effect=RuntimeError("down"))
    for _ in range(2):
        asyncio.run(sensor._first_available("ethereum", [("only", broken)]))
    assert broken.await_count == 2
    assert blockchain_sensor.PROVIDER_REST_MAX_SECONDS >= blockchain_sensor.PROVIDER_REST_SECONDS


class FakeSession:
    """Answers GET requests from a function of the address."""

    def __init__(self, answer):
        self.answer = answer

    def get(self, url, **_kwargs):
        status, body = self.answer(url)

        class Reply:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *_):
                return None

            async def json(self):
                return body

            async def text(self):
                return body

        reply = Reply()
        reply.status = status
        return reply


def test_prices_come_from_the_second_host_when_the_first_refuses():
    asked = []

    def answer(url):
        asked.append(url)
        return (200, {"ok": 1}) if "data-api" in url else (451, None)

    sensor, session = CryptoSensor(), FakeSession(answer)
    assert asyncio.run(sensor._get_json(session, "ticker/24hr", "BTCUSDT")) == {"ok": 1}
    assert asyncio.run(sensor._get_json(session, "ticker/24hr", "BTCUSDT")) == {"ok": 1}
    assert len(asked) == 3  # the working host is asked first afterwards


def test_prices_return_to_the_main_host_after_a_few_minutes(monkeypatch):
    asked, main_is_down = [], [True]

    def answer(url):
        asked.append("mirror" if "data-api" in url else "main")
        return (503, None) if main_is_down[0] and asked[-1] == "main" else (200, {"ok": 1})

    clock = [1000.0]
    monkeypatch.setattr("src.sensors.crypto_sensor.time.time", lambda: clock[0])
    sensor, session = CryptoSensor(), FakeSession(answer)

    def ask():
        asked.clear()
        assert asyncio.run(sensor._get_json(session, "ticker/24hr", "BTCUSDT")) == {"ok": 1}
        return list(asked)

    assert ask() == ["main", "mirror"]
    clock[0] += 299
    assert ask() == ["mirror"]
    clock[0] += 1
    assert ask() == ["main", "mirror"]  # still down: the mirror stands in again
    main_is_down[0] = False
    clock[0] += 300
    assert ask() == ["main"]
    assert ask() == ["main"]


def test_headlines_after_a_gap_are_a_baseline_not_a_burst():
    def rss(*titles):
        return "<rss><channel>" + "".join(f"<item><title>{title}</title></item>" for title in titles) + "</channel></rss>"

    sensor, feed = NewsSensor(), {"url": "u", "name": "n"}

    def poll(*titles):
        _, stats = asyncio.run(sensor._collect_feed(FakeSession(lambda _: (200, rss(*titles))), feed))
        return stats["new_items"]

    assert poll("a", "b") == 0
    assert poll("a", "b", "c") == 1
    sensor._feed_last_success["n"] -= sensor.max_gap_seconds + 1
    assert poll("a", "b", "c", "d", "e") == 0
    assert poll("a", "f") == 1


def test_detector_continues_after_a_restart():
    now = time.time()
    first = HybridDetector()
    for index in range(400):
        first.process(Event(timestamp=now - 40000 + index * 100, source="solar_wind", event_type=EventType.DATA,
                            payload={"speed": 400.0 + index % 7, "density": 5.0, "bt": 4.0, "bz_gsm": 0.5}))
    saved = json.loads(json.dumps(first.state()))
    second = HybridDetector()
    second.load_state(saved, now)
    spike = Event(timestamp=now, source="solar_wind", event_type=EventType.DATA,
                  payload={"speed": 900.0, "density": 5.0, "bt": 4.0, "bz_gsm": 0.5})
    expected = [item.parameter for item in first.process(spike)]
    assert expected and [item.parameter for item in second.process(spike)] == expected


def test_a_task_waits_for_a_free_slot_instead_of_losing_its_turn():
    scheduler, ran = Scheduler(max_concurrent=1), []
    scheduler.register_task("slow", lambda: time.sleep(0.5), 60)
    scheduler.register_task("second", lambda: ran.append(1), 60)
    for name, delay in (("slow", 0), ("second", 0.1)):
        scheduler._tasks[name]._next_run = time.time() + delay
    scheduler.start()
    deadline = time.time() + 5
    while not ran and time.time() < deadline:
        time.sleep(0.05)
    scheduler.stop()
    assert ran


@pytest.mark.parametrize("text,error", [(None, FileNotFoundError), ("{", ValueError), ("[]", ValueError)])
def test_missing_or_broken_config_stops_the_start(tmp_path, text, error):
    path = tmp_path / "config.json"
    if text is not None:
        path.write_text(text)
    with pytest.raises(error):
        ConfigManager(str(path)).load()
