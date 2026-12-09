"""Block timestamps and partial blockchain readings must stay auditable."""

import asyncio
from unittest.mock import AsyncMock

from src.sensors.blockchain_sensor import BlockchainSensor


class Response:
    def __init__(self, body, status=200):
        self.body = body
        self.status = status

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return None

    async def json(self):
        return self.body


class Session:
    def __init__(self, body):
        self.body = body
        self.calls = []

    def get(self, url, **_kwargs):
        self.calls.append(url)
        return Response(self.body)


def test_fallback_height_has_no_fabricated_block_time_or_interval():
    sensor = BlockchainSensor(networks=["bitcoin"])
    sensor._last_block_heights["bitcoin"] = 100
    sensor._last_block_times["bitcoin"] = 1_000
    session = Session({"data": {
        "blocks": 101,
        "best_block_hash": "head-101",
        "transactions_24h": 50_000,
        "difficulty": 123.0,
    }})

    result = asyncio.run(sensor._collect_bitcoin_fallback(session))

    assert result["provider"] == "blockchair_stats"
    assert result["block_height"] == 101
    assert result["block_time"] is None
    assert result["source_event_at"] is None
    assert result["tx_count"] is None
    assert result["block_interval_sec"] is None
    assert result["interval_quality"] == "source_block_time_unavailable"
    assert sensor._last_block_heights["bitcoin"] == 100
    assert sensor._last_block_times["bitcoin"] == 1_000


def test_duplicate_height_does_not_move_interval_baseline():
    sensor = BlockchainSensor(networks=["bitcoin"])
    sensor._calculate_interval("bitcoin", 100, 1_000)

    repeated = sensor._calculate_interval("bitcoin", 100, 1_500)
    next_block = sensor._calculate_interval("bitcoin", 101, 1_600)

    assert repeated["block_interval_sec"] is None
    assert next_block["block_interval_sec"] == 600
    assert next_block["interval_quality"] == "source_timestamps"


def test_missing_or_non_monotonic_time_never_creates_interval():
    sensor = BlockchainSensor(networks=["bitcoin"])
    sensor._calculate_interval("bitcoin", 100, 1_000)

    missing = sensor._calculate_interval("bitcoin", 101, None)
    backward = sensor._calculate_interval("bitcoin", 101, 900)
    next_block = sensor._calculate_interval("bitcoin", 102, 1_600)

    assert missing["block_interval_sec"] is None
    assert backward["interval_quality"] == "non_monotonic_source_time"
    assert next_block["block_interval_sec"] == 300


def test_collect_marks_fallback_timestamp_as_partial_quality():
    sensor = BlockchainSensor(networks=["ethereum", "bitcoin"])
    sensor._collect_ethereum = AsyncMock(return_value={
        "network": "ethereum", "block_time": 1_700_000_000,
        "block_time_quality": "source", "interval_anomalous": False,
    })
    sensor._collect_bitcoin = AsyncMock(return_value={
        "network": "bitcoin", "block_time": None,
        "block_time_quality": "unavailable", "interval_anomalous": False,
    })

    reading = asyncio.run(sensor.collect())

    assert reading.data["networks_count"] == 2
    assert reading.data["quality"] == {
        "complete": False,
        "missing_fields": ["bitcoin.source_block_time"],
    }


def test_bitcoin_difficulty_is_derived_from_compact_bits_and_labeled():
    difficulty = BlockchainSensor._difficulty_from_bits(386014917)

    assert difficulty is not None
    assert round(difficulty) == 132_757_073_449_488
    assert BlockchainSensor._difficulty_from_bits("0x17021ec5") == difficulty


def test_invalid_compact_bits_do_not_produce_difficulty():
    for bits in (None, 0, -1, 0x1D80FFFF, 0x2300FFFF, "not-bits"):
        assert BlockchainSensor._difficulty_from_bits(bits) is None
