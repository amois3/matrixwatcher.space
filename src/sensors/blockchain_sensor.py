"""Blockchain Sensor for Matrix Watcher.

Collects blockchain data from Ethereum and Bitcoin networks.
"""

import asyncio
import logging
import math
import time
from typing import Any

import aiohttp

from .base import BaseSensor, SensorConfig
from ..core.types import SensorReading
from ..core.event_bus import EventBus

logger = logging.getLogger(__name__)

# Public API endpoints (no key required)
ETHEREUM_API = "https://api.etherscan.io/api"
ETHEREUM_BLOCKSCOUT = "https://eth.blockscout.com/api/v2"
BITCOIN_API = "https://blockchain.info"
BLOCKCHAIR_API = "https://api.blockchair.com"
PRIMARY_TIMEOUT_SECONDS = 10
DETAIL_TIMEOUT_SECONDS = 5


class BlockchainSensor(BaseSensor):
    """Sensor for collecting blockchain network data.
    
    Monitors:
    - Ethereum: block height, hash, timestamp, tx count, gas used/limit
    - Bitcoin: block height, hash, timestamp, tx count, difficulty
    
    Calculates block_interval_sec and flags genuinely slow blocks (interval > 6x
    the expected time — the far tail of the exponential inter-block distribution).
    
    Example:
        sensor = BlockchainSensor(networks=["ethereum", "bitcoin"])
        reading = await sensor.collect()
        print(f"ETH block: {reading.data['ethereum']['block_height']}")
    """
    
    def __init__(
        self,
        config: SensorConfig | None = None,
        event_bus: EventBus | None = None,
        networks: list[str] | None = None,
        etherscan_api_key: str | None = None
    ):
        """Initialize Blockchain Sensor.
        
        Args:
            config: Sensor configuration
            event_bus: Event bus for publishing
            networks: Networks to monitor (default: ethereum, bitcoin)
            etherscan_api_key: Optional Etherscan API key for higher rate limits
        """
        super().__init__("blockchain", config, event_bus)
        self.networks = networks or ["ethereum", "bitcoin"]
        self.etherscan_api_key = etherscan_api_key
        
        # Track last block times for interval calculation
        self._last_block_times: dict[str, float] = {}
        self._last_block_heights: dict[str, int] = {}
        self._bitcoin_detail_cache: tuple[str, dict[str, Any]] | None = None
        
        # Expected block intervals (seconds)
        self._expected_intervals = {
            "ethereum": 12,  # ~12 seconds
            "bitcoin": 600   # ~10 minutes
        }
    
    async def collect(self) -> SensorReading:
        """Collect blockchain data from all networks."""
        timestamp = time.time()
        networks_data = {}
        any_anomalous = False
        collectors = {
            "ethereum": self._collect_ethereum,
            "bitcoin": self._collect_bitcoin,
        }
        requested = [network for network in self.networks if network in collectors]
        for network in self.networks:
            if network not in collectors:
                logger.warning("Unknown network: %s", network)

        async with aiohttp.ClientSession() as session:
            results = await asyncio.gather(
                *(collectors[network](session) for network in requested),
                return_exceptions=True,
            )
            for network, data in zip(requested, results):
                if isinstance(data, Exception):
                    logger.warning("Failed to collect %s data: %s", network, data)
                    data = None
                if data:
                    networks_data[network] = data
                    if data.get("interval_anomalous"):
                        any_anomalous = True

        missing_fields = []
        for network in requested:
            data = networks_data.get(network)
            if data is None:
                missing_fields.append(f"{network}.reading")
            elif data.get("block_time_quality") != "source":
                missing_fields.append(f"{network}.source_block_time")

        result = {
            "timestamp": timestamp,
            "observed_at": time.time(),
            "networks": networks_data,
            "networks_count": len(networks_data),
            "any_anomalous": any_anomalous,
            "quality": {
                "complete": not missing_fields,
                "missing_fields": missing_fields,
            },
        }
        
        return SensorReading.create(self.name, result)
    
    async def _collect_ethereum(self, session: aiohttp.ClientSession) -> dict[str, Any] | None:
        """Collect Ethereum block data using Blockscout API with retry."""
        # Try Blockscout with retry
        for attempt in range(2):
            try:
                # Use Blockscout public API (no key required)
                async with session.get(
                    f"{ETHEREUM_BLOCKSCOUT}/blocks",
                    params={"type": "block"},
                    timeout=aiohttp.ClientTimeout(total=PRIMARY_TIMEOUT_SECONDS),
                    headers={"Accept": "application/json"}
                ) as response:
                    if response.status != 200:
                        if attempt == 0:
                            logger.debug(f"Blockscout returned status {response.status}, retrying...")
                            await asyncio.sleep(1)
                            continue
                        logger.debug(f"Blockscout returned status {response.status}, trying fallback")
                        return await self._collect_ethereum_fallback(session)
                    data = await response.json()
                    
                if not data.get("items"):
                    if attempt == 0:
                        logger.debug("Blockscout returned no items, retrying...")
                        await asyncio.sleep(1)
                        continue
                    logger.debug("Blockscout returned no items, trying fallback")
                    return await self._collect_ethereum_fallback(session)
                
                block = data["items"][0]
                block_height = block.get("height", 0)
                block_hash = block.get("hash", "")
                block_time = self._parse_source_timestamp(block.get("timestamp"))
                
                tx_count = int(block.get("tx_count", 0) or 0)
                gas_used = int(block.get("gas_used", 0) or 0)
                gas_limit = int(block.get("gas_limit", 1) or 1)
                
                # Calculate block interval
                interval_data = self._calculate_interval("ethereum", block_height, block_time)
                
                return {
                    "network": "ethereum",
                    "provider": "blockscout",
                    "block_height": block_height,
                    "block_hash": block_hash,
                    "block_time": block_time,
                    "source_event_at": block_time,
                    "block_time_quality": "source" if block_time is not None else "unavailable",
                    "tx_count": tx_count,
                    "gas_used": gas_used,
                    "gas_limit": gas_limit,
                    "gas_used_percent": round(gas_used / gas_limit * 100, 2) if gas_limit > 0 else 0,
                    **interval_data
                }
                
            except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                if attempt == 0:
                    logger.debug(f"Ethereum collection failed (network/timeout), retrying: {type(e).__name__}")
                    await asyncio.sleep(1)
                    continue
                logger.warning(f"Failed to collect Ethereum data (network/timeout): {type(e).__name__} - {str(e)}")
                return await self._collect_ethereum_fallback(session)
            except Exception as e:
                if attempt == 0:
                    logger.debug(f"Ethereum collection failed (unexpected), retrying: {type(e).__name__}")
                    await asyncio.sleep(1)
                    continue
                logger.warning(f"Failed to collect Ethereum data (unexpected): {type(e).__name__} - {str(e)}")
                return await self._collect_ethereum_fallback(session)
        
        # Should not reach here, but just in case
        return await self._collect_ethereum_fallback(session)
    
    async def _collect_ethereum_fallback(self, session: aiohttp.ClientSession) -> dict[str, Any] | None:
        """Fallback to Blockchair for Ethereum."""
        try:
            async with session.get(
                f"{BLOCKCHAIR_API}/ethereum/stats",
                timeout=aiohttp.ClientTimeout(total=PRIMARY_TIMEOUT_SECONDS)
            ) as response:
                if response.status != 200:
                    logger.warning(f"Blockchair fallback returned status {response.status}")
                    return None
                data = await response.json()
                stats = data.get("data", {})
            
            if not stats:
                logger.warning("Blockchair returned empty data")
                return None
            
            block_height = stats.get("blocks", 0)
            # Blockchair's aggregate endpoint gives the current height, but not
            # the timestamp of that specific block. Never substitute collection
            # time for the block's event time or feed it into interval analysis.
            interval_data = self._interval_unavailable("source_block_time_unavailable")

            logger.debug(f"Ethereum data collected via Blockchair fallback (block {block_height})")
            
            return {
                "network": "ethereum",
                "provider": "blockchair_stats",
                "block_height": block_height,
                "block_hash": stats.get("best_block_hash", ""),
                "block_time": None,
                "source_event_at": None,
                "block_time_quality": "unavailable",
                # These are not per-block values in the aggregate endpoint.
                "tx_count": None,
                "gas_used": None,
                "gas_limit": None,
                "gas_used_percent": None,
                **interval_data
            }
        except (aiohttp.ClientError, asyncio.TimeoutError) as e:
            logger.warning(f"Ethereum fallback failed (network/timeout): {type(e).__name__} - {str(e)}")
            return None
        except Exception as e:
            logger.warning(f"Ethereum fallback failed (unexpected): {type(e).__name__} - {str(e)}")
            return None
    
    async def _collect_bitcoin(self, session: aiohttp.ClientSession) -> dict[str, Any] | None:
        """Collect Bitcoin block data."""
        try:
            # Try blockchain.info first
            async with session.get(
                f"{BITCOIN_API}/latestblock",
                timeout=aiohttp.ClientTimeout(total=PRIMARY_TIMEOUT_SECONDS)
            ) as response:
                if response.status != 200:
                    return await self._collect_bitcoin_fallback(session)
                latest = await response.json()
            
            block_height = latest["height"]
            block_hash = latest["hash"]
            block_time = self._parse_source_timestamp(latest.get("time"))

            # The latest-block response is sufficient for event timing. Fetch
            # expensive details only when the head changes, and never let that
            # optional request discard a valid block height/time observation.
            details: dict[str, Any] = {}
            details_status = "unavailable"
            details_observed_at = None
            cached = self._bitcoin_detail_cache
            if cached and cached[0] == block_hash:
                details = dict(cached[1])
                details_status = "cached" if details.get("details_status") == "complete" else "unavailable_cached"
                details_observed_at = details.get("details_observed_at")
            else:
                try:
                    async with session.get(
                        f"{BITCOIN_API}/rawblock/{block_hash}",
                        timeout=aiohttp.ClientTimeout(total=DETAIL_TIMEOUT_SECONDS),
                    ) as response:
                        if response.status == 200:
                            block = await response.json()
                            details = {
                                "tx_count": block.get("n_tx", len(block.get("tx", []))),
                                # `bits` is the compact target, not difficulty.
                                "difficulty": block.get("difficulty"),
                                "bits": block.get("bits"),
                            }
                            details_status = "complete"
                            details_observed_at = time.time()
                            self._bitcoin_detail_cache = (
                                block_hash,
                                {
                                    **details,
                                    "details_status": "complete",
                                    "details_observed_at": details_observed_at,
                                },
                            )
                        else:
                            logger.debug("Bitcoin raw-block details returned HTTP %s", response.status)
                except (aiohttp.ClientError, asyncio.TimeoutError) as detail_error:
                    logger.debug("Bitcoin raw-block details unavailable: %s", detail_error)
                if not self._bitcoin_detail_cache or self._bitcoin_detail_cache[0] != block_hash:
                    # Remember failed attempts too. Retrying the same slow
                    # detail endpoint every 10 seconds would recreate the
                    # collection gaps this fallback is intended to avoid.
                    self._bitcoin_detail_cache = (
                        block_hash,
                        {"details_status": "unavailable", "details_observed_at": time.time()},
                    )
                    details_observed_at = self._bitcoin_detail_cache[1]["details_observed_at"]

            tx_count = latest.get("n_tx")
            if tx_count is None:
                tx_count = details.get("tx_count")
            difficulty = details.get("difficulty")
            difficulty_source = "blockchain.info" if difficulty is not None else None
            if difficulty is None:
                difficulty = self._difficulty_from_bits(details.get("bits"))
                if difficulty is not None:
                    difficulty_source = "derived_from_bits"
            
            # Calculate block interval
            interval_data = self._calculate_interval("bitcoin", block_height, block_time)
            
            return {
                    "network": "bitcoin",
                    "provider": "blockchain.info",
                    "block_height": block_height,
                    "block_hash": block_hash,
                    "block_time": block_time,
                    "source_event_at": block_time,
                    "block_time_quality": "source" if block_time is not None else "unavailable",
                    "tx_count": tx_count,
                    "difficulty": difficulty,
                    "difficulty_source": difficulty_source,
                    "bits": details.get("bits"),
                    "details_status": details_status,
                    "details_observed_at": details_observed_at,
                **interval_data
            }
            
        except (aiohttp.ClientError, asyncio.TimeoutError) as e:
            logger.warning(f"Failed to collect Bitcoin data (network/timeout): {type(e).__name__} - {str(e)}")
            return await self._collect_bitcoin_fallback(session)
        except Exception as e:
            logger.warning(f"Failed to collect Bitcoin data (unexpected): {type(e).__name__} - {str(e)}")
            return await self._collect_bitcoin_fallback(session)
    
    async def _collect_bitcoin_fallback(self, session: aiohttp.ClientSession) -> dict[str, Any] | None:
        """Fallback to Blockchair API for Bitcoin."""
        try:
            async with session.get(
                f"{BLOCKCHAIR_API}/bitcoin/stats",
                timeout=aiohttp.ClientTimeout(total=PRIMARY_TIMEOUT_SECONDS)
            ) as response:
                if response.status != 200:
                    return None
                data = await response.json()
                stats = data.get("data", {})
            
            block_height = stats.get("blocks", 0)
            # Blockchair stats are an aggregate snapshot without the timestamp
            # of the current block. Preserve the height but exclude this sample
            # from block-interval calculations.
            interval_data = self._interval_unavailable("source_block_time_unavailable")
            
            return {
                "network": "bitcoin",
                "provider": "blockchair_stats",
                "block_height": block_height,
                "block_hash": stats.get("best_block_hash", ""),
                "block_time": None,
                "source_event_at": None,
                "block_time_quality": "unavailable",
                # The API reports a 24-hour transaction total, not this block's count.
                "tx_count": None,
                "difficulty": stats.get("difficulty"),
                "difficulty_source": "blockchair_stats" if stats.get("difficulty") is not None else None,
                "bits": None,
                **interval_data
            }
            
        except (aiohttp.ClientError, asyncio.TimeoutError) as e:
            logger.warning(f"Bitcoin fallback failed (network/timeout): {type(e).__name__} - {str(e)}")
            return None
        except Exception as e:
            logger.warning(f"Bitcoin fallback failed (unexpected): {type(e).__name__} - {str(e)}")
            return None
    
    def _calculate_interval(
        self, 
        network: str, 
        block_height: int, 
        block_time: float | None
    ) -> dict[str, Any]:
        """Calculate block interval and detect anomalies.
        
        Args:
            network: Network name
            block_height: Current block height
            block_time: Current block timestamp
            
        Returns:
            Interval data dictionary
        """
        try:
            block_time = float(block_time)
        except (TypeError, ValueError, OverflowError):
            return self._interval_unavailable("source_block_time_unavailable")
        if not math.isfinite(block_time) or block_time <= 0:
            return self._interval_unavailable("source_block_time_unavailable")
        try:
            block_height = int(block_height)
        except (TypeError, ValueError):
            return self._interval_unavailable("source_block_height_unavailable")

        last_time = self._last_block_times.get(network)
        last_height = self._last_block_heights.get(network)

        if last_time is None or last_height is None or block_height <= last_height:
            # Duplicate heights do not refresh the interval baseline. This
            # prevents repeated polling and fallback observations from moving
            # the timestamp used when the next block arrives.
            if last_time is None or last_height is None or block_height < last_height:
                self._last_block_times[network] = block_time
                self._last_block_heights[network] = block_height
            return {
                "block_interval_sec": None,
                "interval_anomalous": False,
                "blocks_since_last": 0,
                "interval_quality": "baseline_or_duplicate",
            }
        
        blocks_diff = block_height - last_height
        time_diff = block_time - last_time
        if time_diff <= 0:
            return self._interval_unavailable("non_monotonic_source_time")
        self._last_block_times[network] = block_time
        self._last_block_heights[network] = block_height
        interval_per_block = time_diff / blocks_diff if blocks_diff > 0 else 0
        
        # Block intervals follow a Poisson process, so inter-block times are
        # EXPONENTIALLY distributed: P(interval > k * expected) = e^(-k). A block
        # '2.5x slower than expected' therefore happens e^(-2.5) ~ 8% of the time
        # — completely normal. The old deviation>1.5 threshold fired on ~11.5% of
        # real Bitcoin blocks (measured) and made blockchain 'always on'. A
        # genuinely rare slow block is the far exponential tail: interval > 6x
        # expected (>60 min for Bitcoin, >72 s for Ethereum) ~ e^(-6) ~ 0.25%,
        # empirically ~0.9% for Bitcoin — a real 'stuck block', not normal jitter.
        expected = self._expected_intervals.get(network, 60)
        deviation = abs(interval_per_block - expected) / expected if expected > 0 else 0
        is_anomalous = deviation > 5.0
        
        return {
            "block_interval_sec": round(interval_per_block, 2),
            "interval_anomalous": is_anomalous,
            "interval_deviation_percent": round(deviation * 100, 2),
            "blocks_since_last": blocks_diff,
            "interval_quality": "source_timestamps",
        }

    @staticmethod
    def _parse_source_timestamp(value: Any) -> float | None:
        """Parse a provider timestamp; unknown timestamps remain unknown."""
        if isinstance(value, bool) or value is None:
            return None
        try:
            if isinstance(value, str):
                from datetime import datetime
                parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
                timestamp = parsed.timestamp()
            else:
                timestamp = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        return timestamp if math.isfinite(timestamp) and timestamp > 0 else None

    @staticmethod
    def _interval_unavailable(reason: str) -> dict[str, Any]:
        return {
            "block_interval_sec": None,
            "interval_anomalous": False,
            "blocks_since_last": 0,
            "interval_quality": reason,
        }

    @staticmethod
    def _difficulty_from_bits(value: Any) -> float | None:
        """Derive Bitcoin difficulty from compact nBits without mislabeling bits."""
        if isinstance(value, bool) or value is None:
            return None
        try:
            if isinstance(value, str):
                compact = int(value, 16 if value.lower().startswith("0x") or any(c in "abcdef" for c in value.lower()) else 10)
            else:
                compact = int(value)
                if isinstance(value, float) and value != compact:
                    return None
        except (TypeError, ValueError, OverflowError):
            return None
        if compact <= 0 or compact > 0xFFFFFFFF:
            return None

        exponent = compact >> 24
        mantissa = compact & 0x007FFFFF
        negative = bool(compact & 0x00800000)
        if mantissa == 0 or negative or exponent == 0:
            return None
        if exponent <= 3:
            target = mantissa >> (8 * (3 - exponent))
        else:
            target = mantissa << (8 * (exponent - 3))

        difficulty_one_target = 0xFFFF << 208
        if target <= 0 or target > difficulty_one_target:
            return None
        return difficulty_one_target / target
    
    def get_schema(self) -> dict[str, type]:
        """Get schema for blockchain sensor data."""
        return {
            "timestamp": float,
            "networks": dict,
            "networks_count": int,
            "any_anomalous": bool
        }
