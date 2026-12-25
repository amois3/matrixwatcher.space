"""Blockchain Sensor for Matrix Watcher.

Collects blockchain data from Ethereum and Bitcoin networks.
"""

import asyncio
import logging
import math
import time
from functools import partial
from typing import Any, Awaitable, Callable

import aiohttp

from .base import BaseSensor, SensorConfig
from ..core.types import SensorReading
from ..core.event_bus import EventBus

logger = logging.getLogger(__name__)

# Public API endpoints (no key required). Several independent operators serve
# the same block header, so one operator's outage cannot stop the stream.
ETHEREUM_RPC_PROVIDERS = (
    ("publicnode_rpc", "https://ethereum-rpc.publicnode.com"),
    ("drpc_rpc", "https://eth.drpc.org"),
    ("cloudflare_rpc", "https://cloudflare-eth.com"),
)
ETHEREUM_BLOCKSCOUT = "https://eth.blockscout.com/api/v2"
BITCOIN_API = "https://blockchain.info"
BITCOIN_ESPLORA_PROVIDERS = (
    ("mempool.space", "https://mempool.space/api/v1/blocks"),
    ("blockstream.info", "https://blockstream.info/api/blocks"),
)
BLOCKCHAIR_API = "https://api.blockchair.com"
PRIMARY_TIMEOUT_SECONDS = 10
DETAIL_TIMEOUT_SECONDS = 5
RPC_TIMEOUT_SECONDS = 6
PROVIDER_REST_SECONDS = 60
PROVIDER_REST_MAX_SECONDS = 3600
# Ethereum has a slot every 12 s. Bitcoin gaps of an hour are ordinary.
MAX_BLOCK_AGE_SECONDS = {"ethereum": 600}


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
        self._provider_failures: dict[tuple[str, str], int] = {}
        self._provider_retry_at: dict[tuple[str, str], float] = {}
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
        """Newest Ethereum block from the first provider that answers."""
        providers = [(name, partial(self._ethereum_rpc, session, name, url))
                     for name, url in ETHEREUM_RPC_PROVIDERS]
        providers.append(("blockscout", partial(self._ethereum_blockscout, session)))
        providers.append(("blockchair_stats", partial(self._collect_ethereum_fallback, session)))
        return await self._first_available("ethereum", providers)

    async def _first_available(
        self,
        network: str,
        providers: list[tuple[str, Callable[[], Awaitable[dict[str, Any] | None]]]],
    ) -> dict[str, Any] | None:
        """Ask providers in order and rest each one that fails.

        A provider that is down or limits us is skipped for a growing time, so
        one outage neither slows every poll nor turns into a flood of retries.
        """
        now = time.monotonic()
        ready = [item for item in providers
                 if self._provider_retry_at.get((network, item[0]), 0.0) <= now]
        if not ready:
            ready = [min(providers, key=lambda item: self._provider_retry_at[(network, item[0])])]
        stale = None
        for name, fetch in ready:
            key = (network, name)
            try:
                data = await fetch()
                if not data:
                    raise ValueError("no usable block in the response")
            except Exception as error:
                failures = self._provider_failures.get(key, 0) + 1
                self._provider_failures[key] = failures
                pause = min(PROVIDER_REST_MAX_SECONDS, PROVIDER_REST_SECONDS * 2 ** min(failures - 1, 10))
                self._provider_retry_at[key] = time.monotonic() + pause
                logger.warning("%s provider %s failed (%s: %s); next try in %.0f s",
                               network, name, type(error).__name__, error, pause)
                continue
            self._provider_failures.pop(key, None)
            self._provider_retry_at.pop(key, None)
            limit = MAX_BLOCK_AGE_SECONDS.get(network)
            block_time = data.get("block_time")
            if limit and block_time is not None and time.time() - block_time > limit:
                # This node may have stopped syncing. Another one decides
                # whether the chain itself stands still.
                logger.warning("%s provider %s serves an old block", network, name)
                if stale is None or data["block_height"] > stale["block_height"]:
                    stale = data
                continue
            if block_time is None and stale is not None:
                return self._with_interval(network, stale)
            return self._with_interval(network, data)
        return self._with_interval(network, stale) if stale else None

    def _with_interval(self, network: str, data: dict[str, Any]) -> dict[str, Any]:
        """Add interval fields once, for the block that is really reported."""
        if "interval_quality" in data:
            return data
        return {**data, **self._calculate_interval(network, data["block_height"], data["block_time"])}

    async def _ethereum_rpc(self, session: aiohttp.ClientSession, name: str, url: str) -> dict[str, Any]:
        """Read the head block over the standard Ethereum JSON-RPC interface."""
        async with session.post(
            url,
            json={"jsonrpc": "2.0", "id": 1, "method": "eth_getBlockByNumber",
                  "params": ["latest", False]},
            timeout=aiohttp.ClientTimeout(total=RPC_TIMEOUT_SECONDS),
        ) as response:
            if response.status != 200:
                raise ValueError(f"HTTP {response.status}")
            body = await response.json(content_type=None)
        block = body.get("result") if isinstance(body, dict) else None
        if not isinstance(block, dict):
            error = body.get("error") if isinstance(body, dict) else None
            raise ValueError(f"RPC error: {str(error)[:120]}")
        block_time = self._parse_source_timestamp(int(block["timestamp"], 16))
        gas_used, gas_limit = int(block["gasUsed"], 16), int(block["gasLimit"], 16)
        return {
            "network": "ethereum",
            "provider": name,
            "block_height": int(block["number"], 16),
            "block_hash": block["hash"],
            "block_time": block_time,
            "source_event_at": block_time,
            "block_time_quality": "source" if block_time is not None else "unavailable",
            "tx_count": len(block.get("transactions") or []),
            "gas_used": gas_used,
            "gas_limit": gas_limit,
            "gas_used_percent": round(gas_used / gas_limit * 100, 2) if gas_limit > 0 else 0,
        }

    async def _ethereum_blockscout(self, session: aiohttp.ClientSession) -> dict[str, Any]:
        """Blockscout explorer. It can refuse servers with a browser challenge."""
        async with session.get(
            f"{ETHEREUM_BLOCKSCOUT}/blocks",
            params={"type": "block"},
            timeout=aiohttp.ClientTimeout(total=RPC_TIMEOUT_SECONDS),
            headers={"Accept": "application/json"},
        ) as response:
            if response.status != 200:
                raise ValueError(f"HTTP {response.status}")
            data = await response.json()
        block = data["items"][0]
        block_time = self._parse_source_timestamp(block.get("timestamp"))
        gas_used = int(block.get("gas_used") or 0)
        gas_limit = int(block.get("gas_limit") or 0)
        return {
            "network": "ethereum",
            "provider": "blockscout",
            "block_height": int(block["height"]),
            "block_hash": block.get("hash", ""),
            "block_time": block_time,
            "source_event_at": block_time,
            "block_time_quality": "source" if block_time is not None else "unavailable",
            "tx_count": int(block.get("transactions_count", block.get("tx_count")) or 0),
            "gas_used": gas_used,
            "gas_limit": gas_limit,
            "gas_used_percent": round(gas_used / gas_limit * 100, 2) if gas_limit > 0 else 0,
        }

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
        """Newest Bitcoin block from the first provider that answers."""
        providers = [("blockchain.info", partial(self._bitcoin_blockchain_info, session))]
        providers += [(name, partial(self._bitcoin_esplora, session, name, url))
                      for name, url in BITCOIN_ESPLORA_PROVIDERS]
        providers.append(("blockchair_stats", partial(self._collect_bitcoin_fallback, session)))
        return await self._first_available("bitcoin", providers)

    async def _bitcoin_esplora(self, session: aiohttp.ClientSession, name: str, url: str) -> dict[str, Any]:
        """Explorers with the Esplora block list, which includes block times."""
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=RPC_TIMEOUT_SECONDS)) as response:
            if response.status != 200:
                raise ValueError(f"HTTP {response.status}")
            block = (await response.json())[0]
        block_time = self._parse_source_timestamp(block.get("timestamp"))
        difficulty = block.get("difficulty")
        return {
            "network": "bitcoin",
            "provider": name,
            "block_height": int(block["height"]),
            "block_hash": block["id"],
            "block_time": block_time,
            "source_event_at": block_time,
            "block_time_quality": "source" if block_time is not None else "unavailable",
            "tx_count": block.get("tx_count"),
            "difficulty": difficulty,
            "difficulty_source": name if difficulty is not None else None,
            "bits": block.get("bits"),
            "details_status": "complete",
            "details_observed_at": time.time(),
        }

    async def _bitcoin_blockchain_info(self, session: aiohttp.ClientSession) -> dict[str, Any]:
        """blockchain.info head block, with details fetched once per block."""
        async with session.get(
            f"{BITCOIN_API}/latestblock",
            timeout=aiohttp.ClientTimeout(total=PRIMARY_TIMEOUT_SECONDS)
        ) as response:
            if response.status != 200:
                raise ValueError(f"HTTP {response.status}")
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
        }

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
