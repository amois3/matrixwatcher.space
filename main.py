#!/usr/bin/env python3
"""Matrix Watcher v1.0 - Main Entry Point.

System for discovering hidden patterns and anomalies in digital reality.
"""

import asyncio
import logging
import os
import signal
import time
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from typing import Callable

from src.config import ConfigManager
from src.core.event_bus import EventBus
from src.core.scheduler import Scheduler
from src.core.types import EventType, AnomalyEvent
from src.storage import StorageManager
from src.analyzers.online.hybrid_detector import HybridDetector
from src.analyzers.online.cluster_detector import ClusterDetector
from src.analyzers.online.anomaly_index import AnomalyIndexCalculator
from src.analyzers.online.historical_pattern_tracker import HistoricalPatternTracker, Condition
from src.analyzers.online.forecast_ledger import ForecastLedger
from src.analyzers.online.timing import anomaly_clocks
from src.sensors import (
    SystemSensor,
    TimeDriftSensor,
    NetworkSensor,
    RandomSensor,
    CryptoSensor,
    BlockchainSensor,
    WeatherSensor,
    NewsSensor,
)
from src.sensors.base import BaseSensor, SensorConfig as SensorOptions
from src.sensors.earthquake_sensor import EarthquakeSensor
from src.sensors.space_weather_sensor import SpaceWeatherSensor
from src.sensors.solar_activity_sensor import SolarActivitySensor
from src.sensors.solar_wind_sensor import SolarWindSensor
from src.sensors.earth_tides_sensor import EarthTidesSensor
from src.sensors.wikipedia_edits_sensor import WikipediaEditsSensor
from src.sensors.volcanic_activity_sensor import VolcanicActivitySensor
from src.sensors.fireball_sensor import FireballSensor
from src.sensors.ripe_atlas_sensor import RipeAtlasSensor
from src.sensors.weather_grid_sensor import WeatherGridSensor
from src.sensors.remote_stations_sensor import RemoteStationsSensor
from src.sensors.quantum_rng_sensor import QuantumRNGSensor, VERIFIED_QUANTUM_SOURCES, quantum_source
from src.monitoring import HealthMonitor
from src.storage.atomic import read_json, write_json

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler()]
)
logger = logging.getLogger(__name__)
logging.getLogger("src.core.scheduler").setLevel(logging.WARNING)


PREDICTIONS_PATH = Path("logs/predictions/current.json")
PREDICTION_STYLES = (
    ("pump", ("📈", "#00ff88")), ("dump", ("📉", "#ff4444")),
    ("volatility", ("⚡", "#ffaa00")), ("blockchain", ("⛓️", "#8888ff")),
    ("earthquake", ("🌍", "#ff9500")), ("solar", ("☀️", "#ffee00")),
)
# Stored and shown, but never sent to the anomaly detector: shared upstream
# models, delayed catalogues and repeated reports are not independent votes.
CONTEXT_SENSORS = frozenset({"fireball", "ripe_atlas", "weather_grid", "remote_stations"})
# A hung connection must not silence a sensor for ever.
COLLECTION_TIMEOUT_SECONDS = 300


class MatrixWatcher:
    """Main application class."""
    
    def __init__(self, config_path: str = "config.json"):
        self.config_manager = ConfigManager(config_path)
        self.config = self.config_manager.load()
        
        self.event_bus = EventBus()
        self.scheduler = Scheduler()
        self.storage = StorageManager(
            base_path=self.config.storage.base_path,
            compression=self.config.storage.compression,
            max_file_size_mb=self.config.storage.max_file_size_mb,
            buffer_size=self.config.storage.buffer_size
        )
        self.anomaly_detector = HybridDetector(
            event_bus=self.event_bus,
            anomaly_log_dir=Path(self.config.storage.base_path) / "anomalies",
        )
        self.cluster_detector = ClusterDetector(
            cluster_window_seconds=self.config.analysis.cluster_window_seconds,
            precursor_window_seconds=3600.0
        )
        # Enhanced system with Anomaly Index
        self.anomaly_index = AnomalyIndexCalculator(baseline_window_hours=24)
        
        # Historical Pattern Tracker for probabilistic estimates
        self.pattern_tracker = HistoricalPatternTracker(storage_path="logs/patterns")
        self.forecast_ledger = ForecastLedger()
        
        self.health_monitor = HealthMonitor(
            host=os.environ.get("MATRIX_WATCHER_HEALTH_HOST", "127.0.0.1"),
            port=int(os.environ.get("MATRIX_WATCHER_HEALTH_PORT", "8080")),
            failure_threshold=3,
            on_sensor_disabled=self._on_sensor_disabled
        )
        
        self._running = False
        self._sensors = {}
        self._loop = None
        self._pipeline_stats = {
            "started_at": time.time(), "events_processed": 0,
            "anomalies_detected": 0, "clusters_persisted": 0,
            "events_dropped": 0, "last_event_drop_at": None,
            "errors": 0, "last_error": None, "last_error_at": None,
            "last_event_at": None,
        }
        self._last_pipeline_status_write = 0.0
        self._state_path = Path(self.config.storage.base_path) / "state" / "detector.json"
        self._restore_detector_state()

    def _on_sensor_disabled(self, sensor_name: str):
        """Handle sensor being disabled — log only (no external notifications)."""
        logger.warning(f"Sensor {sensor_name} was disabled due to failures")

    def _record_sensor_reading(self, name: str, reading):
        quality = reading.data.get("quality") or {}
        if quality.get("complete") is False:
            missing = quality.get("missing_pairs") or quality.get("failed_feeds") or quality.get("missing_fields") or []
            self.health_monitor.record_degraded(name, f"Partial reading: {', '.join(map(str, missing))}")
        else:
            self.health_monitor.record_success(name)
    
    def _restore_detector_state(self):
        """Continue with the baselines and latches of the previous process.

        Without this every restart shortened the seven-day baselines to the
        new uptime and reported ongoing conditions as new anomalies.
        """
        state = read_json(self._state_path, {})
        try:
            if state:
                self.anomaly_detector.load_state(state, now=time.time())
                logger.info("Detector state restored from %s", self._state_path)
        except Exception:
            logger.exception("Detector state could not be restored; starting with empty baselines")

    def _save_detector_state(self):
        try:
            write_json(self._state_path, {"saved_at": time.time(), **self.anomaly_detector.state()},
                       backup=True, separators=(",", ":"))
        except Exception:
            logger.exception("Detector state could not be saved")

    def _on_loop(self, callback: Callable[[], None]) -> None:
        """Run periodic work on the event loop, which owns all analysis state.

        Scheduler threads used to read these dictionaries while the loop
        changed them.
        """
        if self._loop and not self._loop.is_closed():
            self._loop.call_soon_threadsafe(callback)

    def _save_patterns(self):
        """Save pattern tracker data periodically."""
        try:
            self.pattern_tracker.save()
            
            # Log calibration stats
            stats = self.pattern_tracker.get_calibration_stats()
            if stats["total_patterns"] > 0:
                logger.info(
                    f"Pattern Tracker: {stats['total_patterns']} patterns, "
                    "calibration unavailable until forecasts are scored against outcomes"
                )
        except Exception as e:
            logger.error(f"Error saving patterns: {e}")
    
    def _write_predictions(self, predictions: list[dict]) -> None:
        """Keep the legacy pattern list of the last 24 hours for the site."""
        now = time.time()
        active = [
            item for item in predictions
            if item.get("timestamp", 0) > now - 24 * 3600
            and item.get("category") != "earthquake"  # Unvalidated legacy associations are not forecasts
        ]
        active.sort(key=lambda item: (-item["probability"], item["avg_time_hours"]))
        write_json(PREDICTIONS_PATH, {
            "predictions": active[:50],
            "last_update": now,
            "last_update_str": datetime.fromtimestamp(now, timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        }, indent=2)

    def _refresh_predictions_file(self):
        """Drop expired entries even when no new anomaly arrives."""
        try:
            data = read_json(PREDICTIONS_PATH)
            if isinstance(data, dict):
                self._write_predictions(data.get("predictions", []))
        except Exception:
            logger.exception("Could not refresh the predictions file")

    def _save_predictions_to_file(self, condition: Condition, probabilities: dict):
        """Merge the estimates of one condition into the predictions file."""
        try:
            data = read_json(PREDICTIONS_PATH, {})
            existing = data.get("predictions", []) if isinstance(data, dict) else []
            new = []
            for event_type, estimate in probabilities.items():
                icon, color = next((style for word, style in PREDICTION_STYLES if word in event_type),
                                   ("📊", "#8888ff"))
                entry = {
                    "id": f"{condition.to_key()}_{event_type}",
                    "condition": condition.to_key(),
                    "condition_level": condition.level,
                    "condition_sources": list(dict.fromkeys(condition.sources)),
                    "event": event_type,
                    "description": estimate.get("description", event_type),
                    "probability": round(estimate["probability"] * 100),
                    "avg_time_hours": round(estimate["avg_time_hours"], 1),
                    "observations": estimate["observations"],
                    "occurrences": estimate.get("occurrences", 0),
                    "category": estimate.get("category", "other"),
                    "icon": icon,
                    "color": color,
                    "timestamp": condition.timestamp,
                }
                if estimate.get("region"):
                    entry["region"] = estimate["region"]
                new.append(entry)
            replaced = {item["id"] for item in new}
            self._write_predictions([item for item in existing if item.get("id") not in replaced] + new)
        except Exception:
            logger.exception("Could not save predictions")

    def _log_anomaly_index(self):
        """Log current Anomaly Index periodically."""
        logger.debug("_log_anomaly_index: Starting")
        try:
            # Get recent anomalies from cluster detector
            recent_anomalies = []
            current_time = time.time()
            
            logger.debug(f"_log_anomaly_index: Checking {len(self.cluster_detector._recent_anomalies)} recent anomalies")
            
            # Get all anomalies from _recent_anomalies deque
            for item in self.cluster_detector._recent_anomalies:
                if current_time - item["timestamp"] < 300:  # Last 5 minutes
                    recent_anomalies.append(item["anomaly"])
            
            # Calculate index
            if recent_anomalies:
                snapshot = self.anomaly_index.calculate(recent_anomalies)
            else:
                # No recent anomalies - create empty snapshot
                snapshot = self.anomaly_index.calculate([])
            
            # Log to storage
            self.storage.write_record("anomaly_index", {
                "timestamp": snapshot.timestamp,
                "source": "anomaly_index",
                "index": snapshot.index,
                "breakdown": snapshot.breakdown,
                "baseline_ratio": snapshot.baseline_ratio,
                "status": snapshot.status,
                "active_anomalies_count": len(recent_anomalies)
            })
            
            # Log to console if elevated or every 10 runs
            if snapshot.status != "normal":
                logger.info(f"Anomaly Index: {snapshot.index:.1f}/100 ({snapshot.status})")
        
        except Exception as e:
            logger.error(f"Error logging anomaly index: {e}")
            import traceback
            logger.error(traceback.format_exc())
    
    def _write_pipeline_status(self, force: bool = False):
        """Publish processing health atomically for the website and watchdog."""
        now = time.time()
        if not force and now - self._last_pipeline_status_write < 60:
            return
        try:
            write_json("logs/pipeline_status.json", {**self._pipeline_stats, "updated_at": now})
            self._last_pipeline_status_write = now
        except OSError:
            logger.exception("Could not publish pipeline status")

    def _handle_anomaly(self, anomaly: AnomalyEvent):
        """Run cluster / pattern / prediction analysis for an anomaly.

        Always runs — independent of any external notifier. The PWA reads the
        files written here (``logs/anomalies/*.jsonl``, ``logs/predictions/current.json``)
        as the single source of truth.
        """
        # Detect cluster (returns level 1-5)
        cluster = self.cluster_detector.add_anomaly(anomaly)
        if not cluster:
            return

        # Anomaly Index across the cluster's anomalies
        index_snapshot = self.anomaly_index.calculate(cluster.anomalies)

        # Record condition for pattern tracking (unique sources only)
        unique_sources = sorted(set(a.sensor_source for a in cluster.anomalies))
        condition = Condition(
            timestamp=cluster.timestamp,
            level=cluster.level,
            sources=unique_sources,
            anomaly_index=index_snapshot.index,
            baseline_ratio=index_snapshot.baseline_ratio,
        )
        # Persist the measurement before optional pattern analysis. A failure in
        # the latter must never erase evidence of a detected coincidence.
        self.storage.write_anomaly({
            "source": "anomalies",
            "cluster": {
                "level": cluster.level,
                "timestamp": cluster.timestamp,
                "probability": cluster.probability,
                "domains": list(cluster.domains),
                "source_count": cluster.source_count,
                "anomalies": [a.to_dict() for a in cluster.anomalies]
            },
            "index": {
                "value": index_snapshot.index,
                "status": index_snapshot.status,
                "baseline_ratio": index_snapshot.baseline_ratio,
                "breakdown": index_snapshot.breakdown
            },
            "probabilities": {},
            "timestamp": time.time()
        })
        self._pipeline_stats["clusters_persisted"] += 1
        self.pattern_tracker.record_condition(condition)
        probabilities = self.pattern_tracker.get_probabilities(condition, category_filter=None)
        if probabilities:
            self._save_predictions_to_file(condition, probabilities)

    def _process_data_event(self, event):
        """Handle all observations on one event loop, in arrival order."""
        self._pipeline_stats["events_processed"] += 1
        self._pipeline_stats["last_event_at"] = time.time()
        if event.source == "quantum_rng" and quantum_source(event.payload) not in VERIFIED_QUANTUM_SOURCES:
            # Legacy fallback samples are atmospheric/local entropy, not ANU
            # quantum measurements. Never train or correlate on them.
            self._write_pipeline_status()
            return
        try:
            payload = getattr(event, "payload", None)
            if payload:
                self.pattern_tracker.check_events(payload)
        except Exception as exc:
            self._record_pipeline_error("event analysis", event, exc)
        try:
            anomalies = self.anomaly_detector.process(event)
        except Exception as exc:
            self._record_pipeline_error("anomaly detection", event, exc)
            anomalies = []
        for anomaly in anomalies:
            try:
                self._pipeline_stats["anomalies_detected"] += 1
                detected_at = time.time()
                record = anomaly.to_dict()
                record.update(anomaly_clocks(anomaly, event, detected_at))
                self.storage.write_anomaly(record)
                self.anomaly_detector.mark_persisted(anomaly)
                if getattr(self, "forecast_ledger", None) is not None:
                    self.forecast_ledger.record_anomaly(anomaly, detected_at)
                self._handle_anomaly(anomaly)
            except Exception as exc:
                self._record_pipeline_error("cluster analysis", event, exc)
        self._write_pipeline_status()

    def _record_pipeline_error(self, stage: str, event, exc: Exception):
        self._pipeline_stats["errors"] += 1
        self._pipeline_stats["last_error"] = f"{stage}: {type(exc).__name__}: {exc}"
        self._pipeline_stats["last_error_at"] = time.time()
        logger.error("%s failed for %s", stage, getattr(event, "source", "unknown"), exc_info=exc)
        self._write_pipeline_status(force=True)
    
    def _build_sensor(self, name: str, settings) -> BaseSensor:
        """Create one sensor from its config section."""
        params = settings.custom_params or {}
        options = SensorOptions(custom_params=params)
        logs = Path(self.config.storage.base_path)
        builders: dict[str, Callable[[], BaseSensor]] = {
            "system": SystemSensor,
            "time_drift": TimeDriftSensor,
            "network": NetworkSensor,
            "random": RandomSensor,
            "crypto": CryptoSensor,
            "blockchain": BlockchainSensor,
            "weather": lambda: WeatherSensor(location=params.get("location")),
            "news": lambda: NewsSensor(max_gap_seconds=3 * settings.interval_seconds),
            "earthquake": lambda: EarthquakeSensor(min_magnitude=params.get("min_magnitude", 4.5)),
            "space_weather": SpaceWeatherSensor,
            "solar_activity": SolarActivitySensor,
            "solar_wind": SolarWindSensor,
            # Computed locally and logged as a covariate only: it is not in the
            # detector's feature list, so it produces no anomalies.
            "earth_tides": lambda: EarthTidesSensor(config=options),
            "fireball": FireballSensor,
            "ripe_atlas": RipeAtlasSensor,
            "weather_grid": WeatherGridSensor,
            "remote_stations": RemoteStationsSensor,
            "wikipedia_edits": lambda: WikipediaEditsSensor(config=options, log_dir=logs / "wikipedia_edits"),
            "volcanic_activity": lambda: VolcanicActivitySensor(log_dir=logs / "volcanic_activity"),
            "quantum_rng": lambda: QuantumRNGSensor(
                sample_size=params.get("sample_size", 1024),
                anu_api_key=self.config.api_keys.get("anu_qrng"),
                provider=params.get("provider", "anu"),
            ),
        }
        return builders[name]()

    async def _collect(self, name: str, sensor: BaseSensor) -> None:
        """Collect once: store the raw reading first, then analyse it.

        Sensors get no event bus, so a reading can never reach the detector
        without its raw record being on disk.
        """
        try:
            reading = await asyncio.wait_for(sensor.safe_collect(), COLLECTION_TIMEOUT_SECONDS)
            if reading is None:
                error = getattr(sensor, "_last_error", None)
                self.health_monitor.record_failure(name, str(error or "Collection returned no reading"))
                return
            # Quantum records keep the device that produced the sample in
            # ``source``; for every other sensor it is the sensor name.
            self.storage.write_record(name, {
                "timestamp": reading.timestamp, "source": name, **reading.data})
            if hasattr(sensor, "confirm_persisted"):
                sensor.confirm_persisted(reading)
            self._record_sensor_reading(name, reading)
            if name not in CONTEXT_SENSORS and sensor.should_publish(reading):
                self.event_bus.publish(reading.to_event())
        except TimeoutError:
            logger.error("Sensor %s did not finish within %s s", name, COLLECTION_TIMEOUT_SECONDS)
            self.health_monitor.record_failure(name, "Collection timed out")
        except Exception as error:
            logger.exception("Sensor %s failed", name)
            self.health_monitor.record_failure(name, str(error))

    def _setup_sensors(self):
        """Create every enabled sensor and schedule it with the periodic tasks."""
        for name, settings in self.config.sensors.items():
            if not settings.enabled:
                continue
            try:
                sensor = self._build_sensor(name, settings)
            except KeyError:
                logger.error("Unknown sensor in the configuration: %s", name)
                continue
            except Exception as error:
                # One broken section must not stop the other sensors.
                logger.exception("Sensor %s could not be created", name)
                self.health_monitor.register_sensor(name)
                self.health_monitor.record_failure(name, str(error))
                continue
            self._sensors[name] = sensor
            self.health_monitor.register_sensor(name)
            self.scheduler.register_task(
                name, lambda n=name, s=sensor: asyncio.run(self._collect(n, s)),
                interval=settings.interval_seconds,
            )

        for name, callback, interval in (
            ("anomaly_index_logger", self._log_anomaly_index, 60.0),
            ("pattern_tracker_save", self._save_patterns, 300.0),
            ("detector_state_save", self._save_detector_state, 300.0),
            ("predictions_refresh", self._refresh_predictions_file, 60.0),
        ):
            self.scheduler.register_task(name, partial(self._on_loop, callback), interval=interval)
        # Settlement reads many log files, so it stays in its own thread. The
        # ledger has a lock for that.
        self.scheduler.register_task("forecast_settlement", self.forecast_ledger.settle_due, interval=300.0)
        logger.info("Registered %d sensors and the periodic tasks", len(self._sensors))

    def _setup_event_handlers(self):
        """Set up event bus handlers."""
        def on_data(event):
            # call_soon_threadsafe also queues callbacks while the loop is
            # between run_until_complete turns. Checking is_running() here
            # dropped valid observations during that small transition window.
            if self._loop and not self._loop.is_closed():
                try:
                    self._loop.call_soon_threadsafe(self._process_data_event, event)
                    return
                except RuntimeError:
                    # The loop can close between is_closed() and scheduling.
                    pass
            self._pipeline_stats["events_dropped"] += 1
            self._pipeline_stats["last_event_drop_at"] = time.time()
            logger.error(
                "Data event could not be queued for analysis (loop unavailable): %s",
                getattr(event, "source", "unknown"),
            )
        
        self.event_bus.subscribe(on_data, event_types=[EventType.DATA])
    
    async def start_async(self):
        """Start Matrix Watcher asynchronously."""
        logger.info("Starting Matrix Watcher v1.0")
        
        self._setup_sensors()
        self._setup_event_handlers()
        
        # Start health monitor
        await self.health_monitor.start()
        
        self._running = True
        self._write_pipeline_status(force=True)
        self.scheduler.start()
        
        logger.info("Matrix Watcher is running. Press Ctrl+C to stop.")
        logger.info(f"Health endpoint: http://localhost:{self.health_monitor.port}/health")
        
    def start(self):
        """Start Matrix Watcher."""
        self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._loop)
        self._loop.run_until_complete(self.start_async())
    
    async def stop_async(self):
        """Stop Matrix Watcher asynchronously."""
        logger.info("Stopping Matrix Watcher...")
        self._running = False
        self.scheduler.stop()
        await self.health_monitor.stop()
        # Let events that finished sensors queued reach the detector first.
        await asyncio.sleep(0)
        try:
            self.storage.close()
        except Exception:
            logger.exception("Some buffered records could not be written")
        self._write_pipeline_status(force=True)
        self._save_detector_state()
        
        # Save pattern tracker data
        self.pattern_tracker.save()
        logger.info("Pattern tracker data saved")

        logger.info("Matrix Watcher stopped.")
    
    def stop(self):
        """Stop Matrix Watcher."""
        if self._loop:
            self._loop.run_until_complete(self.stop_async())
    
    def run(self):
        """Run Matrix Watcher until interrupted."""
        def signal_handler(sig, frame):
            # A signal may arrive while run_until_complete owns the loop.
            # Let that call return before starting asynchronous shutdown.
            self._running = False
        
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)
        
        self.start()
        
        try:
            last_maintenance = time.monotonic()
            while self._running:
                self._loop.run_until_complete(asyncio.sleep(1))
                if time.monotonic() - last_maintenance >= 60:
                    try:
                        self.storage.flush_all()
                    except Exception:
                        # The records stay buffered; a full disk must not
                        # stop collection.
                        logger.exception("Flush failed; will retry")
                    self.health_monitor.log_health()
                    self._write_pipeline_status(force=True)
                    last_maintenance = time.monotonic()
        except KeyboardInterrupt:
            self._running = False
        finally:
            self.stop()


def main():
    """Main entry point."""
    watcher = MatrixWatcher()
    watcher.run()


if __name__ == "__main__":
    main()
