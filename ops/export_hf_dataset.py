#!/usr/bin/env python3
"""Export Matrix Watcher raw logs into a clean, publication-grade Parquet dataset.

Designed for Hugging Face Datasets (CC-BY-4.0) and Google Colab ML workflows.
Produces:
  - aligned_5m/YYYY-MM.parquet   (5-minute multi-domain feature grid)
  - aligned_1h/all_hours.parquet (1-hour multi-domain feature grid)
  - anomalies/anomalies_clean.parquet
  - coverage/daily_coverage.parquet
  - README.md (Hugging Face Dataset Card)
"""

from __future__ import annotations

import argparse
import json
import math
import statistics
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from src.analyzers.offline.evidence import DETECTOR_EPOCH, is_wikipedia_zero_dropout, verified_quantum_times
from src.analyzers.offline.quality_atlas import scan_day
from src.analyzers.online.cluster_detector import source_domain
from src.sensors.quantum_rng_sensor import VERIFIED_QUANTUM_SOURCES


def _finite(val) -> float | None:
    if isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val):
        return float(val)
    return None


def _get_btc_eth(rec: dict) -> tuple[float | None, float | None]:
    btc = _finite(rec.get("btcusdt.price"))
    eth = _finite(rec.get("ethusdt.price"))
    pairs = rec.get("pairs")
    if isinstance(pairs, dict):
        if btc is None and isinstance(pairs.get("BTCUSDT"), dict):
            btc = _finite(pairs["BTCUSDT"].get("price"))
        if eth is None and isinstance(pairs.get("ETHUSDT"), dict):
            eth = _finite(pairs["ETHUSDT"].get("price"))
    elif isinstance(pairs, list):
        for item in pairs:
            if not isinstance(item, dict):
                continue
            sym = item.get("symbol")
            if sym == "BTCUSDT" and btc is None:
                btc = _finite(item.get("price"))
            elif sym == "ETHUSDT" and eth is None:
                eth = _finite(item.get("price"))
    return btc, eth


def export_month_5m(logs: Path, month: str) -> pd.DataFrame:
    """Aggregate all 7 domains into 300-second UTC buckets for one YYYY-MM month."""
    buckets: dict[int, dict[str, list]] = defaultdict(lambda: defaultdict(list))
    quantum_src_by_b: dict[int, str] = {}

    def add(ts, key, val):
        v = _finite(val)
        if v is not None and isinstance(ts, (int, float)) and not isinstance(ts, bool):
            b = int(ts // 300) * 300
            buckets[b][key].append(v)

    def iter_month(sensor: str):
        for path in sorted((logs / sensor).glob(f"{month}-*.jsonl")):
            try:
                with path.open(encoding="utf-8") as fh:
                    for line in fh:
                        try:
                            yield json.loads(line)
                        except json.JSONDecodeError:
                            continue
            except OSError:
                continue

    # 1. Crypto (2s ticks -> 5m close & realized volatility)
    crypto_prices: dict[int, list[tuple[float, float | None, float | None]]] = defaultdict(list)
    for rec in iter_month("crypto"):
        ts = _finite(rec.get("timestamp") or rec.get("observed_at"))
        if ts is None:
            continue
        btc, eth = _get_btc_eth(rec)
        if btc is not None or eth is not None:
            crypto_prices[int(ts // 300) * 300].append((ts, btc, eth))

    for b, pts in crypto_prices.items():
        pts.sort(key=lambda x: x[0])
        btcs = [x[1] for x in pts if x[1] is not None and x[1] > 0]
        eths = [x[2] for x in pts if x[2] is not None and x[2] > 0]
        if btcs:
            buckets[b]["btc_price_usd"].append(btcs[-1])
            if len(btcs) >= 3:
                log_rets = [math.log(btcs[i] / btcs[i - 1]) for i in range(1, len(btcs))]
                buckets[b]["btc_realized_vol_5m"].append(math.sqrt(sum(r * r for r in log_rets)) * 100.0)
        if eths:
            buckets[b]["eth_price_usd"].append(eths[-1])

    def add_bounded(ts, key, val, lo, hi):
        v = _finite(val)
        if v is not None and lo <= v <= hi:
            add(ts, key, v)

    # 2. Solar wind, Space weather, Solar activity (filter legacy NOAA -999/-9999 sentinels)
    for rec in iter_month("solar_wind"):
        ts = rec.get("timestamp") or rec.get("observed_at")
        add_bounded(ts, "solar_wind_speed", rec.get("speed"), 50.0, 3000.0)
        add_bounded(ts, "solar_wind_density", rec.get("density"), 0.0, 500.0)
        add_bounded(ts, "solar_wind_bt", rec.get("bt"), 0.0, 200.0)
        add_bounded(ts, "solar_wind_bz_gsm", rec.get("bz_gsm"), -200.0, 200.0)

    for rec in iter_month("space_weather"):
        ts = rec.get("timestamp") or rec.get("observed_at")
        kp = rec.get("kp_index")
        if kp is None and isinstance(rec.get("geomagnetic"), dict):
            kp = rec["geomagnetic"].get("kp_index")
        add_bounded(ts, "kp_index", kp, 0.0, 9.0)

    for rec in iter_month("solar_activity"):
        ts = rec.get("timestamp") or rec.get("observed_at")
        add_bounded(ts, "f107_flux", rec.get("f107_flux"), 50.0, 500.0)

    # 3. Geophysics: Earth tides + Earthquakes (from clean anomalies by origin time)
    for rec in iter_month("earth_tides"):
        ts = rec.get("timestamp") or rec.get("observed_at")
        val = rec.get("tidal_gravity_ugal")
        if val is None:
            val = rec.get("gravity_anomaly")
        add(ts, "earth_tide_ugal", val)

    seen_quakes: set[str] = set()
    for rec in iter_month("anomalies"):
        if "cluster" in rec or rec.get("sensor_source") != "earthquake":
            continue
        meta = rec.get("metadata") or {}
        qid = meta.get("usgs_id")
        if qid:
            if qid in seen_quakes:
                continue
            seen_quakes.add(qid)
        ts = _finite(rec.get("source_event_at") or rec.get("timestamp"))
        mag = _finite(rec.get("value"))
        if ts is not None and mag is not None and mag >= 4.5:
            b = int(ts // 300) * 300
            buckets[b]["eq_mags"].append(mag)

    # 4. Atmosphere: NYC weather + 6-city weather_grid
    for rec in iter_month("weather"):
        if rec.get("from_cache") or rec.get("error"):
            continue
        ts = rec.get("timestamp") or rec.get("observed_at")
        add(ts, "weather_nyc_temp_c", rec.get("temperature_celsius"))
        add(ts, "weather_nyc_pressure_hpa", rec.get("pressure_hpa"))

    for rec in iter_month("weather_grid"):
        ts = rec.get("timestamp") or rec.get("observed_at")
        cells = rec.get("cells")
        if isinstance(cells, list):
            temps = [_finite(c.get("temperature_celsius")) for c in cells if isinstance(c, dict)]
            press = [_finite(c.get("pressure_hpa")) for c in cells if isinstance(c, dict)]
            temps = [t for t in temps if t is not None]
            press = [p for p in press if p is not None]
            if temps:
                add(ts, "weather_grid_mean_temp_c", statistics.mean(temps))
                add(ts, "weather_grid_temp_spread_c", max(temps) - min(temps))
            if press:
                add(ts, "weather_grid_mean_pressure_hpa", statistics.mean(press))

    # 5. Quantum RNG (STRICT verified hardware only!)
    for rec in iter_month("quantum_rng"):
        src = rec.get("source")
        if src not in VERIFIED_QUANTUM_SOURCES:
            continue
        ts = _finite(rec.get("timestamp") or rec.get("observed_at"))
        if ts is None:
            continue
        b = int(ts // 300) * 300
        add(ts, "quantum_randomness_score", rec.get("randomness_score"))
        add(ts, "quantum_mean_dev", rec.get("mean_deviation"))
        add(ts, "quantum_bit_balance", rec.get("bit_balance"))
        add(ts, "quantum_autocorr", rec.get("autocorrelation"))
        quantum_src_by_b[b] = src

    # 6. Blockchain
    for rec in iter_month("blockchain"):
        ts = rec.get("timestamp") or rec.get("observed_at")
        nets = rec.get("networks")
        if not isinstance(nets, dict):
            continue
        eth = nets.get("ethereum")
        btc = nets.get("bitcoin")
        if isinstance(eth, dict):
            add(ts, "eth_block_interval_sec", eth.get("block_interval_sec"))
            add(ts, "eth_gas_used_pct", eth.get("gas_used_percent"))
        if isinstance(btc, dict):
            add(ts, "btc_block_interval_sec", btc.get("block_interval_sec"))

    # 7. Human activity: Wikipedia (valid non-zero only) & News
    for rec in iter_month("wikipedia_edits"):
        quality = rec.get("quality") or {}
        if quality.get("complete") is False:
            continue
        eps = _finite(rec.get("edits_per_sec"))
        if eps is None or eps <= 0.1:
            continue
        ts = rec.get("timestamp") or rec.get("observed_at")
        add(ts, "wiki_human_edits_per_sec", eps)

    for rec in iter_month("news"):
        if (rec.get("feeds_successful") or 0) < 3:
            continue
        ts = rec.get("timestamp") or rec.get("observed_at")
        add(ts, "news_new_items_count", rec.get("new_items_count"))

    if not buckets:
        return pd.DataFrame()

    rows = []
    mean_cols = [
        "solar_wind_speed", "solar_wind_density", "solar_wind_bt", "solar_wind_bz_gsm",
        "kp_index", "f107_flux", "earth_tide_ugal",
        "weather_nyc_temp_c", "weather_nyc_pressure_hpa",
        "weather_grid_mean_temp_c", "weather_grid_mean_pressure_hpa", "weather_grid_temp_spread_c",
        "quantum_randomness_score", "quantum_mean_dev", "quantum_bit_balance", "quantum_autocorr",
        "btc_price_usd", "eth_price_usd", "btc_realized_vol_5m",
        "eth_block_interval_sec", "btc_block_interval_sec", "eth_gas_used_pct",
        "wiki_human_edits_per_sec", "news_new_items_count",
    ]
    for b in sorted(buckets.keys()):
        data = buckets[b]
        dt = datetime.fromtimestamp(b, tz=timezone.utc)
        if dt.strftime("%Y-%m") != month:
            continue
        row = {"bucket_utc": b, "datetime_utc": dt.isoformat()}
        for col in mean_cols:
            vals = data.get(col)
            row[col] = float(np.mean(vals)) if vals else np.nan
        mags = data.get("eq_mags") or []
        row["eq_count_5m"] = len(mags)
        row["eq_max_mag_5m"] = max(mags) if mags else np.nan
        row["eq_energy_log10"] = math.log10(sum(10 ** (1.5 * m + 4.8) for m in mags)) if mags else 0.0
        row["quantum_source"] = quantum_src_by_b.get(b)
        rows.append(row)

    df = pd.DataFrame(rows)
    if not df.empty:
        df["btc_ret_5m_pct"] = df["btc_price_usd"].pct_change(fill_method=None) * 100.0
        df["eth_ret_5m_pct"] = df["eth_price_usd"].pct_change(fill_method=None) * 100.0
    return df


def export_anomalies(logs: Path) -> pd.DataFrame:
    verified_q = verified_quantum_times(logs, days=400)
    rows = []
    for path in sorted((logs / "anomalies").glob("*.jsonl")):
        try:
            for line in path.open(encoding="utf-8"):
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if "cluster" in rec or is_wikipedia_zero_dropout(rec):
                    continue
                ts = _finite(rec.get("timestamp"))
                src = rec.get("sensor_source")
                if ts is None or ts < DETECTOR_EPOCH or not src or src == "wikimedia_edits":
                    continue
                meta = rec.get("metadata") or {}
                if src == "quantum_rng":
                    msrc = meta.get("measurement_source")
                    if msrc not in VERIFIED_QUANTUM_SOURCES and ts not in verified_q:
                        continue
                    q_prov = msrc if msrc in VERIFIED_QUANTUM_SOURCES else "anu_quantum"
                else:
                    q_prov = None
                rows.append({
                    "timestamp_utc": ts,
                    "observed_at_utc": _finite(rec.get("observed_at")),
                    "source_event_at_utc": _finite(rec.get("source_event_at")),
                    "datetime_utc": datetime.fromtimestamp(ts, tz=timezone.utc).isoformat(),
                    "domain": source_domain(src),
                    "sensor_source": src,
                    "parameter": rec.get("parameter"),
                    "value": _finite(rec.get("value")),
                    "z_score": _finite(rec.get("z_score")),
                    "severity": meta.get("severity"),
                    "detection_method": meta.get("detection_method"),
                    "quantum_provenance": q_prov,
                })
        except OSError:
            continue
    return pd.DataFrame(rows)


def export_coverage(logs: Path, config_path: Path) -> pd.DataFrame:
    cfg = json.loads(config_path.read_text(encoding="utf-8"))
    rows = []
    for sensor, scfg in (cfg.get("sensors") or {}).items():
        if not scfg.get("enabled"):
            continue
        interval = float(scfg.get("interval_seconds", 300))
        sdir = logs / sensor
        if not sdir.exists():
            continue
        for path in sorted(sdir.glob("2026-*.jsonl")):
            try:
                dt = datetime.strptime(path.stem, "%Y-%m-%d").replace(tzinfo=timezone.utc)
            except ValueError:
                continue
            if dt.month < 6:
                continue
            row = scan_day(path, sensor, interval, dt.timestamp())
            rows.append({
                "date_utc": path.stem,
                "sensor": sensor,
                "domain": source_domain(sensor),
                "interval_seconds": interval,
                "records_count": row.get("count", 0),
                "partial_records": row.get("partial", 0),
                "invalid_records": row.get("invalid", 0),
                "poll_coverage": row.get("poll_coverage", 0.0),
            })
    return pd.DataFrame(rows)


def write_dataset_card(out_dir: Path, months: list[str], total_5m: int, total_1h: int, total_anom: int) -> None:
    card = f"""---
license: cc-by-4.0
task_categories:
- time-series-forecasting
- tabular-classification
tags:
- time-series
- anomaly-detection
- cross-domain
- space-weather
- geophysics
- quantum-rng
- open-science
pretty_name: Matrix Watcher Multi-Domain Time-Series & Anomaly Dataset
configs:
- config_name: aligned_5m
  data_files:
  - split: train
    path: aligned_5m/*.parquet
- config_name: aligned_1h
  data_files:
  - split: train
    path: aligned_1h/*.parquet
- config_name: anomalies
  data_files:
  - split: train
    path: anomalies/*.parquet
- config_name: coverage
  data_files:
  - split: train
    path: coverage/*.parquet
---

# Matrix Watcher — Multi-Domain Time-Series & Anomaly Dataset

Open, continuously collected scientific time-series dataset from **[Matrix Watcher](https://matrixwatcher.space)** ([source code](https://github.com/amois3/matrixwatcher.space)), recording **7 independent real-world domains** simultaneously to test cross-domain coincidence and nonlinear predictability hypotheses with strict calibration and null controls.

## Author & Project Links

- **Author:** Aleksejs Moisejevs
- **Personal Website:** [moisejevs.com](https://moisejevs.com)
- **Live Observatory:** [matrixwatcher.space](https://matrixwatcher.space)
- **GitHub Profile:** [github.com/amois3](https://github.com/amois3)
- **Source Code & Notebooks:** [github.com/amois3/matrixwatcher.space](https://github.com/amois3/matrixwatcher.space)
- **Contact:** via [moisejevs.com](https://moisejevs.com) or `amois3@users.noreply.github.com`

## Dataset Summary

- **Time span:** `{months[0]}` to `{months[-1]}` (UTC)
- **5-minute aligned rows (`aligned_5m`):** `{total_5m:,}`
- **1-hour aligned rows (`aligned_1h`):** `{total_1h:,}`
- **Cleaned anomaly records (`anomalies`):** `{total_anom:,}`
- **Daily sensor coverage audit (`coverage`):** per-sensor daily completeness & poll coverage
- **License:** `CC-BY-4.0` (free for research and commercial use with attribution)

## Domains & Columns (`aligned_5m` / `aligned_1h`)

| Domain | Key Measurements | Upstream Public Source |
| --- | --- | --- |
| **Heliophysics** | `solar_wind_speed`, `solar_wind_density`, `solar_wind_bt`, `solar_wind_bz_gsm`, `kp_index`, `f107_flux` | NOAA SWPC |
| **Geophysics** | `eq_count_5m`, `eq_max_mag_5m`, `eq_energy_log10`, `earth_tide_ugal` | USGS M4.5+ & local tidal calculation |
| **Atmosphere** | `weather_nyc_temp_c`, `weather_nyc_pressure_hpa`, `weather_grid_mean_temp_c`, `weather_grid_mean_pressure_hpa`, `weather_grid_temp_spread_c` | Open-Meteo (NYC + 6-city global grid) |
| **Quantum Hardware** | `quantum_randomness_score`, `quantum_mean_dev`, `quantum_bit_balance`, `quantum_autocorr`, `quantum_source` | Verified optical/vacuum QRNG only (`anu_quantum`, `lfdr_idq_quantum`) |
| **Markets** | `btc_price_usd`, `eth_price_usd`, `btc_ret_5m_pct`, `eth_ret_5m_pct`, `btc_realized_vol_5m` | Binance public spot |
| **Blockchain** | `eth_block_interval_sec`, `btc_block_interval_sec`, `eth_gas_used_pct` | Blockscout / Blockchain.info |
| **Human Activity** | `wiki_human_edits_per_sec` (non-bot, dropouts removed), `news_new_items_count` | Wikimedia EventStreams & 4 global RSS feeds |

## Honest Caveats & Data Hygiene

1. **Positive control included:** `solar_wind_* -> kp_index` (1–6h lag) is a known physical causal chain and serves as a built-in calibration benchmark.
2. **No synthetic fallbacks:** Unverified quantum fallbacks (atmospheric/local entropy) and zero-rate Wikimedia stream dropouts are explicitly excluded.
3. **Quantum hardware transition:** `anu_quantum` was collected until `2026-10-21` (when the free unauthenticated endpoint became unreachable); hardware optical `lfdr_idq_quantum` (ID Quantique Quantis, OTH Regensburg) begins `2026-12-09`. Always filter or stratify by `quantum_source`.
4. **Diurnal cycles:** Markets, Wikipedia edits, and local atmospheric pressure share 24-hour UTC/Wall-Street cycles. Always remove time-of-day and day-of-week baselines before testing cross-domain hypotheses.

## Quickstart (Python / Google Colab)

```python
from datasets import load_dataset

ds_5m = load_dataset("amois3/matrix-watcher-multidomain", "aligned_5m", split="train")
df = ds_5m.to_pandas()
print(df.shape, df.columns.tolist())
```

## Citation

```bibtex
@dataset{{moisejevs_2026_matrix_watcher,
  author       = {{Moisejevs, Aleksejs}},
  title        = {{Matrix Watcher Multi-Domain Time-Series and Anomaly Dataset}},
  year         = 2026,
  publisher    = {{Hugging Face}},
  url          = {{https://huggingface.co/datasets/amois3/matrix-watcher-multidomain}}
}}
```
"""
    (out_dir / "README.md").write_text(card, encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--logs", type=Path, default=Path("logs"))
    parser.add_argument("--config", type=Path, default=Path("config.json"))
    parser.add_argument("--out", type=Path, default=Path("exports/hf_dataset"))
    parser.add_argument("--start-month", default="2026-06")
    parser.add_argument("--force", action="store_true", help="Re-export already cached closed months")
    args = parser.parse_args()

    out = args.out
    for sub in ("aligned_5m", "aligned_1h", "anomalies", "coverage"):
        (out / sub).mkdir(parents=True, exist_ok=True)

    # Discover all months >= start_month in crypto/anomalies
    months = sorted({
        p.stem[:7]
        for p in (args.logs / "anomalies").glob("2026-*.jsonl")
        if p.stem[:7] >= args.start_month
    })
    print(f"Exporting months: {months}")

    current_month = datetime.now(timezone.utc).strftime("%Y-%m")
    all_5m_parts = []
    for month in months:
        dest = out / "aligned_5m" / f"{month}.parquet"
        if dest.exists() and month < current_month and not args.force:
            df_m = pd.read_parquet(dest)
            print(f"  aligned_5m/{month}.parquet: cached ({len(df_m):,} rows)")
            all_5m_parts.append(df_m)
            continue
        df_m = export_month_5m(args.logs, month)
        if not df_m.empty:
            df_m.to_parquet(dest, index=False, compression="zstd")
            print(f"  aligned_5m/{month}.parquet: {len(df_m):,} rows ({dest.stat().st_size / 1024:.1f} KB)")
            all_5m_parts.append(df_m)

    df_all = pd.concat(all_5m_parts, ignore_index=True) if all_5m_parts else pd.DataFrame()
    total_5m = len(df_all)

    # Build aligned_1h from aligned_5m
    if not df_all.empty:
        df_all["hour_utc"] = (df_all["bucket_utc"] // 3600) * 3600
        num_cols = [c for c in df_all.columns if c not in ("bucket_utc", "datetime_utc", "hour_utc", "quantum_source", "eq_count_5m", "eq_max_mag_5m", "eq_energy_log10", "btc_ret_5m_pct", "eth_ret_5m_pct")]
        agg_dict = {c: "mean" for c in num_cols}
        agg_dict["eq_count_5m"] = "sum"
        agg_dict["eq_max_mag_5m"] = "max"
        agg_dict["eq_energy_log10"] = "max"
        df_1h = df_all.groupby("hour_utc", as_index=False).agg(agg_dict)
        df_1h.rename(columns={"eq_count_5m": "eq_count_1h", "eq_max_mag_5m": "eq_max_mag_1h"}, inplace=True)
        df_1h.insert(1, "datetime_utc", [datetime.fromtimestamp(int(h), tz=timezone.utc).isoformat() for h in df_1h["hour_utc"]])
        df_1h["btc_ret_1h_pct"] = df_1h["btc_price_usd"].pct_change(fill_method=None) * 100.0
        df_1h["eth_ret_1h_pct"] = df_1h["eth_price_usd"].pct_change(fill_method=None) * 100.0
        h_dest = out / "aligned_1h" / "all_hours.parquet"
        df_1h.to_parquet(h_dest, index=False, compression="zstd")
        total_1h = len(df_1h)
        print(f"  aligned_1h/all_hours.parquet: {total_1h:,} rows ({h_dest.stat().st_size / 1024:.1f} KB)")
    else:
        total_1h = 0

    df_anom = export_anomalies(args.logs)
    a_dest = out / "anomalies" / "anomalies_clean.parquet"
    df_anom.to_parquet(a_dest, index=False, compression="zstd")
    print(f"  anomalies/anomalies_clean.parquet: {len(df_anom):,} rows ({a_dest.stat().st_size / 1024:.1f} KB)")

    df_cov = export_coverage(args.logs, args.config)
    c_dest = out / "coverage" / "daily_coverage.parquet"
    df_cov.to_parquet(c_dest, index=False, compression="zstd")
    print(f"  coverage/daily_coverage.parquet: {len(df_cov):,} rows ({c_dest.stat().st_size / 1024:.1f} KB)")

    write_dataset_card(out, months, total_5m, total_1h, len(df_anom))
    print("OK wrote README.md Dataset Card")


if __name__ == "__main__":
    main()
