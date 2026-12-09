"""Live calibrated 1-6h Geomagnetic Storm (Kp) Nowcasting ML model.

Trains a LightGBM model on Matrix Watcher's historical NOAA solar-wind and Kp
observations (with strict walk-forward out-of-sample evaluation and probability
calibration) to forecast the next 1-6 hours of geomagnetic activity:
  - probability of G1+ geomagnetic storm (peak Kp >= 5.0)
  - probability of active/unsettled field (peak Kp >= 4.0)
  - expected peak Kp index

Also maintains a persistent self-scoring ledger (`logs/models/kp_live_ledger.jsonl`)
that records one live forecast every 30 minutes and automatically verifies each
forecast against real observed Kp once 6 hours have elapsed.
"""

from __future__ import annotations

import argparse
import json
import math
import pickle
import time
import warnings
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

warnings.filterwarnings("ignore")

MODEL_DIR = Path("logs/models")
MODEL_PATH = MODEL_DIR / "kp_storm_1h6h.pkl"
META_PATH = MODEL_DIR / "kp_storm_1h6h_meta.json"
LEDGER_PATH = MODEL_DIR / "kp_live_ledger.jsonl"
LIVE_SNAPSHOT_PATH = MODEL_DIR / "kp_live_forecast.json"

FEATURE_COLS = [
    "kp_now", "kp_max_3h", "kp_max_6h", "kp_mean_6h",
    "sw_speed_now", "sw_speed_mean_3h", "sw_speed_max_6h",
    "sw_density_now", "sw_density_mean_3h",
    "sw_bt_now", "sw_bt_max_6h",
    "sw_bz_now", "sw_bz_min_3h", "sw_bz_min_6h",
    "bz_south_now", "bz_south_mean_3h", "bz_south_mean_6h",
    "coupling_now", "coupling_mean_3h", "coupling_mean_6h",
    "f107_now",
]


def _finite(val) -> float | None:
    if isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val):
        return float(val)
    return None


def _newell_proxy(speed: np.ndarray, bt: np.ndarray, bz: np.ndarray) -> np.ndarray:
    """Simplified solar-wind magnetospheric coupling proxy: v^(4/3) * bt^(2/3) * max(0, -bz/bt)."""
    v = np.clip(np.where(np.isfinite(speed), speed, np.nan), 200.0, 2000.0)
    b = np.clip(np.where(np.isfinite(bt), bt, np.nan), 0.1, 100.0)
    bz_s = np.maximum(0.0, -np.where(np.isfinite(bz), bz, np.nan))
    frac = np.clip(bz_s / b, 0.0, 1.0)
    return ((v / 400.0) ** 1.333) * ((b / 5.0) ** 0.667) * (frac ** 1.5)


def build_hourly_feature_frame(df_1h: pd.DataFrame) -> pd.DataFrame:
    df = df_1h.sort_values("hour_utc").reset_index(drop=True).copy()
    kp = df["kp_index"].astype(float)
    spd = df["solar_wind_speed"].astype(float)
    den = df["solar_wind_density"].astype(float)
    bt = df["solar_wind_bt"].astype(float)
    bz = df["solar_wind_bz_gsm"].astype(float)
    bz_south = np.maximum(0.0, -bz)
    coupling = pd.Series(_newell_proxy(spd.values, bt.values, bz.values), index=df.index)
    f107 = df["f107_flux"].astype(float) if "f107_flux" in df.columns else pd.Series(np.nan, index=df.index)

    out = pd.DataFrame({
        "hour_utc": df["hour_utc"].values,
        "kp_now": kp,
        "kp_max_3h": kp.rolling(3, min_periods=1).max(),
        "kp_max_6h": kp.rolling(6, min_periods=1).max(),
        "kp_mean_6h": kp.rolling(6, min_periods=1).mean(),
        "sw_speed_now": spd,
        "sw_speed_mean_3h": spd.rolling(3, min_periods=1).mean(),
        "sw_speed_max_6h": spd.rolling(6, min_periods=1).max(),
        "sw_density_now": den,
        "sw_density_mean_3h": den.rolling(3, min_periods=1).mean(),
        "sw_bt_now": bt,
        "sw_bt_max_6h": bt.rolling(6, min_periods=1).max(),
        "sw_bz_now": bz,
        "sw_bz_min_3h": bz.rolling(3, min_periods=1).min(),
        "sw_bz_min_6h": bz.rolling(6, min_periods=1).min(),
        "bz_south_now": bz_south,
        "bz_south_mean_3h": bz_south.rolling(3, min_periods=1).mean(),
        "bz_south_mean_6h": bz_south.rolling(6, min_periods=1).mean(),
        "coupling_now": coupling,
        "coupling_mean_3h": coupling.rolling(3, min_periods=1).mean(),
        "coupling_mean_6h": coupling.rolling(6, min_periods=1).mean(),
        "f107_now": f107.ffill(limit=24),
    })

    # Targets: peak Kp in strictly future hours t+1 .. t+6
    future_kp = pd.concat([kp.shift(-h) for h in range(1, 7)], axis=1)
    # Require at least 4 valid future hours to label cleanly
    valid_future = future_kp.notna().sum(axis=1) >= 4
    peak_future = future_kp.max(axis=1)
    out["target_peak_kp"] = np.where(valid_future, peak_future, np.nan)
    out["target_kp4"] = np.where(valid_future, (peak_future >= 4.0).astype(float), np.nan)
    out["target_kp5"] = np.where(valid_future, (peak_future >= 5.0).astype(float), np.nan)
    return out


def _brier(y_true: np.ndarray, y_prob: np.ndarray) -> float:
    return float(np.mean((y_true - y_prob) ** 2))


def _auroc(y_true: np.ndarray, y_score: np.ndarray) -> float | None:
    pos = y_score[y_true == 1]
    neg = y_score[y_true == 0]
    if len(pos) == 0 or len(neg) == 0:
        return None
    # Exact Mann-Whitney U AUROC
    wins = 0.0
    for p in pos:
        wins += float(np.sum(p > neg)) + 0.5 * float(np.sum(p == neg))
    return wins / (len(pos) * len(neg))


def _fit_platt(probs: np.ndarray, y: np.ndarray) -> tuple[float, float]:
    """Simple 1D logistic calibration on logit(p) using Newton steps (no extra deps)."""
    p = np.clip(probs, 1e-4, 1.0 - 1e-4)
    x = np.log(p / (1.0 - p))
    a, b = 1.0, 0.0
    for _ in range(25):
        z = np.clip(a * x + b, -15.0, 15.0)
        q = 1.0 / (1.0 + np.exp(-z))
        w = np.maximum(1e-6, q * (1.0 - q))
        g_a = float(np.sum((q - y) * x)) + 0.05 * (a - 1.0)
        g_b = float(np.sum(q - y)) + 0.05 * b
        h_aa = float(np.sum(w * x * x)) + 0.05
        h_ab = float(np.sum(w * x))
        h_bb = float(np.sum(w)) + 0.05
        det = h_aa * h_bb - h_ab * h_ab
        if abs(det) < 1e-12:
            break
        da = (h_bb * g_a - h_ab * g_b) / det
        db = (-h_ab * g_a + h_aa * g_b) / det
        a -= da
        b -= db
        if abs(da) + abs(db) < 1e-6:
            break
    return float(max(0.2, min(3.0, a))), float(max(-4.0, min(4.0, b)))


def _apply_platt(probs: np.ndarray, cal: tuple[float, float]) -> np.ndarray:
    a, b = cal
    p = np.clip(probs, 1e-4, 1.0 - 1e-4)
    x = np.log(p / (1.0 - p))
    z = np.clip(a * x + b, -15.0, 15.0)
    return 1.0 / (1.0 + np.exp(-z))


def train_model(parquet_1h: Path = Path("exports/hf_dataset/aligned_1h/all_hours.parquet"),
                model_dir: Path = MODEL_DIR) -> dict:
    import lightgbm as lgb

    df_1h = pd.read_parquet(parquet_1h)
    feat = build_hourly_feature_frame(df_1h)
    valid = feat["target_peak_kp"].notna() & feat["kp_now"].notna() & feat["sw_speed_now"].notna()
    data = feat[valid].reset_index(drop=True)

    X = data[FEATURE_COLS]
    y_kp = data["target_peak_kp"].values
    y_kp4 = data["target_kp4"].values
    y_kp5 = data["target_kp5"].values

    dt = pd.to_datetime(data["hour_utc"], unit="s", utc=True)
    months = sorted(dt.dt.strftime("%Y-%m").unique())
    m_arr = dt.dt.strftime("%Y-%m").values

    cls_params = dict(
        n_estimators=160, learning_rate=0.035, num_leaves=15,
        min_child_samples=30, subsample=0.8, colsample_bytree=0.8,
        reg_alpha=1.0, reg_lambda=6.0, random_state=42, verbose=-1, n_jobs=2,
    )
    reg_params = dict(
        n_estimators=180, learning_rate=0.035, num_leaves=15,
        min_child_samples=25, subsample=0.8, colsample_bytree=0.8,
        reg_alpha=1.0, reg_lambda=6.0, random_state=42, verbose=-1, n_jobs=2,
    )

    oof_p4, oof_y4, oof_base4 = [], [], []
    oof_p5, oof_y5, oof_base5 = [], [], []
    oof_kp_pred, oof_kp_true = [], []

    for i in range(2, len(months)):
        tm = months[i]
        tr = m_arr < tm
        te = m_arr == tm
        if tr.sum() < 400 or te.sum() < 80:
            continue

        m4 = lgb.LGBMClassifier(**cls_params)
        m4.fit(X.iloc[tr], y_kp4[tr])
        oof_p4.append(m4.predict_proba(X.iloc[te])[:, 1])
        oof_y4.append(y_kp4[te])
        oof_base4.append(np.full(te.sum(), float(np.mean(y_kp4[tr]))))

        if y_kp5[tr].sum() >= 10:
            m5 = lgb.LGBMClassifier(**cls_params)
            m5.fit(X.iloc[tr], y_kp5[tr])
            oof_p5.append(m5.predict_proba(X.iloc[te])[:, 1])
            oof_y5.append(y_kp5[te])
            oof_base5.append(np.full(te.sum(), float(np.mean(y_kp5[tr]))))

        mr = lgb.LGBMRegressor(**reg_params)
        mr.fit(X.iloc[tr], y_kp[tr])
        oof_kp_pred.append(mr.predict(X.iloc[te]))
        oof_kp_true.append(y_kp[te])

    p4_raw = np.concatenate(oof_p4)
    y4_all = np.concatenate(oof_y4)
    b4_all = np.concatenate(oof_base4)
    cal4 = _fit_platt(p4_raw, y4_all)
    p4_cal = _apply_platt(p4_raw, cal4)

    p5_raw = np.concatenate(oof_p5)
    y5_all = np.concatenate(oof_y5)
    b5_all = np.concatenate(oof_base5)
    cal5 = _fit_platt(p5_raw, y5_all)
    p5_cal = _apply_platt(p5_raw, cal5)

    kp_pred_all = np.concatenate(oof_kp_pred)
    kp_true_all = np.concatenate(oof_kp_true)

    brier4 = _brier(y4_all, p4_cal)
    base_brier4 = _brier(y4_all, b4_all)
    skill4 = 1.0 - brier4 / base_brier4 if base_brier4 > 0 else 0.0

    brier5 = _brier(y5_all, p5_cal)
    base_brier5 = _brier(y5_all, b5_all)
    skill5 = 1.0 - brier5 / base_brier5 if base_brier5 > 0 else 0.0

    mae_kp = float(np.mean(np.abs(kp_true_all - kp_pred_all)))
    ss_res = float(np.sum((kp_true_all - kp_pred_all) ** 2))
    ss_tot = float(np.sum((kp_true_all - np.mean(kp_true_all)) ** 2))
    r2_kp = 1.0 - ss_res / ss_tot if ss_tot > 0 else 0.0

    # Fit final production models on ALL available clean history
    final_m4 = lgb.LGBMClassifier(**cls_params).fit(X, y_kp4)
    final_m5 = lgb.LGBMClassifier(**cls_params).fit(X, y_kp5)
    final_mr = lgb.LGBMRegressor(**reg_params).fit(X, y_kp)

    meta = {
        "trained_at": time.time(),
        "training_rows": int(len(data)),
        "feature_columns": FEATURE_COLS,
        "horizon_hours": [1, 6],
        "base_rates": {
            "kp4_active": round(float(np.mean(y_kp4)), 4),
            "kp5_storm_g1": round(float(np.mean(y_kp5)), 4),
        },
        "oof_validation": {
            "rows_evaluated": int(len(y4_all)),
            "kp4_brier": round(brier4, 4),
            "kp4_baseline_brier": round(base_brier4, 4),
            "kp4_brier_skill": round(skill4, 4),
            "kp4_auroc": round(_auroc(y4_all, p4_cal) or 0.0, 4),
            "kp5_brier": round(brier5, 4),
            "kp5_baseline_brier": round(base_brier5, 4),
            "kp5_brier_skill": round(skill5, 4),
            "kp5_auroc": round(_auroc(y5_all, p5_cal) or 0.0, 4),
            "peak_kp_mae": round(mae_kp, 3),
            "peak_kp_r2": round(r2_kp, 4),
        },
        "calibration_platt": {"kp4": list(cal4), "kp5": list(cal5)},
    }

    model_dir.mkdir(parents=True, exist_ok=True)
    bundle = {"m4": final_m4, "m5": final_m5, "mr": final_mr, "cal4": cal4, "cal5": cal5, "meta": meta}
    tmp_pkl = (model_dir / "kp_storm_1h6h.pkl.tmp")
    with tmp_pkl.open("wb") as fh:
        pickle.dump(bundle, fh)
    tmp_pkl.replace(model_dir / "kp_storm_1h6h.pkl")

    tmp_meta = (model_dir / "kp_storm_1h6h_meta.json.tmp")
    tmp_meta.write_text(json.dumps(meta, indent=2), encoding="utf-8")
    tmp_meta.replace(model_dir / "kp_storm_1h6h_meta.json")
    return meta


def _load_recent_records(logs: Path, sensor: str, since_ts: float, until_ts: float) -> list[dict]:
    records = []
    start_day = datetime.fromtimestamp(since_ts, tz=timezone.utc).date()
    end_day = datetime.fromtimestamp(until_ts, tz=timezone.utc).date()
    day = start_day
    while day <= end_day:
        p = logs / sensor / f"{day.isoformat()}.jsonl"
        if p.exists():
            try:
                for line in p.open(encoding="utf-8"):
                    try:
                        rec = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    ts = _finite(rec.get("timestamp") or rec.get("observed_at"))
                    if ts is not None and since_ts <= ts <= until_ts:
                        rec["_ts"] = ts
                        records.append(rec)
            except OSError:
                pass
        day = datetime.fromtimestamp(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp() + 86400, tz=timezone.utc).date()
    records.sort(key=lambda r: r["_ts"])
    return records


def _extract_kp(rec: dict) -> float | None:
    kp = _finite(rec.get("kp_index"))
    if kp is None and isinstance(rec.get("geomagnetic"), dict):
        kp = _finite(rec["geomagnetic"].get("kp_index"))
    return kp


def _live_feature_row(logs: Path, now: float) -> tuple[dict[str, float] | None, dict]:
    sw = _load_recent_records(logs, "solar_wind", now - 6 * 3600, now)
    sp = _load_recent_records(logs, "space_weather", now - 6 * 3600, now)
    sa = _load_recent_records(logs, "solar_activity", now - 24 * 3600, now)

    kps = [(r["_ts"], _extract_kp(r)) for r in sp]
    kps = [(t, v) for t, v in kps if v is not None]
    speeds = [(r["_ts"], _finite(r.get("speed"))) for r in sw]
    speeds = [(t, v) for t, v in speeds if v is not None]
    dens = [(r["_ts"], _finite(r.get("density"))) for r in sw]
    dens = [(t, v) for t, v in dens if v is not None]
    bts = [(r["_ts"], _finite(r.get("bt"))) for r in sw]
    bts = [(t, v) for t, v in bts if v is not None]
    bzs = [(r["_ts"], _finite(r.get("bz_gsm"))) for r in sw]
    bzs = [(t, v) for t, v in bzs if v is not None]
    f107s = [_finite(r.get("f107_flux")) for r in sa]
    f107s = [v for v in f107s if v is not None]

    if not kps or not speeds:
        return None, {"error": "Recent NOAA solar_wind or space_weather readings unavailable"}

    def win_vals(pairs, hours):
        cut = now - hours * 3600
        return [v for t, v in pairs if t >= cut]

    kp_now = kps[-1][1]
    kp_3h = win_vals(kps, 3) or [kp_now]
    kp_6h = [v for _, v in kps]

    spd_now = speeds[-1][1]
    spd_3h = win_vals(speeds, 3) or [spd_now]
    spd_6h = [v for _, v in speeds]

    den_now = dens[-1][1] if dens else np.nan
    den_3h = win_vals(dens, 3) if dens else []

    bt_now = bts[-1][1] if bts else np.nan
    bt_6h = [v for _, v in bts] if bts else []

    bz_now = bzs[-1][1] if bzs else np.nan
    bz_3h = win_vals(bzs, 3) if bzs else []
    bz_6h = [v for _, v in bzs] if bzs else []

    bz_south_now = max(0.0, -bz_now) if math.isfinite(bz_now) else np.nan
    bz_south_3h = [max(0.0, -v) for v in bz_3h]
    bz_south_6h = [max(0.0, -v) for v in bz_6h]

    # Coupling series from aligned solar_wind records
    coup_pairs = []
    for r in sw:
        v = _finite(r.get("speed"))
        b = _finite(r.get("bt"))
        z = _finite(r.get("bz_gsm"))
        if v is not None and b is not None and z is not None:
            c_val = float(_newell_proxy(np.array([v]), np.array([b]), np.array([z]))[0])
            coup_pairs.append((r["_ts"], c_val))
    coup_now = coup_pairs[-1][1] if coup_pairs else np.nan
    coup_3h = win_vals(coup_pairs, 3)
    coup_6h = [v for _, v in coup_pairs]

    row = {
        "kp_now": kp_now,
        "kp_max_3h": max(kp_3h),
        "kp_max_6h": max(kp_6h),
        "kp_mean_6h": float(np.mean(kp_6h)),
        "sw_speed_now": spd_now,
        "sw_speed_mean_3h": float(np.mean(spd_3h)),
        "sw_speed_max_6h": max(spd_6h),
        "sw_density_now": den_now,
        "sw_density_mean_3h": float(np.mean(den_3h)) if den_3h else np.nan,
        "sw_bt_now": bt_now,
        "sw_bt_max_6h": max(bt_6h) if bt_6h else np.nan,
        "sw_bz_now": bz_now,
        "sw_bz_min_3h": min(bz_3h) if bz_3h else np.nan,
        "sw_bz_min_6h": min(bz_6h) if bz_6h else np.nan,
        "bz_south_now": bz_south_now,
        "bz_south_mean_3h": float(np.mean(bz_south_3h)) if bz_south_3h else np.nan,
        "bz_south_mean_6h": float(np.mean(bz_south_6h)) if bz_south_6h else np.nan,
        "coupling_now": coup_now,
        "coupling_mean_3h": float(np.mean(coup_3h)) if coup_3h else np.nan,
        "coupling_mean_6h": float(np.mean(coup_6h)) if coup_6h else np.nan,
        "f107_now": f107s[-1] if f107s else np.nan,
    }
    inputs_summary = {
        "kp_now": round(kp_now, 1),
        "solar_wind_speed_kms": round(spd_now, 0),
        "solar_wind_density": round(den_now, 1) if math.isfinite(den_now) else None,
        "imf_bz_nt": round(bz_now, 1) if math.isfinite(bz_now) else None,
        "imf_bt_nt": round(bt_now, 1) if math.isfinite(bt_now) else None,
        "latest_reading_age_sec": round(max(0.0, now - max(kps[-1][0], speeds[-1][0])), 0),
    }
    return row, inputs_summary


def _status_label(p_storm: float, p_active: float) -> tuple[str, str]:
    if p_storm >= 0.50:
        return "Storm Likely", "high"
    if p_storm >= 0.25 or p_active >= 0.55:
        return "Storm Watch", "elevated"
    if p_storm >= 0.10 or p_active >= 0.25:
        return "Unsettled", "moderate"
    return "Quiet", "quiet"


def _load_ledger(path: Path) -> list[dict]:
    if not path.exists():
        return []
    entries = []
    for line in path.open(encoding="utf-8"):
        try:
            entries.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return entries


def _save_ledger(path: Path, entries: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text("\n".join(json.dumps(e, separators=(",", ":")) for e in entries) + ("\n" if entries else ""), encoding="utf-8")
    tmp.replace(path)


def predict_and_score_live(logs: Path = Path("logs"), model_dir: Path = MODEL_DIR,
                           record_to_ledger: bool = True, now: float | None = None) -> dict:
    now = now or time.time()
    pkl_path = model_dir / "kp_storm_1h6h.pkl"
    if not pkl_path.exists():
        return {"status": "model_not_trained"}

    with pkl_path.open("rb") as fh:
        bundle = pickle.load(fh)

    row, inputs = _live_feature_row(logs, now)
    if row is None:
        return {"status": "unavailable", "detail": inputs.get("error")}

    X_live = pd.DataFrame([row], columns=FEATURE_COLS)
    p4_raw = float(bundle["m4"].predict_proba(X_live)[:, 1][0])
    p5_raw = float(bundle["m5"].predict_proba(X_live)[:, 1][0])
    p4 = float(_apply_platt(np.array([p4_raw]), bundle["cal4"])[0])
    p5 = float(_apply_platt(np.array([p5_raw]), bundle["cal5"])[0])
    # Monotonic consistency: P(Kp>=5) <= P(Kp>=4)
    p5 = min(p5, p4)
    peak_kp = float(np.clip(bundle["mr"].predict(X_live)[0], 0.0, 9.0))

    label, level = _status_label(p5, p4)
    meta = bundle["meta"]
    ledger_path = model_dir / "kp_live_ledger.jsonl"
    entries = _load_ledger(ledger_path)
    dirty = False

    # 1. Score any matured forecasts (issued >= 6h ago) against actual observed Kp in [t+1h, t+6h]
    for entry in entries:
        if entry.get("scored"):
            continue
        issued = entry.get("issued_at", 0)
        if now - issued < 6 * 3600 + 300:
            continue
        sp = _load_recent_records(logs, "space_weather", issued + 3600, issued + 6 * 3600)
        actual_kps = [_extract_kp(r) for r in sp]
        actual_kps = [v for v in actual_kps if v is not None]
        if len(actual_kps) >= 12:  # >= 1h of 5-min samples inside the 5h window
            peak = max(actual_kps)
            entry["scored"] = True
            entry["scored_at"] = now
            entry["actual_peak_kp"] = round(peak, 2)
            entry["actual_kp4"] = int(peak >= 4.0)
            entry["actual_kp5"] = int(peak >= 5.0)
            dirty = True

    # 2. Record a new live forecast every 30 minutes
    if record_to_ledger:
        last_issued = entries[-1]["issued_at"] if entries else 0
        if now - last_issued >= 1800:
            entries.append({
                "issued_at": round(now, 1),
                "p_kp4": round(p4, 4),
                "p_kp5": round(p5, 4),
                "pred_peak_kp": round(peak_kp, 2),
                "scored": False,
            })
            # Keep last 2000 entries (~40 days of 30-min forecasts)
            entries = entries[-2000:]
            dirty = True

    if dirty:
        _save_ledger(ledger_path, entries)

    # Summarize live self-scoring performance
    scored = [e for e in entries if e.get("scored")]
    base_kp4 = meta["base_rates"]["kp4_active"]
    base_kp5 = meta["base_rates"]["kp5_storm_g1"]
    live_eval = {
        "total_issued": len(entries),
        "total_scored": len(scored),
        "pending_6h_verification": len(entries) - len(scored),
        "kp5_brier": None,
        "kp5_brier_skill": None,
        "kp4_brier": None,
        "kp4_brier_skill": None,
        "peak_kp_mae": None,
    }
    if len(scored) >= 5:
        y5 = np.array([e["actual_kp5"] for e in scored], dtype=float)
        pr5 = np.array([e["p_kp5"] for e in scored], dtype=float)
        y4 = np.array([e["actual_kp4"] for e in scored], dtype=float)
        pr4 = np.array([e["p_kp4"] for e in scored], dtype=float)
        pk_t = np.array([e["actual_peak_kp"] for e in scored], dtype=float)
        pk_p = np.array([e["pred_peak_kp"] for e in scored], dtype=float)
        b5 = _brier(y5, pr5)
        bb5 = _brier(y5, np.full_like(y5, base_kp5))
        b4 = _brier(y4, pr4)
        bb4 = _brier(y4, np.full_like(y4, base_kp4))
        live_eval["kp5_brier"] = round(b5, 4)
        live_eval["kp5_brier_skill"] = round(1.0 - b5 / bb5, 4) if bb5 > 1e-9 else None
        live_eval["kp4_brier"] = round(b4, 4)
        live_eval["kp4_brier_skill"] = round(1.0 - b4 / bb4, 4) if bb4 > 1e-9 else None
        live_eval["peak_kp_mae"] = round(float(np.mean(np.abs(pk_t - pk_p))), 2)

    snapshot = {
        "status": "ok",
        "generated_at": now,
        "horizon_label": "Next 1–6 hours",
        "label": label,
        "level": level,
        "storm_g1_prob": round(p5, 4),
        "active_kp4_prob": round(p4, 4),
        "expected_peak_kp": round(peak_kp, 1),
        "inputs": inputs,
        "oof_validation": meta["oof_validation"],
        "live_verification": live_eval,
        "trained_at": meta["trained_at"],
        "training_rows": meta["training_rows"],
    }
    if record_to_ledger:
        tmp = (model_dir / "kp_live_forecast.json.tmp")
        tmp.write_text(json.dumps(snapshot, indent=2), encoding="utf-8")
        tmp.replace(model_dir / "kp_live_forecast.json")
    return snapshot


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["train", "score"])
    parser.add_argument("--parquet", type=Path, default=Path("exports/hf_dataset/aligned_1h/all_hours.parquet"))
    parser.add_argument("--logs", type=Path, default=Path("logs"))
    args = parser.parse_args()
    if args.command == "train":
        meta = train_model(args.parquet)
        print(json.dumps(meta["oof_validation"], indent=2))
    else:
        snap = predict_and_score_live(logs=args.logs, record_to_ledger=True)
        print(json.dumps({
            "label": snap.get("label"),
            "storm_g1_prob": snap.get("storm_g1_prob"),
            "active_kp4_prob": snap.get("active_kp4_prob"),
            "expected_peak_kp": snap.get("expected_peak_kp"),
            "live_verification": snap.get("live_verification"),
        }, indent=2))


if __name__ == "__main__":
    main()
