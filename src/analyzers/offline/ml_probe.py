"""Walk-forward nonlinear cross-domain probe (local numpy baseline).

Tests whether adding nonlinear lagged features from OTHER independent domains
improves out-of-sample prediction of each target domain beyond:
  1. The target's own lagged history, AND
  2. Time-of-day / day-of-week diurnal baselines (fit inside each training fold).

Uses Random Fourier Features (nonlinear RBF kernel approximation) + Ridge
regression in strict expanding-window walk-forward folds, calibrated against:
  - Positive control: solar_wind -> kp_index (known physics)
  - Negative control: whole-day circular shifts of foreign domains within each month

For heavy GPU LightGBM + CatBoost + PyTorch Cross-Attention runs, see
`research/notebooks/nonlinear_matrix_probe.ipynb` (Google Colab Pro).
"""

from __future__ import annotations

import argparse
import json
import math
import time
from pathlib import Path

import numpy as np
import pandas as pd

from .evidence import _holm_adjust

DOMAIN_FEATURES = {
    "heliophysics": ["solar_wind_speed", "solar_wind_bz_gsm", "kp_index", "f107_flux"],
    "geophysics": ["eq_energy_log10", "earth_tide_ugal"],
    "atmosphere": ["weather_nyc_pressure_hpa", "weather_nyc_temp_c"],
    "quantum": ["quantum_randomness_score"],
    "markets": ["btc_ret_1h_pct", "btc_realized_vol_5m"],
    "blockchain": ["eth_block_interval_sec", "eth_gas_used_pct"],
    "human_activity": ["wiki_human_edits_per_sec", "news_new_items_count"],
}

TARGET_COL = {
    "heliophysics": "kp_index",
    "geophysics": "eq_energy_log10",
    "atmosphere": "weather_nyc_pressure_hpa",
    "quantum": "quantum_randomness_score",
    "markets": "btc_realized_vol_5m",
    "blockchain": "eth_block_interval_sec",
    "human_activity": "wiki_human_edits_per_sec",
}

LAGS_HOURS = (1, 2, 3, 6)


def _diurnal_residualize(train_df: pd.DataFrame, test_df: pd.DataFrame, col: str) -> tuple[np.ndarray, np.ndarray]:
    """Subtract hour-of-day mean fit ONLY on train_df (zero leakage)."""
    hours_tr = (train_df["hour_utc"].values // 3600) % 24
    hours_te = (test_df["hour_utc"].values // 3600) % 24
    y_tr = train_df[col].astype(float).values.copy()
    y_te = test_df[col].astype(float).values.copy()
    global_mean = np.nanmean(y_tr)
    hour_means = {}
    for h in range(24):
        vals = y_tr[hours_tr == h]
        hour_means[h] = float(np.nanmean(vals)) if np.isfinite(vals).any() else float(global_mean)
    res_tr = np.array([v - hour_means[h] if np.isfinite(v) else np.nan for v, h in zip(y_tr, hours_tr)])
    res_te = np.array([v - hour_means[h] if np.isfinite(v) else np.nan for v, h in zip(y_te, hours_te)])
    return res_tr, res_te


def _build_lag_matrix(df: pd.DataFrame, cols: list[str], lags: tuple[int, ...] = LAGS_HOURS) -> np.ndarray:
    parts = []
    for c in cols:
        if c not in df.columns:
            continue
        s = df[c].astype(float)
        # First-difference for non-stationary levels (pressure, temp, speed)
        if c in ("weather_nyc_pressure_hpa", "weather_nyc_temp_c", "solar_wind_speed", "f107_flux"):
            s = s.diff()
        for lag in lags:
            parts.append(s.shift(lag).values)
    if not parts:
        return np.zeros((len(df), 0))
    return np.column_stack(parts)


def _rff_ridge_r2(X_tr: np.ndarray, y_tr: np.ndarray, X_te: np.ndarray, y_te: np.ndarray,
                  seed: int = 42, n_rff: int = 96, alpha: float = 25.0) -> float:
    """Nonlinear Random Fourier Features + Linear Ridge out-of-sample R^2."""
    valid_tr = np.isfinite(y_tr)
    valid_te = np.isfinite(y_te)
    if valid_tr.sum() < 120 or valid_te.sum() < 40:
        return float("nan")

    Xtr = X_tr[valid_tr].copy()
    Xte = X_te[valid_te].copy()
    ytr = y_tr[valid_tr]
    yte = y_te[valid_te]

    # Standardize strictly on train fold; impute missing with train 0 after centering
    mu = np.nanmean(Xtr, axis=0)
    mu = np.where(np.isfinite(mu), mu, 0.0)
    sd = np.nanstd(Xtr, axis=0)
    sd = np.where((np.isfinite(sd)) & (sd > 1e-8), sd, 1.0)
    Xtr = np.clip(np.where(np.isfinite(Xtr), (Xtr - mu) / sd, 0.0), -5.0, 5.0)
    Xte = np.clip(np.where(np.isfinite(Xte), (Xte - mu) / sd, 0.0), -5.0, 5.0)

    # Nonlinear Random Fourier Features (RBF kernel) concatenated with linear features
    rng = np.random.default_rng(seed)
    d = Xtr.shape[1]
    if d == 0:
        return 0.0
    gamma = 1.0 / max(1.0, float(d))
    W = rng.normal(0.0, math.sqrt(2.0 * gamma), size=(d, n_rff))
    b = rng.uniform(0.0, 2.0 * math.pi, size=(n_rff,))
    Ztr = np.hstack([Xtr, math.sqrt(2.0 / n_rff) * np.cos(Xtr @ W + b), np.ones((len(Xtr), 1))])
    Zte = np.hstack([Xte, math.sqrt(2.0 / n_rff) * np.cos(Xte @ W + b), np.ones((len(Xte), 1))])

    # Ridge closed form
    reg = alpha * np.eye(Ztr.shape[1])
    reg[-1, -1] = 1e-6
    coef = np.linalg.solve(Ztr.T @ Ztr + reg, Ztr.T @ ytr)
    pred = Zte @ coef

    ss_res = float(np.sum((yte - pred) ** 2))
    ss_tot = float(np.sum((yte - np.mean(yte)) ** 2))
    if ss_tot <= 1e-12:
        return 0.0
    return 1.0 - ss_res / ss_tot


def _walk_forward_score(df: pd.DataFrame, target_col: str, self_cols: list[str],
                        foreign_cols: list[str], n_folds: int = 3, shift_days: int = 0) -> tuple[float, float]:
    """Compute average out-of-sample R^2 across expanding walk-forward folds."""
    work = df.copy()
    if shift_days != 0 and foreign_cols:
        # Whole-day circular shift of foreign columns within the dataframe (preserves diurnal phase!)
        shift_hours = shift_days * 24
        for c in foreign_cols:
            if c in work.columns:
                work[c] = np.roll(work[c].values, shift_hours)

    X_self = _build_lag_matrix(work, self_cols)
    X_cross = _build_lag_matrix(work, self_cols + foreign_cols)

    n = len(work)
    fold_size = n // (n_folds + 2)
    if fold_size < 120:
        return float("nan"), float("nan")

    self_scores, cross_scores = [], []
    for k in range(n_folds):
        tr_end = fold_size * (k + 2)
        te_end = min(n, tr_end + fold_size)
        tr_df = work.iloc[:tr_end]
        te_df = work.iloc[tr_end:te_end]
        y_tr, y_te = _diurnal_residualize(tr_df, te_df, target_col)
        s_r2 = _rff_ridge_r2(X_self[:tr_end], y_tr, X_self[tr_end:te_end], y_te, seed=100 + k)
        c_r2 = _rff_ridge_r2(X_cross[:tr_end], y_tr, X_cross[tr_end:te_end], y_te, seed=100 + k)
        if math.isfinite(s_r2) and math.isfinite(c_r2):
            self_scores.append(s_r2)
            cross_scores.append(c_r2)

    if not self_scores:
        return float("nan"), float("nan")
    return float(np.mean(self_scores)), float(np.mean(cross_scores))


def run_probe(parquet_1h: Path, iterations: int = 30, seed: int = 20261209) -> dict:
    df = pd.read_parquet(parquet_1h).sort_values("hour_utc").reset_index(drop=True)
    rng = np.random.default_rng(seed)

    # 1. Positive control: solar_wind -> kp_index
    cal_self, cal_cross = _walk_forward_score(
        df, "kp_index", ["kp_index"], ["solar_wind_speed", "solar_wind_bz_gsm", "solar_wind_bt"]
    )
    cal_delta = cal_cross - cal_self if math.isfinite(cal_self) and math.isfinite(cal_cross) else 0.0
    cal_null = []
    for _ in range(iterations):
        sh = int(rng.integers(3, max(4, len(df) // 24 - 3)))
        ns, nc = _walk_forward_score(
            df, "kp_index", ["kp_index"], ["solar_wind_speed", "solar_wind_bz_gsm", "solar_wind_bt"],
            shift_days=sh,
        )
        if math.isfinite(ns) and math.isfinite(nc):
            cal_null.append(nc - ns)
    cal_p = (1 + sum(v >= cal_delta for v in cal_null)) / (len(cal_null) + 1) if cal_null else 1.0

    # 2. Cross-domain nonlinear probe for every target domain
    rows = []
    for dom, target_col in TARGET_COL.items():
        if target_col not in df.columns or df[target_col].notna().sum() < 400:
            continue
        self_cols = [c for c in DOMAIN_FEATURES[dom] if c in df.columns]
        foreign_cols = [
            c for d2, cols in DOMAIN_FEATURES.items()
            if d2 != dom
            for c in cols
            if c in df.columns and df[c].notna().sum() >= 400
        ]
        # For non-stationary target columns, predict 1h change instead of raw level
        work = df.copy()
        t_col = target_col
        if target_col in ("weather_nyc_pressure_hpa",):
            work["_target_diff"] = work[target_col].diff()
            t_col = "_target_diff"

        s_r2, c_r2 = _walk_forward_score(work, t_col, self_cols, foreign_cols)
        if not (math.isfinite(s_r2) and math.isfinite(c_r2)):
            continue
        delta = c_r2 - s_r2
        null_deltas = []
        for _ in range(iterations):
            sh = int(rng.integers(3, max(4, len(work) // 24 - 3)))
            ns, nc = _walk_forward_score(work, t_col, self_cols, foreign_cols, shift_days=sh)
            if math.isfinite(ns) and math.isfinite(nc):
                null_deltas.append(nc - ns)
        p_val = (1 + sum(v >= delta for v in null_deltas)) / (len(null_deltas) + 1) if null_deltas else 1.0
        rows.append({
            "target_domain": dom,
            "target_metric": target_col,
            "model": "Nonlinear RFF+Ridge",
            "self_score": round(s_r2, 4),
            "cross_score": round(c_r2, 4),
            "delta_skill": round(delta, 4),
            "null_mean_delta": round(float(np.mean(null_deltas)), 4) if null_deltas else 0.0,
            "p_value": round(p_val, 4),
        })

    if rows:
        holm = _holm_adjust([r["p_value"] for r in rows])
        for r, h in zip(rows, holm):
            r["p_holm"] = round(h, 4)

    return {
        "generated_at": time.time(),
        "status": "exploratory_baseline_completed",
        "model": "Nonlinear RFF+Ridge (walk-forward 3-fold)",
        "method": "Diurnal-residualized 1h walk-forward CV; nonlinear RBF Random Fourier Features + Ridge; whole-day shift null control",
        "rows_used": int(len(df)),
        "iterations": iterations,
        "calibration": {
            "label": "Known physics: solar_wind -> kp_index",
            "self_score": round(cal_self, 4) if math.isfinite(cal_self) else None,
            "cross_score": round(cal_cross, 4) if math.isfinite(cal_cross) else None,
            "delta_skill": round(cal_delta, 4),
            "p_value": round(cal_p, 4),
            "detected": bool(cal_p < 0.05 and cal_delta > 0.02),
        },
        "targets": rows,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--parquet", type=Path, default=Path("exports/hf_dataset/aligned_1h/all_hours.parquet"))
    parser.add_argument("--out", type=Path, default=Path("logs/research/ml_probe.json"))
    parser.add_argument("--iterations", type=int, default=30)
    args = parser.parse_args()
    result = run_probe(args.parquet, iterations=args.iterations)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    tmp = args.out.with_suffix(".tmp")
    tmp.write_text(json.dumps(result, indent=2), encoding="utf-8")
    tmp.replace(args.out)
    print(json.dumps({"calibration": result["calibration"], "targets": len(result["targets"])}, indent=2))


if __name__ == "__main__":
    main()
