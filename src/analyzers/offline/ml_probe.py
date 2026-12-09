"""Walk-forward Nonlinear Cross-Domain Probe (LightGBM + PyTorch Cross-Attention).

Tests whether nonlinear machine learning and neural attention models can predict
each target domain out-of-sample better using OTHER independent worlds beyond:
  1. The target domain's own lagged history (Self-Only baseline), AND
  2. Hour-of-day + weekend diurnal baselines (fit strictly inside training folds).

Calibration & Null Controls:
  - Positive control: solar_wind -> kp_index (known physics; must be detected)
  - Negative control: whole-day circular shifts of foreign domains (preserves
    intraday cycles and bursts), Holm-adjusted across all target domains.
"""

from __future__ import annotations

import argparse
import json
import math
import time
import warnings
from pathlib import Path

import numpy as np
import pandas as pd

from .evidence import _holm_adjust

warnings.filterwarnings("ignore")

DOMAIN_FEATURES = {
    "heliophysics": ["solar_wind_speed", "solar_wind_density", "solar_wind_bt", "solar_wind_bz_gsm", "kp_index", "f107_flux"],
    "geophysics": ["eq_energy_log10", "earth_tide_ugal"],
    "atmosphere": ["weather_nyc_pressure_hpa", "weather_nyc_temp_c"],
    "quantum": ["quantum_randomness_score", "quantum_mean_dev", "quantum_bit_balance"],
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

DIFF_COLS = {"weather_nyc_pressure_hpa", "weather_nyc_temp_c", "solar_wind_speed", "f107_flux"}
LAGS_HOURS = (1, 2, 3, 6)


def _r2_oos(y_true: np.ndarray, y_pred: np.ndarray) -> float:
    ss_res = float(np.sum((y_true - y_pred) ** 2))
    ss_tot = float(np.sum((y_true - np.mean(y_true)) ** 2))
    if ss_tot <= 1e-12:
        return 0.0
    return 1.0 - ss_res / ss_tot


def _diurnal_residualize(train_df: pd.DataFrame, test_df: pd.DataFrame,
                         y_tr: np.ndarray, y_te: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Subtract (hour_of_day, is_weekend) mean fit ONLY on train_df (zero leakage)."""
    dt_tr = pd.to_datetime(train_df["hour_utc"], unit="s", utc=True)
    dt_te = pd.to_datetime(test_df["hour_utc"], unit="s", utc=True)
    k_tr = (dt_tr.dt.hour * 2 + (dt_tr.dt.dayofweek >= 5).astype(int)).values
    k_te = (dt_te.dt.hour * 2 + (dt_te.dt.dayofweek >= 5).astype(int)).values
    gmean = float(np.nanmean(y_tr)) if np.isfinite(y_tr).any() else 0.0
    means = pd.Series(y_tr).groupby(k_tr).mean().to_dict()
    res_tr = np.array([v - means.get(k, gmean) if np.isfinite(v) else np.nan for v, k in zip(y_tr, k_tr)])
    res_te = np.array([v - means.get(k, gmean) if np.isfinite(v) else np.nan for v, k in zip(y_te, k_te)])
    return res_tr, res_te


def _build_features(df: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    feats = {}
    for c in cols:
        if c not in df.columns or df[c].notna().sum() < 200:
            continue
        s = df[c].astype(float)
        if c in DIFF_COLS:
            s = s.diff()
        for lag in LAGS_HOURS:
            feats[f"{c}_lag{lag}h"] = s.shift(lag).values
        feats[f"{c}_mean3h"] = s.shift(1).rolling(3, min_periods=1).mean().values
        feats[f"{c}_std12h"] = s.shift(1).rolling(12, min_periods=3).std().values
    return pd.DataFrame(feats, index=df.index)


def _walk_forward_lgbm(df: pd.DataFrame, target_col: str, self_cols: list[str],
                       foreign_cols: list[str], shift_days: int = 0,
                       collect_drivers: bool = False) -> tuple[float, float, list[dict]]:
    import lightgbm as lgb

    work = df.copy()
    if shift_days != 0 and foreign_cols:
        shift_hours = shift_days * 24
        for c in foreign_cols:
            if c in work.columns:
                work[c] = np.roll(work[c].values, shift_hours)

    raw_y = work[target_col].astype(float)
    if target_col in DIFF_COLS:
        raw_y = raw_y.diff()
    y_all = raw_y.values

    X_self = _build_features(work, self_cols)
    X_cross = _build_features(work, self_cols + foreign_cols)
    self_names = set(X_self.columns)

    dt = pd.to_datetime(work["hour_utc"], unit="s", utc=True)
    months = sorted(dt.dt.strftime("%Y-%m").unique())
    m_arr = dt.dt.strftime("%Y-%m").values

    s_scores, c_scores = [], []
    foreign_gain: dict[str, float] = {}

    for i in range(2, len(months)):
        tm = months[i]
        tr_mask = m_arr < tm
        te_mask = m_arr == tm
        if tr_mask.sum() < 300 or te_mask.sum() < 80:
            continue
        y_tr_res, y_te_res = _diurnal_residualize(work[tr_mask], work[te_mask], y_all[tr_mask], y_all[te_mask])
        v_tr = np.isfinite(y_tr_res)
        v_te = np.isfinite(y_te_res)
        if v_tr.sum() < 200 or v_te.sum() < 50:
            continue

        params = dict(
            n_estimators=120, learning_rate=0.04, num_leaves=15,
            min_child_samples=25, subsample=0.8, colsample_bytree=0.8,
            reg_alpha=1.0, reg_lambda=5.0, random_state=42 + i,
            verbose=-1, n_jobs=2,
        )
        ms = lgb.LGBMRegressor(**params)
        ms.fit(X_self.iloc[tr_mask][v_tr], y_tr_res[v_tr])
        ps = ms.predict(X_self.iloc[te_mask][v_te])

        mc = lgb.LGBMRegressor(**params)
        mc.fit(X_cross.iloc[tr_mask][v_tr], y_tr_res[v_tr])
        pc = mc.predict(X_cross.iloc[te_mask][v_te])

        s_scores.append(_r2_oos(y_te_res[v_te], ps))
        c_scores.append(_r2_oos(y_te_res[v_te], pc))

        if collect_drivers:
            gains = mc.booster_.feature_importance(importance_type="gain")
            total_g = float(np.sum(gains)) or 1.0
            for fname, g in zip(X_cross.columns, gains):
                if fname not in self_names and g > 0:
                    foreign_gain[fname] = foreign_gain.get(fname, 0.0) + float(g) / total_g

    if not s_scores:
        return float("nan"), float("nan"), []

    drivers = []
    if collect_drivers and foreign_gain:
        n_f = len(s_scores)
        top = sorted(foreign_gain.items(), key=lambda kv: kv[1], reverse=True)[:3]
        drivers = [{"feature": k, "share_pct": round(100.0 * v / n_f, 1)} for k, v in top]

    return float(np.mean(s_scores)), float(np.mean(c_scores)), drivers


def _run_pytorch_attention(df: pd.DataFrame, target_col: str, self_cols: list[str],
                           foreign_cols: list[str], seq_len: int = 12, epochs: int = 16) -> tuple[float, float]:
    """Train a compact PyTorch Temporal Cross-Attention Net (Self-Only vs Cross-Domain)."""
    import torch
    import torch.nn as nn
    from torch.utils.data import DataLoader, TensorDataset

    torch.manual_seed(42)
    torch.set_num_threads(2)

    class CrossDomainAttentionNet(nn.Module):
        def __init__(self, d_self: int, d_foreign: int, d_model: int = 32, n_heads: int = 4):
            super().__init__()
            self.use_foreign = d_foreign > 0
            self.self_proj = nn.Linear(d_self, d_model)
            enc = nn.TransformerEncoderLayer(
                d_model=d_model, nhead=n_heads, dim_feedforward=64,
                dropout=0.15, batch_first=True, norm_first=True,
            )
            self.self_enc = nn.TransformerEncoder(enc, num_layers=1)
            if self.use_foreign:
                self.for_proj = nn.Linear(d_foreign, d_model)
                self.cross_attn = nn.MultiheadAttention(d_model, n_heads, dropout=0.15, batch_first=True)
                self.norm = nn.LayerNorm(d_model)
            self.head = nn.Sequential(nn.Linear(d_model, 16), nn.GELU(), nn.Linear(16, 1))

        def forward(self, xs, xf=None):
            h = self.self_enc(self.self_proj(xs))
            if self.use_foreign and xf is not None:
                hf = self.for_proj(xf)
                ao, _ = self.cross_attn(h, hf, hf)
                h = self.norm(h + ao)
            return self.head(h[:, -1, :]).squeeze(-1)

    work = df.copy()
    valid_self = [c for c in self_cols if c in work.columns and work[c].notna().sum() >= 300]
    valid_for = [c for c in foreign_cols if c in work.columns and work[c].notna().sum() >= 300]
    if not valid_self or not valid_for:
        return float("nan"), float("nan")

    for c in set(valid_self + valid_for):
        if c in DIFF_COLS:
            work[c] = work[c].diff()

    raw_y = work[target_col].astype(float)
    if target_col in DIFF_COLS:
        raw_y = raw_y.diff()
    y_raw = raw_y.values

    # Walk-forward split: train on first 75% of timeline, test on final 25% held-out future
    split_idx = int(len(work) * 0.75)
    y_tr_res, y_te_res = _diurnal_residualize(work.iloc[:split_idx], work.iloc[split_idx:], y_raw[:split_idx], y_raw[split_idx:])
    y_all = np.concatenate([y_tr_res, y_te_res])

    def norm_block(cols: list[str]) -> np.ndarray:
        M = work[cols].astype(float).values
        mu = np.nanmean(M[:split_idx], axis=0)
        sd = np.nanstd(M[:split_idx], axis=0)
        mu = np.where(np.isfinite(mu), mu, 0.0)
        sd = np.where((np.isfinite(sd)) & (sd > 1e-8), sd, 1.0)
        return np.clip(np.where(np.isfinite(M), (M - mu) / sd, 0.0), -5.0, 5.0)

    Ms = norm_block(valid_self)
    Mf = norm_block(valid_for)

    Xs_tr, Xf_tr, yt, Xs_te, Xf_te, yv = [], [], [], [], [], []
    for idx in range(seq_len, len(work)):
        if not np.isfinite(y_all[idx]):
            continue
        if idx < split_idx:
            Xs_tr.append(Ms[idx - seq_len:idx])
            Xf_tr.append(Mf[idx - seq_len:idx])
            yt.append(y_all[idx])
        else:
            Xs_te.append(Ms[idx - seq_len:idx])
            Xf_te.append(Mf[idx - seq_len:idx])
            yv.append(y_all[idx])

    if len(yt) < 300 or len(yv) < 100:
        return float("nan"), float("nan")

    Xs_tr_t = torch.tensor(np.array(Xs_tr), dtype=torch.float32)
    Xf_tr_t = torch.tensor(np.array(Xf_tr), dtype=torch.float32)
    yt_t = torch.tensor(np.array(yt), dtype=torch.float32)
    Xs_te_t = torch.tensor(np.array(Xs_te), dtype=torch.float32)
    Xf_te_t = torch.tensor(np.array(Xf_te), dtype=torch.float32)
    yv_arr = np.array(yv)

    def fit_eval(use_foreign: bool) -> float:
        torch.manual_seed(42)
        model = CrossDomainAttentionNet(Ms.shape[1], Mf.shape[1] if use_foreign else 0)
        opt = torch.optim.AdamW(model.parameters(), lr=2e-3, weight_decay=1e-2)
        loss_fn = nn.HuberLoss()
        loader = DataLoader(TensorDataset(Xs_tr_t, Xf_tr_t, yt_t), batch_size=96, shuffle=True)
        model.train()
        for _ in range(epochs):
            for xs, xf, yb in loader:
                opt.zero_grad()
                loss = loss_fn(model(xs, xf if use_foreign else None), yb)
                loss.backward()
                torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
                opt.step()
        model.eval()
        with torch.no_grad():
            pred = model(Xs_te_t, Xf_te_t if use_foreign else None).numpy()
        return _r2_oos(yv_arr, pred)

    return fit_eval(False), fit_eval(True)


def run_probe(parquet_1h: Path, iterations: int = 25, seed: int = 20261209) -> dict:
    df = pd.read_parquet(parquet_1h).sort_values("hour_utc").reset_index(drop=True)
    rng = np.random.default_rng(seed)
    max_days = max(10, len(df) // 24 - 4)

    # 1. Positive control: solar_wind -> kp_index (LightGBM + PyTorch Attention)
    sw_cols = ["solar_wind_speed", "solar_wind_bz_gsm", "solar_wind_bt", "solar_wind_density"]
    cal_s, cal_c, cal_drivers = _walk_forward_lgbm(df, "kp_index", ["kp_index"], sw_cols, collect_drivers=True)
    cal_delta = cal_c - cal_s if math.isfinite(cal_s) and math.isfinite(cal_c) else 0.0
    cal_null = []
    for _ in range(iterations):
        sh = int(rng.integers(3, max_days))
        ns, nc, _ = _walk_forward_lgbm(df, "kp_index", ["kp_index"], sw_cols, shift_days=sh)
        if math.isfinite(ns) and math.isfinite(nc):
            cal_null.append(nc - ns)
    cal_p = (1 + sum(v >= cal_delta for v in cal_null)) / (len(cal_null) + 1) if cal_null else 1.0

    nn_cal_s, nn_cal_c = _run_pytorch_attention(df, "kp_index", ["kp_index"], sw_cols)
    nn_cal_delta = (nn_cal_c - nn_cal_s) if math.isfinite(nn_cal_s) and math.isfinite(nn_cal_c) else None

    # 2. All 7 target domains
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
        s_r2, c_r2, drivers = _walk_forward_lgbm(df, target_col, self_cols, foreign_cols, collect_drivers=True)
        if not (math.isfinite(s_r2) and math.isfinite(c_r2)):
            continue
        delta = c_r2 - s_r2
        null_deltas = []
        for _ in range(iterations):
            sh = int(rng.integers(3, max_days))
            ns, nc, _ = _walk_forward_lgbm(df, target_col, self_cols, foreign_cols, shift_days=sh)
            if math.isfinite(ns) and math.isfinite(nc):
                null_deltas.append(nc - ns)
        p_val = (1 + sum(v >= delta for v in null_deltas)) / (len(null_deltas) + 1) if null_deltas else 1.0

        nn_s, nn_c = _run_pytorch_attention(df, target_col, self_cols, foreign_cols)
        nn_delta = round(nn_c - nn_s, 4) if math.isfinite(nn_s) and math.isfinite(nn_c) else None

        rows.append({
            "target_domain": dom,
            "target_metric": target_col,
            "model": "LightGBM + PyTorch Attention",
            "self_score": round(s_r2, 4),
            "cross_score": round(c_r2, 4),
            "delta_skill": round(delta, 4),
            "null_mean_delta": round(float(np.mean(null_deltas)), 4) if null_deltas else 0.0,
            "p_value": round(p_val, 4),
            "nn_self_score": round(nn_s, 4) if math.isfinite(nn_s) else None,
            "nn_cross_score": round(nn_c, 4) if math.isfinite(nn_c) else None,
            "nn_delta_skill": nn_delta,
            "top_drivers": drivers,
        })

    if rows:
        holm = _holm_adjust([r["p_value"] for r in rows])
        for r, h in zip(rows, holm):
            r["p_holm"] = round(h, 4)

    return {
        "generated_at": time.time(),
        "status": "nonlinear_ml_and_neural_probe_completed",
        "model": "LightGBM + PyTorch Cross-Attention (Walk-Forward)",
        "method": "Diurnal + weekend residualized monthly walk-forward CV; LightGBM + PyTorch Temporal Cross-Attention; whole-day shift null control",
        "rows_used": int(len(df)),
        "iterations": iterations,
        "calibration": {
            "label": "Known physics: solar_wind -> kp_index",
            "self_score": round(cal_s, 4) if math.isfinite(cal_s) else None,
            "cross_score": round(cal_c, 4) if math.isfinite(cal_c) else None,
            "delta_skill": round(cal_delta, 4),
            "p_value": round(cal_p, 4),
            "nn_delta_skill": round(nn_cal_delta, 4) if nn_cal_delta is not None else None,
            "top_drivers": cal_drivers,
            "detected": bool(cal_p < 0.05 and cal_delta > 0.015),
        },
        "targets": rows,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--parquet", type=Path, default=Path("exports/hf_dataset/aligned_1h/all_hours.parquet"))
    parser.add_argument("--out", type=Path, default=Path("logs/research/ml_probe.json"))
    parser.add_argument("--iterations", type=int, default=25)
    args = parser.parse_args()
    result = run_probe(args.parquet, iterations=args.iterations)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    tmp = args.out.with_suffix(".tmp")
    tmp.write_text(json.dumps(result, indent=2), encoding="utf-8")
    tmp.replace(args.out)
    print(json.dumps({
        "calibration": result["calibration"],
        "targets": [(r["target_domain"], r["delta_skill"], r["nn_delta_skill"], r["p_holm"]) for r in result["targets"]],
    }, indent=2))


if __name__ == "__main__":
    main()
