#!/usr/bin/env python3
"""Explicit manual capture script for immutable Legacy Baseline A (`LEGACY:SPY_5Y`).

IMPORTANT:
  - Normal regression tests MUST NEVER call this script or overwrite expected values.
  - Passing `--write` explicitly regenerates `tests/fixtures/legacy_baselines.json`.
  - Runs strictly against local datasets and isolates `engine.DATA_DIR` / temp directories
    so `data/runs.db*` and original CSVs are never modified.
  - Fixes F-03: computes real ROC-AUC for LogisticRegression on BOTH raw predicted
    probabilities and trailing-smoothed probabilities using repository `_roc_auc_np`
    cross-checked against `sklearn.metrics.roc_auc_score` (never substituting missing
    metrics with 0.0!).
  - Clarifies `profit_factor: null` serialization semantics via `profit_factor_status`
    (`positive_infinity_no_losing_trades` vs `finite` vs `zero_no_winning_trades`).
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.metadata
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from typing import Any
from unittest.mock import patch

import numpy as np
import pandas as pd
from sklearn.metrics import roc_auc_score

REPO_ROOT = Path(__file__).resolve().parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
ML_DIR = REPO_ROOT / "Market_Regime_Prediction"
DEFAULT_OUTPUT_PATH = REPO_ROOT / "tests" / "fixtures" / "legacy_baselines.json"
EXPECTED_FROZEN_V3_COMMIT = "5bd22a699ab1e949c88b849160f8eb82bbf6f612"
BASELINE_PRODUCTION_FILES: tuple[str, ...] = (
    "Trading Strategies Backtesting System/pipeline.py",
    "Trading Strategies Backtesting System/backtester.py",
    "Trading Strategies Backtesting System/strategy.py",
    "Trading Strategies Backtesting System/engine.py",
    "Market_Regime_Prediction/preprocessing_pipeline.py",
    "Market_Regime_Prediction/LogisticRegression.py",
    "Market_Regime_Prediction/ensemble_models.py",
)

for _p in (str(REPO_ROOT), str(BACKTEST_DIR), str(ML_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from backtester import Backtest  # noqa: E402
import engine  # noqa: E402
from ensemble_models import _roc_auc_np  # noqa: E402
from LogisticRegression import LogisticRegression  # noqa: E402
from pipeline import DataPipeline  # noqa: E402
from preprocessing_pipeline import Pipeline  # noqa: E402
from strategy import MACrossover, MLHybridStrategy, RSIMeanReversion  # noqa: E402
from tests.fixtures.synthetic_ohlcv import (  # noqa: E402
    make_flat_price_ohlcv,
    make_zero_volume_ohlcv,
)


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def inspect_source_provenance(
    repo_root: Path = REPO_ROOT,
    expected_v3_commit: str = EXPECTED_FROZEN_V3_COMMIT,
) -> dict[str, Any]:
    """Verifies actual Git revision and byte-level production-file identity against frozen v3."""
    def _git(*args: str) -> subprocess.CompletedProcess[bytes]:
        return subprocess.run(
            ["git", "-C", str(repo_root), *args],
            capture_output=True,
            check=False,
        )

    head_proc = _git("rev-parse", "HEAD")
    branch_proc = _git("rev-parse", "--abbrev-ref", "HEAD")
    actual_head = head_proc.stdout.decode("utf-8", errors="replace").strip() if head_proc.returncode == 0 else None
    actual_branch = branch_proc.stdout.decode("utf-8", errors="replace").strip() if branch_proc.returncode == 0 else None

    status_proc = _git("status", "--porcelain", "--", *BASELINE_PRODUCTION_FILES)
    dirty_status = (
        [ln for ln in status_proc.stdout.decode("utf-8", errors="replace").splitlines() if ln.strip()]
        if status_proc.returncode == 0
        else []
    )

    has_expected_ref = _git("cat-file", "-e", f"{expected_v3_commit}^{{commit}}").returncode == 0
    file_hashes: dict[str, str] = {}
    modified_vs_v3: list[str] = []
    missing_files: list[str] = []
    for rel in BASELINE_PRODUCTION_FILES:
        fp = repo_root / rel
        if not fp.is_file():
            missing_files.append(rel)
            modified_vs_v3.append(rel)
            continue
        disk_bytes = fp.read_bytes()
        file_hashes[rel] = hashlib.sha256(disk_bytes).hexdigest()
        if has_expected_ref:
            show_proc = _git("show", f"{expected_v3_commit}:{rel}")
            if show_proc.returncode != 0 or show_proc.stdout != disk_bytes:
                modified_vs_v3.append(rel)
        else:
            modified_vs_v3.append(rel)

    identical = bool(has_expected_ref and not missing_files and not modified_vs_v3 and not dirty_status)
    return {
        "actual_git_head": actual_head,
        "actual_branch": actual_branch,
        "frozen_v3_reference_commit": expected_v3_commit,
        "frozen_v3_commit_present": has_expected_ref,
        "dirty_production_status": dirty_status,
        "missing_production_files": missing_files,
        "modified_production_files": sorted(set(modified_vs_v3)),
        "production_source_identical_to_v3": identical,
        "matches_frozen_v3_production_source": identical,
        "source_snapshot_kind": "frozen_v3_equivalent" if identical else "modified_candidate",
        "source_file_sha256": file_hashes,
    }


def _load_flat_csv(path: Path) -> pd.DataFrame:
    df = pd.read_csv(path, index_col=0, parse_dates=True)
    df.index = pd.to_datetime(df.index)
    return df.sort_index()


def _load_legacy_spy(path: Path) -> pd.DataFrame:
    dp = DataPipeline(start_date=None, end_date=None, ticker="SPY")
    df = dp.fetch_data(str(path))
    if not isinstance(df.index, pd.DatetimeIndex):
        df.index = pd.to_datetime(df.index)
    return df.sort_index()


def _profit_factor_json(raw_pf: Any) -> tuple[float | None, str]:
    f = float(raw_pf)
    if math.isnan(f):
        return None, "undefined_nan"
    if math.isinf(f) and f > 0:
        return None, "positive_infinity_no_losing_trades"
    if math.isinf(f) and f < 0:
        return None, "negative_infinity"
    if f == 0.0:
        return 0.0, "zero_no_winning_trades"
    return f, "finite"


def _bt_metrics_summary(bt: Backtest) -> dict[str, Any]:
    m = bt.cal_metrics()
    pf_val, pf_status = _profit_factor_json(m["Profit factor"])
    return {
        "total_return": float(m["Total returns"]),
        "sharpe_ratio": float(m["Sharpe Ratio"]),
        "max_drawdown": float(m["Max drawdown"]),
        "win_rate": float(m["Win rate"]),
        "profit_factor": pf_val,
        "profit_factor_status": pf_status,
        "buy_hold": float(m["Baseline score (buy-hold)"]),
        "total_trades": int(len(bt.trade_history)),
    }


def _smooth_probs(probs: np.ndarray, smooth_window: int | None) -> np.ndarray:
    """Matches LogisticRegression.predict() trailing-window smoothing exactly."""
    p = np.asarray(probs, dtype=float).ravel()
    if smooth_window is not None and smooth_window > 1:
        return np.array(
            [np.mean(p[max(0, i - smooth_window + 1):i + 1]) for i in range(len(p))],
            dtype=float,
        )
    return p.copy()


def _dataset_profile(path: Path, df: pd.DataFrame, repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    lines = path.read_text().splitlines()
    rep_indices = sorted({0, min(1, len(df) - 1), len(df) // 2, max(0, len(df) - 2), len(df) - 1})
    rep_rows = []
    for idx in rep_indices:
        row = df.iloc[idx]
        rep_rows.append(
            {
                "date": df.index[idx].strftime("%Y-%m-%d"),
                **{str(c): float(row[c]) for c in df.columns},
            }
        )
    return {
        "repo_relative_path": str(path.relative_to(repo_root)),
        "bytes": path.stat().st_size,
        "sha256": _sha256(path),
        "raw_lines_including_header": len(lines),
        "header_preview": lines[:4],
        "rows": int(len(df)),
        "columns": [str(c) for c in df.columns],
        "first_date": df.index.min().strftime("%Y-%m-%d"),
        "last_date": df.index.max().strftime("%Y-%m-%d"),
        "index_tz": str(df.index.tz),
        "duplicate_timestamps": int(df.index.duplicated().sum()),
        "null_counts": {str(c): int(df[c].isna().sum()) for c in df.columns},
        "representative_rows": rep_rows,
    }


def _evaluate_lr_case(
    df_legacy: pd.DataFrame,
    *,
    feature_set: str,
    split_mode: str,
    threshold: float,
    smooth_window: int,
    learning_rate: float = 0.05,
    n_epochs: int = 3000,
    class_weight: str = "balanced",
    previous_invalid_roc_auc: float = 0.0,
) -> dict[str, Any]:
    pipe = Pipeline(df_legacy.copy(), feature_set=feature_set, split_policy="legacy_v1")
    pipe.generate_features()
    pipe.generate_target(horizon=5)
    pipe.clean_and_prepare()
    if split_mode == "80_20":
        X_tr, X_te, y_tr, y_te = pipe.train_test_split_scale(train_ratio=0.8)
    elif split_mode == "65_15_20":
        X_tr, _X_val, X_te, y_tr, _y_val, y_te = pipe.train_val_test_split_scale(
            train_ratio=0.65, val_ratio=0.15
        )
    else:
        raise ValueError(f"Unsupported split_mode: {split_mode}")

    lr = LogisticRegression(
        learning_rate=learning_rate, n_epochs=n_epochs, class_weight=class_weight
    )
    lr.fit(X_tr, y_tr)
    raw_probs = lr.predict_proba(X_te).ravel()
    smooth_probs = _smooth_probs(raw_probs, smooth_window)
    preds = lr.predict(X_te, threshold=threshold, smooth_window=smooth_window)
    # Sanity check: smoothing + threshold matches lr.predict exactly
    np.testing.assert_array_equal(
        (smooth_probs >= threshold).astype(int).reshape(-1, 1), preds
    )

    ev = lr.evaluate(y_te, preds)
    cm = ev["Confusion Matrix"]
    tn, fp, fn, tp = int(cm[0, 0]), int(cm[0, 1]), int(cm[1, 0]), int(cm[1, 1])
    y_flat = y_te.ravel().astype(int)

    auc_np_raw = float(_roc_auc_np(y_flat, raw_probs))
    auc_sk_raw = float(roc_auc_score(y_flat, raw_probs))
    auc_np_sm = float(_roc_auc_np(y_flat, smooth_probs))
    auc_sk_sm = float(roc_auc_score(y_flat, smooth_probs))

    if abs(auc_np_raw - auc_sk_raw) > 1e-12:
        raise RuntimeError(f"Raw ROC-AUC mismatch: _roc_auc_np={auc_np_raw} vs sklearn={auc_sk_raw}")
    if abs(auc_np_sm - auc_sk_sm) > 1e-12:
        raise RuntimeError(f"Smoothed ROC-AUC mismatch: _roc_auc_np={auc_np_sm} vs sklearn={auc_sk_sm}")

    test_df = pipe.get_test_dataframe().copy()
    base = MACrossover(test_df.copy(), 20, 50, full_data=df_legacy)
    hyb = MLHybridStrategy(test_df.copy(), base, preds)
    bt_hyb = Backtest(test_df.copy(), hyb, starting_cash=100_000.0)
    bt_hyb.run()

    return {
        "feature_set": feature_set,
        "split": split_mode,
        "learning_rate": learning_rate,
        "n_epochs": n_epochs,
        "class_weight": class_weight,
        "threshold": threshold,
        "smooth_window": smooth_window,
        "test_rows": int(len(y_flat)),
        "test_positive_count": int(np.sum(y_flat == 1)),
        "test_negative_count": int(np.sum(y_flat == 0)),
        "always_bullish_baseline": float(ev["Baseline (Always Bullish)"]),
        "confusion_matrix": {"tn": tn, "fp": fp, "fn": fn, "tp": tp},
        "accuracy": float(ev["Accuracy"]),
        "precision": float(ev["Precision"]),
        "recall": float(ev["Recall"]),
        "f1_score": float(ev["F1-Score"]),
        "roc_auc": auc_sk_raw,
        "roc_auc_score_convention": "raw_predicted_probabilities (lr.predict_proba(X_test).ravel()); smoothed recorded separately as roc_auc_smoothed_proba",
        "roc_auc_raw_proba": auc_sk_raw,
        "roc_auc_raw_proba_repo_np": auc_np_raw,
        "roc_auc_smoothed_proba": auc_sk_sm,
        "roc_auc_smoothed_proba_repo_np": auc_np_sm,
        "roc_auc_unique_raw_probs": int(len(np.unique(raw_probs))),
        "roc_auc_unique_smoothed_probs": int(len(np.unique(smooth_probs))),
        "logistic_regression_evaluate_returns_roc_auc": ("ROC-AUC" in ev),
        "roc_auc_correction_history": {
            "checkpoint_0fd45694_recorded": previous_invalid_roc_auc,
            "root_cause": (
                "LogisticRegression.evaluate(y_true, y_pred) does not accept y_prob or return 'ROC-AUC'; "
                "checkpoint 0fd45694 used ev.get('ROC-AUC', 0.0), silently recording 0.0 instead of real AUC or null."
            ),
            "corrected_by": "scripts/capture_legacy_baseline.py (verified via _roc_auc_np and sklearn.metrics.roc_auc_score)",
        },
        "final_train_cost": float(lr.cost_history[-1]),
        "hybrid_backtest": _bt_metrics_summary(bt_hyb),
    }


def _collect_env_deps() -> dict[str, str]:
    pkgs = (
        "numpy", "pandas", "matplotlib", "scikit-learn", "xgboost", "lightgbm",
        "torch", "tradingview-rs", "fastapi", "uvicorn", "pydantic",
    )
    out: dict[str, str] = {}
    for pkg in pkgs:
        try:
            out[pkg] = importlib.metadata.version(pkg)
        except importlib.metadata.PackageNotFoundError:
            out[pkg] = "NOT_INSTALLED"
    return out


def compute_baseline_snapshot(
    repo_root: Path = REPO_ROOT,
    source_provenance: dict[str, Any] | None = None,
) -> dict[str, Any]:
    source_prov = source_provenance or inspect_source_provenance(repo_root)
    legacy_path = repo_root / "Trading Strategies Backtesting System" / "SPY_5_years"
    cached_spy_path = repo_root / "data" / "SPY.csv"
    if not legacy_path.is_file():
        raise FileNotFoundError(f"Missing LEGACY:SPY_5Y dataset at {legacy_path}")
    if not cached_spy_path.is_file():
        raise FileNotFoundError(f"Missing cached data/SPY.csv dataset at {cached_spy_path}")

    df_legacy = _load_legacy_spy(legacy_path)
    df_cached = _load_flat_csv(cached_spy_path)

    # Overlap comparison
    overlap_idx = df_legacy.index.intersection(df_cached.index)
    l_ov = df_legacy.loc[overlap_idx]
    c_ov = df_cached.loc[overlap_idx]
    close_diff = (l_ov["Close"] - c_ov["Close"]).abs()
    pct_diff = close_diff / l_ov["Close"] * 100.0
    vol_diff_count = int((l_ov["Volume"] != c_ov["Volume"]).sum())
    sample_dates = [overlap_idx[0], overlap_idx[len(overlap_idx) // 2], overlap_idx[-1]]
    samples = [
        {
            "date": d.strftime("%Y-%m-%d"),
            "spy_5_years_close": float(l_ov.loc[d, "Close"]),
            "data_spy_csv_close": float(c_ov.loc[d, "Close"]),
            "abs_diff": float(close_diff.loc[d]),
            "pct_diff": float(pct_diff.loc[d]),
        }
        for d in sample_dates
    ]

    other_csvs: dict[str, Any] = {}
    for sym in ("AAPL", "NVDA", "AMZN", "GOOGL", "TSLA"):
        p = repo_root / "data" / f"{sym}.csv"
        if p.is_file():
            df_s = _load_flat_csv(p)
            other_csvs[sym] = {
                "sha256": _sha256(p),
                "rows": int(len(df_s)),
                "first_date": df_s.index.min().strftime("%Y-%m-%d"),
                "last_date": df_s.index.max().strftime("%Y-%m-%d"),
                "bytes": p.stat().st_size,
                "header_first_line": p.read_text().splitlines()[0],
            }

    # Discovery verification inside isolated temp dir (zero mutation to repo)
    with tempfile.TemporaryDirectory(prefix="qb_disc_") as td:
        tmp_data = Path(td)
        for sym in ("AAPL", "AMZN", "GOOGL", "NVDA", "TSLA"):
            src = repo_root / "data" / f"{sym}.csv"
            if src.is_file():
                shutil.copyfile(src, tmp_data / f"{sym}.csv")
        with patch.object(engine, "DATA_DIR", tmp_data), patch.object(engine, "LEGACY_SPY_PATH", legacy_path):
            disc_b = {
                k: [v[0], str(v[1].relative_to(repo_root)) if str(v[1]).startswith(str(repo_root)) else str(v[1].name), v[2]]
                for k, v in engine._discover_dataset_paths().items()
            }
            for k, v in disc_b.items():
                if not v[1].startswith("Trading Strategies"):
                    v[1] = f"data/{Path(v[1]).name}"

    # Features & target alignment
    p_basic = Pipeline(df_legacy.copy(), feature_set="basic")
    p_basic.generate_features()
    p_basic.generate_target(horizon=5)
    raw_target_basic = p_basic.df["target"].copy()
    clean_basic = p_basic.clean_and_prepare()

    p_ext = Pipeline(df_legacy.copy(), feature_set="extended")
    p_ext.generate_features()
    p_ext.generate_target(horizon=5)
    raw_target_ext = p_ext.df["target"].copy()
    clean_ext = p_ext.clean_and_prepare()

    def _rows_payload(df: pd.DataFrame, cols: list[str], sl: slice) -> list[dict[str, Any]]:
        out = []
        for idx, row in df.iloc[sl].iterrows():
            out.append(
                {
                    "date": idx.strftime("%Y-%m-%d"),
                    **{c: float(row[c]) for c in cols},
                    "target": int(row["target"]),
                }
            )
        return out

    # Target alignment verification (explicit future Close[t+5] > SMA_50[t])
    first_clean_date = clean_basic.index[0]
    pos0 = df_legacy.index.get_loc(first_clean_date)
    sma50_pos0 = float(df_legacy["Close"].rolling(50).mean().iloc[pos0])
    close_p5 = float(df_legacy["Close"].iloc[pos0 + 5])
    target_alignment = {
        "horizon": 5,
        "raw_rows": int(len(df_legacy)),
        "trailing_nan_target_rows": int(raw_target_basic.iloc[-5:].isna().sum()),
        "total_nan_target_rows": int(raw_target_basic.isna().sum()),
        "non_null_target_rows": int(raw_target_basic.notna().sum()),
        "first_clean_date": first_clean_date.strftime("%Y-%m-%d"),
        "first_clean_sma50": sma50_pos0,
        "first_clean_close_plus_5": close_p5,
        "first_clean_target": int(clean_basic["target"].iloc[0]),
        "last_clean_date": clean_basic.index[-1].strftime("%Y-%m-%d"),
        "last_clean_raw_index_pos": int(df_legacy.index.get_loc(clean_basic.index[-1])),
        "last_5_raw_dates_have_nan_target": bool(raw_target_basic.iloc[-5:].isna().all()),
        "basic_and_ext_target_identical": bool(raw_target_basic.equals(raw_target_ext)),
    }

    # Edge cases
    flat_pipe = Pipeline(make_flat_price_ohlcv(80), feature_set="extended")
    flat_f = flat_pipe.generate_features()
    zvol_f = Pipeline(make_zero_volume_ohlcv(80), feature_set="extended").generate_features()
    edge_cases = {
        "flat_price_last_row": {
            "rsi_14": float(flat_f["rsi_14"].iloc[-1]),
            "vol_10d": float(flat_f["vol_10d"].iloc[-1]),
            "vol_20d": float(flat_f["vol_20d"].iloc[-1]),
            "vol_regime": float(flat_f["vol_regime"].iloc[-1]),
            "sma20_ratio": float(flat_f["sma20_ratio"].iloc[-1]),
            "sma50_ratio": float(flat_f["sma50_ratio"].iloc[-1]),
            "candle_body": float(flat_f["candle_body"].iloc[-1]),
            "intraday_range": float(flat_f["intraday_range"].iloc[-1]),
        },
        "zero_volume_last_row": {"volume_ratio": float(zvol_f["volume_ratio"].iloc[-1])},
        "flat_price_warmup_nan_counts": {c: int(flat_f[c].isna().sum()) for c in flat_pipe.feature_names},
        "note": "Matches exact existing preprocessing_pipeline.py (flat rsi_14=0.0, zero volume_ratio=0.0, flat vol_regime=0.0).",
    }

    # Splits on LEGACY:SPY_5Y
    pb = Pipeline(df_legacy.copy(), feature_set="basic", split_policy="legacy_v1")
    pb.clean_and_prepare()
    pb.train_test_split_scale(train_ratio=0.8)
    s80_20 = {
        "train_rows": int(len(pb.train_df)),
        "test_rows": int(len(pb.test_df)),
        "train_range": [pb.train_df.index.min().strftime("%Y-%m-%d"), pb.train_df.index.max().strftime("%Y-%m-%d")],
        "test_range": [pb.test_df.index.min().strftime("%Y-%m-%d"), pb.test_df.index.max().strftime("%Y-%m-%d")],
        "test_always_bullish_acc": float(np.mean(pb.test_df["target"].values == 1)),
    }

    pb65 = Pipeline(df_legacy.copy(), feature_set="basic", split_policy="legacy_v1")
    pb65.clean_and_prepare()
    pb65.train_val_test_split_scale(train_ratio=0.65, val_ratio=0.15)
    s65 = {
        "train_rows": int(len(pb65.train_df)),
        "val_rows": int(len(pb65.val_df)),
        "test_rows": int(len(pb65.test_df)),
        "train_range": [pb65.train_df.index.min().strftime("%Y-%m-%d"), pb65.train_df.index.max().strftime("%Y-%m-%d")],
        "val_range": [pb65.val_df.index.min().strftime("%Y-%m-%d"), pb65.val_df.index.max().strftime("%Y-%m-%d")],
        "test_range": [pb65.test_df.index.min().strftime("%Y-%m-%d"), pb65.test_df.index.max().strftime("%Y-%m-%d")],
    }

    phpo = Pipeline(df_legacy.copy(), feature_set="extended", split_policy="legacy_v1")
    phpo.clean_and_prepare()
    phpo.train_val_tune_test_split_scale(train_ratio=0.55, val_ratio=0.12, tune_ratio=0.13, purge_gap=5)
    shpo = {
        "train_rows": int(len(phpo.train_df)),
        "val_rows": int(len(phpo.val_df)),
        "tune_rows": int(len(phpo.tune_df)),
        "test_rows": int(len(phpo.test_df)),
        "purge_gap": 5,
        "excluded_rows": int(len(phpo.clean_df) - len(phpo.train_df) - len(phpo.val_df) - len(phpo.tune_df) - len(phpo.test_df)),
        "test_range": [phpo.test_df.index.min().strftime("%Y-%m-%d"), phpo.test_df.index.max().strftime("%Y-%m-%d")],
    }

    pwf = Pipeline(df_legacy.copy(), feature_set="basic", split_policy="legacy_v1")
    pwf.clean_and_prepare()
    wf_folds = [
        {
            "fold": int(f["fold"]),
            "train_rows": int(len(f["train_df"])),
            "test_rows": int(len(f["test_df"])),
            "train_end": f["train_df"].index.max().strftime("%Y-%m-%d"),
            "test_start": f["test_df"].index.min().strftime("%Y-%m-%d"),
        }
        for f in pwf.generate_walk_forward_splits(n_folds=4, mode="expanding", purge_gap=5)
    ]

    # Deterministic strategies & models
    test_240 = pb.get_test_dataframe().copy()
    bt_ma_oos = Backtest(test_240.copy(), MACrossover(test_240.copy(), 20, 50, full_data=df_legacy), starting_cash=100_000.0)
    bt_ma_oos.run()

    bt_rsi_oos = Backtest(test_240.copy(), RSIMeanReversion(test_240.copy(), 14, oversold=30, overbought=70, full_data=df_legacy), starting_cash=100_000.0)
    bt_rsi_oos.run()

    lr_4f = _evaluate_lr_case(df_legacy, feature_set="basic", split_mode="80_20", threshold=0.22, smooth_window=3)
    lr_14f = _evaluate_lr_case(df_legacy, feature_set="extended", split_mode="65_15_20", threshold=0.30, smooth_window=3)

    bt_ma_full_leg = Backtest(df_legacy.copy(), MACrossover(df_legacy.copy(), 20, 50), starting_cash=100_000.0)
    bt_ma_full_leg.run()

    bt_ma_full_cached = Backtest(df_cached.copy(), MACrossover(df_cached.copy(), 20, 50), starting_cash=100_000.0)
    bt_ma_full_cached.run()

    df_cached_ov = df_cached.loc[overlap_idx].copy()
    bt_ma_ov_cached = Backtest(df_cached_ov.copy(), MACrossover(df_cached_ov.copy(), 20, 50), starting_cash=100_000.0)
    bt_ma_ov_cached.run()

    # Engine-level runs in completely isolated DATA_DIR (zero touch to real data/runs.db)
    # Use explicit LEGACY:SPY_5Y on Phase 2+ engine.py so bare "SPY" never shadows TradingView.
    legacy_eng_dataset_id = getattr(engine, "LEGACY_SPY_ID", "SPY")
    with tempfile.TemporaryDirectory(prefix="qb_eng_") as td:
        with patch.object(engine, "DATA_DIR", Path(td)), patch.object(engine, "LEGACY_SPY_PATH", legacy_path):
            res_eng_ma = engine.run_backtest(
                {
                    "dataset_id": legacy_eng_dataset_id,
                    "strategy": "MACrossover",
                    "starting_capital": 100_000.0,
                    "commission_pct": 0.0,
                    "slippage_bps": 0.0,
                    "params": {"short_window": 20, "long_window": 50},
                }
            )
            res_eng_pure = engine.run_backtest(
                {
                    "dataset_id": legacy_eng_dataset_id,
                    "strategy": "PureMLStrategy",
                    "starting_capital": 100_000.0,
                    "params": {
                        "model_type": "logistic_regression",
                        "feature_set": "basic",
                        "split_policy": "legacy_v1",
                        "n_epochs": 3000,
                        "entry_threshold": 0.45,
                        "exit_threshold": 0.35,
                        "smooth_window": 3,
                    },
                }
            )

    eng_ma_m = res_eng_ma.metrics
    eng_pure_m = res_eng_pure.metrics

    captured_commit = (
        source_prov["frozen_v3_reference_commit"]
        if source_prov.get("matches_frozen_v3_production_source")
        else (source_prov.get("actual_git_head") or "UNKNOWN_MODIFIED_SOURCE")
    )

    return {
        "schema_version": 2,
        "baseline_id": "LEGACY:SPY_5Y",
        "captured_from_commit": captured_commit,
        "source_provenance": source_prov,
        "provenance": {
            "capture_script": "scripts/capture_legacy_baseline.py",
            "verify_script": "scripts/verify_legacy_baseline.py",
            "test_suite": "tests/test_legacy_regression_baselines.py",
            "untracked_dataset_provisioning": (
                "Legacy CSVs are intentionally untracked in Git. Copy "
                "'Trading Strategies Backtesting System/SPY_5_years' and data/{SPY,AAPL,NVDA,AMZN,GOOGL,TSLA}.csv "
                "into the workspace and verify SHA-256 checksums before running verification."
            ),
            "reproduction_commands": [
                ".venv/bin/python scripts/verify_legacy_baseline.py",
                ".venv-tv-migration/bin/python scripts/verify_legacy_baseline.py",
                ".venv-tv-migration/bin/python -m unittest tests/test_legacy_regression_baselines.py -v",
            ],
            "profit_factor_null_policy": (
                "Backtest.cal_metrics() returns numpy.inf when tot_lose==0 and tot_win>0; JSON sanitization "
                "serializes non-finite floats as null. Every backtest entry records profit_factor_status to "
                "distinguish 'positive_infinity_no_losing_trades' from 'undefined_nan', 'zero_no_winning_trades', and 'finite'."
            ),
        },
        "environment": {
            "python": sys.version,
            "dependencies": _collect_env_deps(),
            "reproducibility": {
                "float_atol": 1e-10,
                "metric_atol": 1e-6,
                "roc_auc_cross_check_atol": 1e-12,
                "notes": "NumPy LogisticRegression is deterministic (zero RNG); PyTorch/GBDT tolerances may vary across platforms.",
            },
        },
        "datasets": {
            "LEGACY:SPY_5Y": _dataset_profile(legacy_path, df_legacy, repo_root),
            "data/SPY.csv": _dataset_profile(cached_spy_path, df_cached, repo_root),
            "spy_overlap_comparison": {
                "overlap_dates": int(len(overlap_idx)),
                "overlap_first": overlap_idx.min().strftime("%Y-%m-%d"),
                "overlap_last": overlap_idx.max().strftime("%Y-%m-%d"),
                "close_diff_count_nonzero": int((close_diff > 0).sum()),
                "close_diff_count_gt_1e_6": int((close_diff > 1e-6).sum()),
                "close_abs_diff_min": float(close_diff.min()),
                "close_abs_diff_max": float(close_diff.max()),
                "close_abs_diff_mean": float(close_diff.mean()),
                "close_pct_diff_min": float(pct_diff.min()),
                "close_pct_diff_max": float(pct_diff.max()),
                "close_pct_diff_mean": float(pct_diff.mean()),
                "volume_diff_count_nonzero": vol_diff_count,
                "ratio_first_date": float(c_ov["Close"].iloc[0] / l_ov["Close"].iloc[0]),
                "ratio_last_date": float(c_ov["Close"].iloc[-1] / l_ov["Close"].iloc[-1]),
                "sample_comparisons": samples,
            },
            "other_cached_csvs": other_csvs,
            "engine_discovery_without_data_spy_csv": disc_b,
            "discovery_override_note": (
                "In engine.py:202-218, LEGACY_SPY_PATH populates found['SPY'] first, then data/SPY.csv "
                "overwrites found['SPY'] when present."
            ),
        },
        "ml_features": {
            "source_file": "Market_Regime_Prediction/preprocessing_pipeline.py",
            "target_alignment": target_alignment,
            "basic_4f": {
                "feature_count": len(p_basic.feature_names),
                "feature_names_ordered": list(p_basic.feature_names),
                "raw_rows": int(len(df_legacy)),
                "clean_rows": int(len(clean_basic)),
                "warmup_and_tail_dropped": int(len(df_legacy) - len(clean_basic)),
                "clean_first_date": clean_basic.index.min().strftime("%Y-%m-%d"),
                "clean_last_date": clean_basic.index.max().strftime("%Y-%m-%d"),
                "first_3_clean_rows_raw": _rows_payload(clean_basic, list(p_basic.feature_names), slice(0, 3)),
                "last_3_clean_rows_raw": _rows_payload(clean_basic, list(p_basic.feature_names), slice(-3, None)),
                "target_positive_rate_clean": float(clean_basic["target"].mean()),
            },
            "extended_14f": {
                "feature_count": len(p_ext.feature_names),
                "feature_names_ordered": list(p_ext.feature_names),
                "raw_rows": int(len(df_legacy)),
                "clean_rows": int(len(clean_ext)),
                "warmup_and_tail_dropped": int(len(df_legacy) - len(clean_ext)),
                "clean_first_date": clean_ext.index.min().strftime("%Y-%m-%d"),
                "clean_last_date": clean_ext.index.max().strftime("%Y-%m-%d"),
                "first_3_clean_rows_raw": _rows_payload(clean_ext, list(p_ext.feature_names), slice(0, 3)),
                "last_3_clean_rows_raw": _rows_payload(clean_ext, list(p_ext.feature_names), slice(-3, None)),
                "target_positive_rate_clean": float(clean_ext["target"].mean()),
            },
            "edge_cases": edge_cases,
        },
        "splits_on_legacy_spy_5y": {
            "80_20": s80_20,
            "65_15_20": s65,
            "4way_hpo_purge5": shpo,
            "wf_cv_4fold_expanding_purge5": wf_folds,
        },
        "strategy_and_model_baselines_legacy_spy_5y": {
            "oos_240d_MACrossover_20_50": _bt_metrics_summary(bt_ma_oos),
            "oos_240d_RSIMeanReversion_14_30_70": _bt_metrics_summary(bt_rsi_oos),
            "oos_240d_LogisticRegression_4F_MLHybrid": lr_4f,
            "oos_240d_LogisticRegression_14F_MLHybrid": lr_14f,
            "full_5y_MACrossover_20_50_SPY_5_years": _bt_metrics_summary(bt_ma_full_leg),
            "full_window_MACrossover_20_50_data_SPY_csv": _bt_metrics_summary(bt_ma_full_cached),
            "same_overlap_1254d_MACrossover_20_50_data_SPY_csv": _bt_metrics_summary(bt_ma_ov_cached),
            "engine_run_backtest_B_SPY_MACrossover": {
                "total_return": float(eng_ma_m["total_return"]),
                "sharpe_ratio": float(eng_ma_m["sharpe_ratio"]),
                "max_drawdown": float(eng_ma_m["max_drawdown"]),
                "total_trades": int(eng_ma_m["total_trades"]),
            },
            "engine_run_backtest_B_SPY_PureML_LR": {
                "strategy": "PureMLStrategy",
                "model_type": "logistic_regression",
                "feature_set": "basic",
                "n_epochs": 3000,
                "entry_threshold": 0.45,
                "exit_threshold": 0.35,
                "smooth_window": 3,
                "total_return": float(eng_pure_m["total_return"]),
                "sharpe_ratio": float(eng_pure_m["sharpe_ratio"]),
                "max_drawdown": float(eng_pure_m["max_drawdown"]),
                "total_trades": int(eng_pure_m["total_trades"]),
            },
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Explicit manual capture of Legacy Baseline A.")
    parser.add_argument("--repo-root", type=Path, default=REPO_ROOT, help="Repository root containing source and datasets")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUTPUT_PATH, help="Destination JSON file")
    parser.add_argument("--write", action="store_true", help="Required flag to overwrite an existing baseline fixture")
    parser.add_argument(
        "--allow-modified-source",
        action="store_true",
        help="Explicitly allow capturing from modified production source (never labels output as frozen v3)",
    )
    args = parser.parse_args()

    repo_root = args.repo_root.resolve()
    if args.out.exists() and not args.write:
        print(
            f"ERROR: Refusing to overwrite existing baseline {args.out} without explicit --write flag.",
            file=sys.stderr,
        )
        return 2

    source_prov = inspect_source_provenance(repo_root)
    if not source_prov["matches_frozen_v3_production_source"] and not args.allow_modified_source:
        print(
            "ERROR: Refusing to capture Baseline A from source that does not match frozen v3 "
            f"({EXPECTED_FROZEN_V3_COMMIT}); modified={source_prov['modified_production_files']}, "
            f"dirty={source_prov['dirty_production_status']}, v3_present={source_prov['frozen_v3_commit_present']}. "
            "Pass --allow-modified-source to capture explicitly tagged modified_candidate evidence.",
            file=sys.stderr,
        )
        return 2

    os.environ.setdefault("MPLBACKEND", "Agg")
    snap = compute_baseline_snapshot(repo_root, source_provenance=source_prov)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(snap, indent=2) + "\n")
    lr4 = snap["strategy_and_model_baselines_legacy_spy_5y"]["oos_240d_LogisticRegression_4F_MLHybrid"]
    lr14 = snap["strategy_and_model_baselines_legacy_spy_5y"]["oos_240d_LogisticRegression_14F_MLHybrid"]
    print(f"Wrote Baseline A schema v{snap['schema_version']} -> {args.out}")
    print(f"  4F  CM={lr4['confusion_matrix']} AUC_raw={lr4['roc_auc_raw_proba']:.12f} AUC_smooth={lr4['roc_auc_smoothed_proba']:.12f}")
    print(f"  14F CM={lr14['confusion_matrix']} AUC_raw={lr14['roc_auc_raw_proba']:.12f} AUC_smooth={lr14['roc_auc_smoothed_proba']:.12f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
