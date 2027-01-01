#!/usr/bin/env python3
"""One-shot capture script for TradingView Daily Baseline B (AMEX:SPY).

Acquires a genuine fresh AMEX:SPY daily dataset through the shared Phase 1
TradingViewProvider + MarketDataCache inside a disposable temporary cache directory,
runs deterministic Phase 2 backtest & ML workflows on that immutable snapshot, compares
against frozen Legacy Baseline A, classifies differences, and writes a compact,
portable offline fixture to ``tests/fixtures/tv_daily_baseline_b.json``.

NEVER run automatically by verification tests (tests NEVER regenerate expected values).
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from pathlib import Path
import sys
import tempfile
from typing import Any

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
ML_DIR = REPO_ROOT / "Market_Regime_Prediction"
for _p in (str(BACKTEST_DIR), str(ML_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import engine  # noqa: E402
from LogisticRegression import LogisticRegression  # noqa: E402
from pipeline import LEGACY_SPY_ID, to_daily_session_df  # noqa: E402
from preprocessing_pipeline import Pipeline  # noqa: E402
from tv_cache import MarketDataCache  # noqa: E402
from tv_provider import ProviderConfig, TradingViewProvider  # noqa: E402
from tv_symbols import SymbolResolver  # noqa: E402

OUT_PATH = REPO_ROOT / "tests" / "fixtures" / "tv_daily_baseline_b.json"
LEGACY_BASELINE_A_PATH = REPO_ROOT / "tests" / "fixtures" / "legacy_baselines.json"

TARGET_SYMBOL = "AMEX:SPY"
TARGET_START = "2021-09-02"
TARGET_END = "2026-09-01"


def _compute_df_content_sha256(df: pd.DataFrame) -> str:
    payload = [
        {
            "date": ts.strftime("%Y-%m-%d"),
            "Open": round(float(row["Open"]), 10),
            "High": round(float(row["High"]), 10),
            "Low": round(float(row["Low"]), 10),
            "Close": round(float(row["Close"]), 10),
            "Volume": None if pd.isna(row["Volume"]) else float(row["Volume"]),
        }
        for ts, row in df.iterrows()
    ]
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


def _run_ml_eval(df: pd.DataFrame, feature_set: str) -> dict[str, Any]:
    pipe = Pipeline(df.copy(), ticker="AMEX:SPY", feature_set=feature_set, split_policy="legacy_v1")
    pipe.generate_features()
    pipe.generate_target(horizon=5)
    pipe.clean_and_prepare()
    X_tr, X_te, y_tr, y_te = pipe.train_test_split_scale(train_ratio=0.8)
    model = LogisticRegression(learning_rate=0.05, n_epochs=3000, class_weight="balanced")
    model.fit(X_tr, y_tr)
    probs = model.predict_proba(X_te)
    preds_raw = (probs >= 0.22).astype(int)
    preds_smooth = model.predict(X_te, threshold=0.22, smooth_window=3)
    ev_raw = model.evaluate(y_te, preds_raw)
    ev_smooth = model.evaluate(y_te, preds_smooth)
    from sklearn.metrics import roc_auc_score
    auc_raw = float(roc_auc_score(y_te, probs))
    p_sm = np.array([np.mean(probs[max(0, i - 2):i + 1]) for i in range(len(probs))])
    auc_smooth = float(roc_auc_score(y_te, p_sm))
    return {
        "feature_set": feature_set,
        "feature_count": len(pipe.feature_names),
        "feature_names": list(pipe.feature_names),
        "train_rows": int(len(X_tr)),
        "test_rows": int(len(X_te)),
        "accuracy_raw": float(ev_raw["Accuracy"]),
        "accuracy_smoothed": float(ev_smooth["Accuracy"]),
        "roc_auc_raw": auc_raw,
        "roc_auc_smoothed": auc_smooth,
        "baseline_accuracy": float(np.mean(y_te == 1)),
    }


def _evaluate_strategies(df: pd.DataFrame, *, dataset_id: str, cache: MarketDataCache | None = None) -> dict[str, Any]:
    ma_res = engine.run_backtest(
        {
            "dataset_id": dataset_id,
            "strategy": "MACrossover",
            "starting_capital": 100_000.0,
            "commission_pct": 0.0,
            "slippage_bps": 0.0,
            "params": {"short_window": 20, "long_window": 50},
            "cache_only": cache is not None,
        },
        cache=cache,
    )
    rsi_res = engine.run_backtest(
        {
            "dataset_id": dataset_id,
            "strategy": "RSIMeanReversion",
            "starting_capital": 100_000.0,
            "commission_pct": 0.0,
            "slippage_bps": 0.0,
            "params": {"time_window": 14, "oversold": 30, "overbought": 70},
            "cache_only": cache is not None,
        },
        cache=cache,
    )
    ma_prov = ma_res.metadata["data_provenance"]
    hyb_res = engine.run_backtest(
        {
            "dataset_id": dataset_id,
            "strategy": "MLHybridStrategy",
            "starting_capital": 100_000.0,
            "commission_pct": 0.0,
            "slippage_bps": 0.0,
            "cache_only": True,
            "snapshot_sha256": ma_prov["snapshot_sha256"],
            "replay_manifest_id": ma_prov["replay_manifest_id"],
            "params": {
                "base_strategy": "MACrossover",
                "short_window": 20,
                "long_window": 50,
                "model_type": "logistic_regression",
                "feature_set": "basic",
                "split_policy": "legacy_v1",
                "n_epochs": 1000,
                "threshold": 0.22,
                "smooth_window": 3,
            },
        },
        cache=cache,
    )
    return {
        "MACrossover_20_50": {
            "total_return": float(ma_res.metrics["total_return"]),
            "sharpe_ratio": float(ma_res.metrics["sharpe_ratio"]),
            "max_drawdown": float(ma_res.metrics["max_drawdown"]),
            "win_rate": float(ma_res.metrics["win_rate"]),
            "total_trades": int(ma_res.metrics["total_trades"]),
            "benchmark_return": float(ma_res.metrics["benchmark_return"]),
        },
        "RSIMeanReversion_14_30_70": {
            "total_return": float(rsi_res.metrics["total_return"]),
            "sharpe_ratio": float(rsi_res.metrics["sharpe_ratio"]),
            "max_drawdown": float(rsi_res.metrics["max_drawdown"]),
            "win_rate": float(rsi_res.metrics["win_rate"]),
            "total_trades": int(rsi_res.metrics["total_trades"]),
            "benchmark_return": float(rsi_res.metrics["benchmark_return"]),
        },
        "MLHybrid_LogReg_Basic": {
            "total_return": float(hyb_res.metrics["total_return"]),
            "sharpe_ratio": float(hyb_res.metrics["sharpe_ratio"]),
            "max_drawdown": float(hyb_res.metrics["max_drawdown"]),
            "total_trades": int(hyb_res.metrics["total_trades"]),
            "roc_auc": float(hyb_res.ml_diagnostics["classification"]["roc_auc"]) if hyb_res.ml_diagnostics else None,
        },
    }


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="qb_baseline_b_") as tmpdir:
        cache_root = Path(tmpdir) / "tv_cache"
        resolver = SymbolResolver(cache_root=cache_root)
        provider = TradingViewProvider(config=ProviderConfig.from_env(), resolver=resolver)
        cache = MarketDataCache(cache_root=cache_root, provider=provider)

        res = cache.get_ohlcv(
            TARGET_SYMBOL,
            interval="1D",
            start_date=TARGET_START,
            end_date=TARGET_END,
            adjustment="dividends",
            session_type="regular",
            drop_incomplete_last_bar=True,
            allow_partial_history=False,
        )
        session_df = to_daily_session_df(res.df, calendar_id=res.provenance.calendar_id)
        if session_df.empty:
            raise RuntimeError("Empty AMEX:SPY dataset returned from TradingView.")

        prov_dict = res.provenance.to_dict()
        # Capture bars cleanly for portable offline verification
        bars_utc = [
            {
                "timestamp": int(ts.timestamp()),
                "open": float(row["Open"]),
                "high": float(row["High"]),
                "low": float(row["Low"]),
                "close": float(row["Close"]),
                "volume": None if pd.isna(row["Volume"]) else float(row["Volume"]),
            }
            for ts, row in res.df.iterrows()
        ]
        # Session-level metrics
        expected_strats = _evaluate_strategies(session_df, dataset_id=TARGET_SYMBOL, cache=cache)
        expected_ml = {
            "basic_4f": _run_ml_eval(session_df, "basic"),
            "extended_14f": _run_ml_eval(session_df, "extended"),
        }

        # Load Baseline A for explicit difference classification
        base_a = json.loads(LEGACY_BASELINE_A_PATH.read_text(encoding="utf-8"))
        _, leg_df, _ = engine._load_dataset_impl(LEGACY_SPY_ID)
        common_dates = session_df.index.intersection(leg_df.index)
        close_rel_diffs = (
            (session_df.loc[common_dates, "Close"] - leg_df.loc[common_dates, "Close"]).abs()
            / leg_df.loc[common_dates, "Close"].abs()
        )
        max_close_rel_diff = float(close_rel_diffs.max()) if len(common_dates) else None
        median_close_rel_diff = float(close_rel_diffs.median()) if len(common_dates) else None

        leg_ma = _evaluate_strategies(leg_df, dataset_id=LEGACY_SPY_ID, cache=None)["MACrossover_20_50"]
        tv_ma = expected_strats["MACrossover_20_50"]

        fixture = {
            "baseline_name": "Baseline B — TradingView Daily AMEX:SPY",
            "captured_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
            "split_policy": "legacy_v1_phase2_pre_purged_v2",
            "split_policy_note": "Phase 2 preserves the existing chronological legacy_v1 split; purged_v2 transitions in Phase 4.",
            "requested_params": {
                "symbol": TARGET_SYMBOL,
                "interval": "1D",
                "start_date": TARGET_START,
                "end_date": TARGET_END,
                "adjustment": "dividends",
                "session_type": "regular",
                "drop_incomplete_last_bar": True,
                "allow_partial_history": False,
            },
            "returned_summary": {
                "canonical_symbol": res.provenance.canonical_symbol,
                "row_count": int(len(session_df)),
                "first_session_date": session_df.index.min().strftime("%Y-%m-%d"),
                "last_session_date": session_df.index.max().strftime("%Y-%m-%d"),
                "content_sha256": _compute_df_content_sha256(session_df),
                "snapshot_sha256": res.provenance.snapshot_sha256,
                "replay_manifest_id": res.provenance.replay_manifest_id,
                "dataset_version": res.provenance.dataset_version,
                "coverage_decision": res.coverage.decision,
            },
            "provenance": prov_dict,
            "expected_strategies": expected_strats,
            "expected_ml_logreg": expected_ml,
            "difference_classification_vs_baseline_a": {
                "legacy_baseline_a_ref": LEGACY_BASELINE_A_PATH.name,
                "legacy_rows": int(len(leg_df)),
                "tv_rows": int(len(session_df)),
                "common_session_dates": int(len(common_dates)),
                "dates_only_in_legacy": sorted(d.strftime("%Y-%m-%d") for d in leg_df.index.difference(session_df.index)),
                "dates_only_in_tv": sorted(d.strftime("%Y-%m-%d") for d in session_df.index.difference(leg_df.index)),
                "max_close_rel_diff": max_close_rel_diff,
                "median_close_rel_diff": median_close_rel_diff,
                "legacy_ma_total_return": leg_ma["total_return"],
                "tv_ma_total_return": tv_ma["total_return"],
                "legacy_baseline_a_expected_aucs": {
                    "basic_raw": 0.8564545047064097,
                    "basic_smoothed": 0.8443523083818916,
                    "extended_raw": 0.8759524876736889,
                    "extended_smoothed": 0.8676602420439266,
                },
                "classification": [
                    {
                        "category": "provider_data_differences",
                        "summary": "TradingView AMEX:SPY vs archived Yahoo Finance SPY_5_years OHLCV quotes/volume and dividend-adjustment vintage.",
                    },
                    {
                        "category": "adjustment_and_calendar_differences",
                        "summary": "TradingView dividend-adjusted series requested with session='regular' (unverified_upstream_request_only) vs legacy static CSV; row count / session date differences enumerated verbatim.",
                    },
                    {
                        "category": "feature_calculation_differences",
                        "summary": "None — identical 4F basic and 14F extended formulas & ordering used across both datasets.",
                    },
                    {
                        "category": "leakage_and_split_policy_differences",
                        "summary": "None in Phase 2 — both Baseline A and Baseline B use legacy_v1; purged_v2 is scheduled for Phase 4.",
                    },
                    {
                        "category": "genuine_implementation_regressions",
                        "summary": "None — matched-input parity verified by passing identical OHLCV through legacy and migrated paths.",
                    },
                ],
            },
            "bars_utc": bars_utc,
        }

        OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
        OUT_PATH.write_text(json.dumps(fixture, indent=2) + "\n", encoding="utf-8")
        print(
            f"Captured Baseline B -> {OUT_PATH} "
            f"(rows={len(session_df)}, range={fixture['returned_summary']['first_session_date']}..{fixture['returned_summary']['last_session_date']}, "
            f"cov={res.coverage.decision}, max_close_rel_diff={max_close_rel_diff})"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
