#!/usr/bin/env python3
"""Captures frozen Phase 4 Baseline B (`AMEX:SPY`, `purged_v2`) offline from the frozen Phase 2 bars.

Refuses silent overwrite unless ``--write`` is explicitly passed.
NEVER mutates ``tests/fixtures/tv_daily_baseline_b.json`` or ``tests/fixtures/legacy_baselines.json``.
"""

from __future__ import annotations

import argparse
import datetime as dt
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
TESTS_DIR = REPO_ROOT / "tests"
for _p in (str(BACKTEST_DIR), str(ML_DIR), str(TESTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import engine  # noqa: E402
from LogisticRegression import LogisticRegression  # noqa: E402
from preprocessing_pipeline import FEATURE_SCHEMA_VERSION, Pipeline  # noqa: E402
from sklearn.metrics import roc_auc_score  # noqa: E402
from tv_stub_support import make_stub_cache  # noqa: E402

PHASE2_BASELINE_B_PATH = REPO_ROOT / "tests" / "fixtures" / "tv_daily_baseline_b.json"
DEFAULT_OUT_PATH = REPO_ROOT / "tests" / "fixtures" / "tv_phase4_baseline_b.json"


def load_frozen_phase2_spy_df() -> pd.DataFrame:
    """Reconstructs the exact immutable AMEX:SPY DataFrame from Phase 2 Baseline B fixture."""
    fix = json.loads(PHASE2_BASELINE_B_PATH.read_text(encoding="utf-8"))
    bars = fix["bars_utc"]
    idx = pd.to_datetime([int(b["timestamp"]) for b in bars], unit="s", utc=True).as_unit("ns")
    idx.name = "timestamp_utc"
    return pd.DataFrame(
        {
            "Open": [float(b["open"]) for b in bars],
            "High": [float(b["high"]) for b in bars],
            "Low": [float(b["low"]) for b in bars],
            "Close": [float(b["close"]) for b in bars],
            "Volume": [np.nan if b["volume"] is None else float(b["volume"]) for b in bars],
        },
        index=idx,
    )


def compute_phase4_baseline_b() -> dict[str, Any]:
    raw_df = load_frozen_phase2_spy_df()
    s_date = raw_df.index.min().strftime("%Y-%m-%d")
    e_date = raw_df.index.max().strftime("%Y-%m-%d")

    ml_results: dict[str, Any] = {}
    for fs in ("basic", "extended"):
        pipe = Pipeline(
            raw_df.copy(),
            ticker="AMEX:SPY",
            feature_set=fs,
            split_policy="purged_v2",
            lookback_mode="bar_native",
            prediction_horizon_bars=5,
        )
        pipe.generate_features()
        pipe.generate_target(horizon=5)
        pipe.clean_and_prepare()
        X_tr, X_te, y_tr, y_te = pipe.train_test_split_scale(train_ratio=0.8)
        clf = LogisticRegression(learning_rate=0.05, n_epochs=1000, class_weight="balanced")
        clf.fit(X_tr, y_tr)
        probs = clf.predict_proba(X_te).ravel()
        preds = clf.predict(X_te, threshold=0.22, smooth_window=3).ravel()
        ev = clf.evaluate(y_te, preds)
        ml_results[f"{fs}_purged_v2_80_20"] = {
            "feature_set": fs,
            "feature_count": len(pipe.feature_names),
            "feature_names": list(pipe.feature_names),
            "train_rows": int(len(X_tr)),
            "test_rows": int(len(X_te)),
            "purged_train_to_test": int(pipe.split_diagnostics["purged_train_to_test"]),
            "accuracy": float(ev["Accuracy"]),
            "baseline_accuracy": float(ev["Baseline (Always Bullish)"]),
            "roc_auc": float(roc_auc_score(y_te.ravel(), probs)),
        }

    # 4-way HPO purged_v2 (+15 excluded bars across 3 boundaries)
    pipe_hpo = Pipeline(
        raw_df.copy(),
        ticker="AMEX:SPY",
        feature_set="extended",
        split_policy="purged_v2",
        lookback_mode="bar_native",
        prediction_horizon_bars=5,
    )
    pipe_hpo.generate_features()
    pipe_hpo.generate_target(horizon=5)
    pipe_hpo.clean_and_prepare()
    X_tr, X_va, X_tu, X_te, *_ = pipe_hpo.train_val_tune_test_split_scale(
        train_ratio=0.55, val_ratio=0.12, tune_ratio=0.13
    )

    # Full quant non-equity fallback on AMEX:SPY via stubbed cache
    with tempfile.TemporaryDirectory(prefix="qb_p4_bb_") as td:
        cache = make_stub_cache(Path(td) / "tv_cache", {"AMEX:SPY": raw_df.copy()})
        fq_res = engine.run_backtest(
            {
                "dataset_id": "AMEX:SPY",
                "strategy": "MLHybridStrategy",
                "start_date": s_date,
                "end_date": e_date,
                "starting_capital": 100_000.0,
                "params": {
                    "model_type": "logistic_regression",
                    "feature_set": "full_quant",
                    "split_policy": "purged_v2",
                    "lookback_mode": "bar_native",
                    "prediction_horizon_bars": 5,
                    "non_equity_fallback": "macro",
                    "n_epochs": 1000,
                    "threshold": 0.22,
                    "smooth_window": 3,
                },
            },
            cache=cache,
        )
        m_diag = fq_res.ml_diagnostics or {}
        fallback_check = {
            "requested_feature_set": m_diag.get("requested_feature_set"),
            "effective_feature_set": m_diag.get("effective_feature_set"),
            "feature_fallback_reason": m_diag.get("feature_fallback_reason"),
            "feature_count": int(m_diag.get("feature_count", 0)),
            "split_policy": m_diag.get("split_policy"),
            "purged_train_to_test": int((m_diag.get("purge_summary") or {}).get("purged_train_to_test", 0)),
            "total_return": float(fq_res.metrics["total_return"]),
            "sharpe_ratio": float(fq_res.metrics["sharpe_ratio"]),
            "max_drawdown": float(fq_res.metrics["max_drawdown"]),
            "total_trades": int(fq_res.metrics["total_trades"]),
            "pit_disclosure_count": len(m_diag.get("pit_disclosures") or []),
        }

    return {
        "baseline_name": "Baseline B Phase 4 — AMEX:SPY purged_v2",
        "captured_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "source_fixture": "tests/fixtures/tv_daily_baseline_b.json",
        "split_policy": "purged_v2",
        "feature_schema_version": FEATURE_SCHEMA_VERSION,
        "lookback_mode": "bar_native",
        "prediction_horizon_bars": 5,
        "row_count": int(len(raw_df)),
        "start_date": s_date,
        "end_date": e_date,
        "ml_eval": ml_results,
        "hpo_4way_purged_v2": {
            "train_rows": int(len(X_tr)),
            "val_rows": int(len(X_va)),
            "tune_rows": int(len(X_tu)),
            "test_rows": int(len(X_te)),
            "purged_train_to_val": int(pipe_hpo.split_diagnostics["purged_train_to_val"]),
            "purged_val_to_tune": int(pipe_hpo.split_diagnostics["purged_val_to_tune"]),
            "purged_tune_to_test": int(pipe_hpo.split_diagnostics["purged_tune_to_test"]),
            "total_purged_rows": int(pipe_hpo.split_diagnostics["total_purged_rows"]),
        },
        "full_quant_non_equity_fallback": fallback_check,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Capture frozen Phase 4 Baseline B fixture offline.")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT_PATH)
    parser.add_argument("--write", action="store_true", help="Explicitly permit writing/overwriting the fixture.")
    args = parser.parse_args()

    if args.out.exists() and not args.write:
        print(f"ERROR: Refusing to overwrite {args.out} without --write.", file=sys.stderr)
        return 2
    if not args.write:
        print("ERROR: Pass --write to capture tests/fixtures/tv_phase4_baseline_b.json.", file=sys.stderr)
        return 2

    payload = compute_phase4_baseline_b()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {args.out} (total_purged={payload['hpo_4way_purged_v2']['total_purged_rows']}, fallback={payload['full_quant_non_equity_fallback']['effective_feature_set']})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
