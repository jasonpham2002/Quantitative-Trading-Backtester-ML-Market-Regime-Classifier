#!/usr/bin/env python3
"""Read-only verifier enforcing frozen Legacy Baseline A (`tests/fixtures/legacy_baselines.json`).

IMPORTANT:
  - NEVER modifies `tests/fixtures/legacy_baselines.json` or any dataset/database.
  - Compares live computations against frozen SHA-256 hashes, dataset identities,
    discovery precedence, 4F/14F ordered features, raw first/last rows, warmup NaN counts,
    target alignment & future-label tail, edge cases (flat price, zero volume, constant
    volatility), splits (80/20, 65/15/20, 4-way HPO purge=5, 4-fold WF-CV), strategies,
    LogisticRegression (incl. raw & smoothed ROC-AUC cross-checked against sklearn),
    MLHybrid, PureML, engine-level outputs, and legacy-vs-cached SPY differences.
"""

from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
import sys
from typing import Any

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_BASELINE_PATH = REPO_ROOT / "tests" / "fixtures" / "legacy_baselines.json"
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(REPO_ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "scripts"))

import capture_legacy_baseline as cap  # noqa: E402
from preprocessing_pipeline import Pipeline  # noqa: E402


def _close(a: float | None, b: float | None, atol: float) -> bool:
    if a is None and b is None:
        return True
    if a is None or b is None:
        return False
    return math.isclose(float(a), float(b), rel_tol=0.0, abs_tol=atol)


def verify_baseline(
    baseline_path: Path = DEFAULT_BASELINE_PATH,
    repo_root: Path = REPO_ROOT,
) -> dict[str, Any]:
    if not baseline_path.is_file():
        return {"passed": False, "checks": 0, "mismatches": [f"Missing baseline file: {baseline_path}"], "diffs": []}

    expected = json.loads(baseline_path.read_text())
    float_atol = float(expected["environment"]["reproducibility"]["float_atol"])
    metric_atol = float(expected["environment"]["reproducibility"]["metric_atol"])
    auc_atol = float(expected["environment"]["reproducibility"].get("roc_auc_cross_check_atol", 1e-12))

    actual = cap.compute_baseline_snapshot(repo_root)
    mismatches: list[str] = []
    diffs: list[dict[str, Any]] = []
    checks = 0

    def check_eq(name: str, act: Any, exp: Any) -> None:
        nonlocal checks
        checks += 1
        if act != exp:
            mismatches.append(f"{name}: actual={act!r} != expected={exp!r}")
            diffs.append({"check": name, "actual": act, "expected": exp})

    def check_float(name: str, act: float | None, exp: float | None, atol: float) -> None:
        nonlocal checks
        checks += 1
        if not _close(act, exp, atol):
            delta = None if (act is None or exp is None) else float(act) - float(exp)
            mismatches.append(f"{name}: actual={act!r} != expected={exp!r} (delta={delta}, atol={atol})")
            diffs.append({"check": name, "actual": act, "expected": exp, "delta": delta, "atol": atol})

    # 1. Dataset hashes, identities, boundaries, overlap diffs, discovery
    for key in ("LEGACY:SPY_5Y", "data/SPY.csv"):
        ed = expected["datasets"][key]
        ad = actual["datasets"][key]
        for field in ("bytes", "sha256", "rows", "columns", "first_date", "last_date", "index_tz", "duplicate_timestamps"):
            check_eq(f"datasets.{key}.{field}", ad[field], ed[field])

    ov_e = expected["datasets"]["spy_overlap_comparison"]
    ov_a = actual["datasets"]["spy_overlap_comparison"]
    for field in ("overlap_dates", "overlap_first", "overlap_last", "close_diff_count_nonzero", "volume_diff_count_nonzero"):
        check_eq(f"datasets.overlap.{field}", ov_a[field], ov_e[field])
    for field in ("close_abs_diff_min", "close_abs_diff_max", "close_abs_diff_mean", "ratio_first_date", "ratio_last_date"):
        check_float(f"datasets.overlap.{field}", ov_a[field], ov_e[field], float_atol)

    check_eq(
        "datasets.engine_discovery_without_data_spy_csv",
        actual["datasets"]["engine_discovery_without_data_spy_csv"],
        expected["datasets"]["engine_discovery_without_data_spy_csv"],
    )

    # 2. Features, ordering, raw first/last rows, target alignment, warmup NaNs, edge cases
    ta_e = expected["ml_features"]["target_alignment"]
    ta_a = actual["ml_features"]["target_alignment"]
    for field in (
        "horizon", "raw_rows", "trailing_nan_target_rows", "total_nan_target_rows",
        "non_null_target_rows", "first_clean_date", "first_clean_target",
        "last_clean_date", "last_clean_raw_index_pos", "last_5_raw_dates_have_nan_target",
        "basic_and_ext_target_identical",
    ):
        check_eq(f"ml.target_alignment.{field}", ta_a[field], ta_e[field])
    check_float("ml.target_alignment.first_clean_sma50", ta_a["first_clean_sma50"], ta_e["first_clean_sma50"], float_atol)
    check_float("ml.target_alignment.first_clean_close_plus_5", ta_a["first_clean_close_plus_5"], ta_e["first_clean_close_plus_5"], float_atol)

    for fs_key in ("basic_4f", "extended_14f"):
        fe = expected["ml_features"][fs_key]
        fa = actual["ml_features"][fs_key]
        for field in ("feature_count", "feature_names_ordered", "raw_rows", "clean_rows", "warmup_and_tail_dropped", "clean_first_date", "clean_last_date"):
            check_eq(f"ml.{fs_key}.{field}", fa[field], fe[field])
        check_float(f"ml.{fs_key}.target_positive_rate_clean", fa["target_positive_rate_clean"], fe["target_positive_rate_clean"], float_atol)
        for grp in ("first_3_clean_rows_raw", "last_3_clean_rows_raw"):
            for i, (ra, re_row) in enumerate(zip(fa[grp], fe[grp], strict=True)):
                check_eq(f"ml.{fs_key}.{grp}[{i}].date", ra["date"], re_row["date"])
                check_eq(f"ml.{fs_key}.{grp}[{i}].target", ra["target"], re_row["target"])
                for col in fe["feature_names_ordered"]:
                    check_float(f"ml.{fs_key}.{grp}[{i}].{col}", ra[col], re_row[col], float_atol)

    ee = expected["ml_features"]["edge_cases"]
    ea = actual["ml_features"]["edge_cases"]
    check_eq("ml.edge.flat_price_warmup_nan_counts", ea["flat_price_warmup_nan_counts"], ee["flat_price_warmup_nan_counts"])
    for k, v in ee["flat_price_last_row"].items():
        check_float(f"ml.edge.flat_price_last_row.{k}", ea["flat_price_last_row"][k], v, float_atol)
    check_float("ml.edge.zero_volume_last_row.volume_ratio", ea["zero_volume_last_row"]["volume_ratio"], ee["zero_volume_last_row"]["volume_ratio"], float_atol)

    # Constant positive geometric volatility check (constant daily return -> rolling std = 0 -> vol_regime = 0.0)
    idx_cv = pd.bdate_range("2024-01-02", periods=80)
    close_cv = 100.0 * (1.002 ** np.arange(80))
    df_cv = pd.DataFrame(
        {"Open": close_cv, "High": close_cv, "Low": close_cv, "Close": close_cv, "Volume": 1_000_000.0},
        index=idx_cv,
    )
    cv_feat = Pipeline(df_cv, feature_set="extended").generate_features()
    check_float("ml.edge.constant_return_vol_10d", float(cv_feat["vol_10d"].iloc[-1]), 0.0, 1e-12)
    check_float("ml.edge.constant_return_vol_20d", float(cv_feat["vol_20d"].iloc[-1]), 0.0, 1e-12)
    check_float("ml.edge.constant_return_vol_regime", float(cv_feat["vol_regime"].iloc[-1]), 0.0, 1e-12)

    # 3. Splits
    se = expected["splits_on_legacy_spy_5y"]
    sa = actual["splits_on_legacy_spy_5y"]
    for field in ("train_rows", "test_rows", "train_range", "test_range"):
        check_eq(f"splits.80_20.{field}", sa["80_20"][field], se["80_20"][field])
    check_float("splits.80_20.test_always_bullish_acc", sa["80_20"]["test_always_bullish_acc"], se["80_20"]["test_always_bullish_acc"], float_atol)
    check_eq("splits.65_15_20", sa["65_15_20"], se["65_15_20"])
    check_eq("splits.4way_hpo_purge5", sa["4way_hpo_purge5"], se["4way_hpo_purge5"])
    check_eq("splits.wf_cv_4fold_expanding_purge5", sa["wf_cv_4fold_expanding_purge5"], se["wf_cv_4fold_expanding_purge5"])

    # 4. Strategies, LR (with raw & smoothed ROC-AUC), MLHybrid, PureML, Engine
    be = expected["strategy_and_model_baselines_legacy_spy_5y"]
    ba = actual["strategy_and_model_baselines_legacy_spy_5y"]

    def check_bt(prefix: str, act_bt: dict[str, Any], exp_bt: dict[str, Any]) -> None:
        check_eq(f"{prefix}.total_trades", act_bt["total_trades"], exp_bt["total_trades"])
        check_eq(f"{prefix}.profit_factor_status", act_bt["profit_factor_status"], exp_bt["profit_factor_status"])
        for mf in ("total_return", "sharpe_ratio", "max_drawdown", "win_rate", "profit_factor", "buy_hold"):
            check_float(f"{prefix}.{mf}", act_bt[mf], exp_bt[mf], metric_atol)

    for bt_key in (
        "oos_240d_MACrossover_20_50",
        "oos_240d_RSIMeanReversion_14_30_70",
        "full_5y_MACrossover_20_50_SPY_5_years",
        "full_window_MACrossover_20_50_data_SPY_csv",
        "same_overlap_1254d_MACrossover_20_50_data_SPY_csv",
    ):
        check_bt(f"bt.{bt_key}", ba[bt_key], be[bt_key])

    for lr_key in ("oos_240d_LogisticRegression_4F_MLHybrid", "oos_240d_LogisticRegression_14F_MLHybrid"):
        ea_lr = ba[lr_key]
        ee_lr = be[lr_key]
        for field in ("feature_set", "split", "test_rows", "test_positive_count", "test_negative_count", "confusion_matrix", "logistic_regression_evaluate_returns_roc_auc"):
            check_eq(f"lr.{lr_key}.{field}", ea_lr[field], ee_lr[field])
        for mf in ("always_bullish_baseline", "accuracy", "precision", "recall", "f1_score", "final_train_cost"):
            check_float(f"lr.{lr_key}.{mf}", ea_lr[mf], ee_lr[mf], metric_atol)
        for af in ("roc_auc", "roc_auc_raw_proba", "roc_auc_raw_proba_repo_np", "roc_auc_smoothed_proba", "roc_auc_smoothed_proba_repo_np"):
            check_float(f"lr.{lr_key}.{af}", ea_lr[af], ee_lr[af], auc_atol)
        # Ensure raw and repo-numpy ROC-AUC agree tightly
        check_float(f"lr.{lr_key}.raw_np_vs_sklearn", ea_lr["roc_auc_raw_proba_repo_np"], ea_lr["roc_auc_raw_proba"], auc_atol)
        check_float(f"lr.{lr_key}.smooth_np_vs_sklearn", ea_lr["roc_auc_smoothed_proba_repo_np"], ea_lr["roc_auc_smoothed_proba"], auc_atol)
        check_bt(f"lr.{lr_key}.hybrid_backtest", ea_lr["hybrid_backtest"], ee_lr["hybrid_backtest"])

    for eng_key in ("engine_run_backtest_B_SPY_MACrossover", "engine_run_backtest_B_SPY_PureML_LR"):
        check_eq(f"engine.{eng_key}.total_trades", ba[eng_key]["total_trades"], be[eng_key]["total_trades"])
        for mf in ("total_return", "sharpe_ratio", "max_drawdown"):
            check_float(f"engine.{eng_key}.{mf}", ba[eng_key][mf], be[eng_key][mf], metric_atol)

    return {
        "passed": len(mismatches) == 0,
        "baseline_path": str(baseline_path),
        "python": actual["environment"]["python"],
        "dependencies": actual["environment"]["dependencies"],
        "checks": checks,
        "mismatch_count": len(mismatches),
        "mismatches": mismatches,
        "diffs": diffs,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Read-only verifier for Legacy Baseline A.")
    parser.add_argument("--baseline", type=Path, default=DEFAULT_BASELINE_PATH, help="Baseline JSON path")
    parser.add_argument("--json-out", type=Path, default=None, help="Optional JSON report output path")
    args = parser.parse_args()

    res = verify_baseline(args.baseline, REPO_ROOT)
    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(res, indent=2) + "\n")

    print(f"Legacy Baseline A Verification: {'PASS' if res['passed'] else 'FAIL'} ({res['checks']} checks, {res['mismatch_count']} mismatches)")
    for m in res["mismatches"][:30]:
        print(f"  ! {m}")
    return 0 if res["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
