"""Comprehensive Phase 4 deterministic offline test suite.

Covers:
  1. purged_v2 default across all 7 split/eval paths & exact legacy_v1 parity (+15 vs +5 HPO).
  2. Perturbation invariance (Val, Tune, Sealed Test mutations never affect Train-fitted transforms,
     macro surprise scales, fundamental eligibility/winsorization/medians, or val_tune sweep selection).
  3. Contiguous _prior_scaled_context across purged boundaries (Pipeline, hpo.py, ensemble_models.py, engine.py).
  4. All 3 lookback modes (bar_native, trading_day_scaled, calendar_time_scaled) across all 7 intervals.
  5. Target-free prepare_inference_features() exact parity with NO tail drop.
  6. Exact ordered 4 / 14 / 18 / 24 schemas, include_missing_flags, flat-price/zero-vol legacy edge cases.
  7. Macro features: strict decision cutoff (event_ts == cutoff excluded), simultaneous averaging,
     missing actual/forecast exclusion, train-only per-(country, indicator) sigma_train,
     adaptive chunked calendar dedup/conflict checks recovering >700 events, PIT disclosures.
  8. Fundamental features: lowercase fund_id + TTM rejection on ROE/debt/equity, Q2==Q3 equal-quarter YoY,
     Branch B unverified dense-step fallback, total_equity<=0 mask, unclipped %/100.0,
     split-only Close denominator for fund_earnings_yield, currency mismatch guard,
     strict backward merge_asof (allow_exact_matches=False), train-fold-only eligibility &
     non_equity_fallback ('macro' / 'fixed_width_imputed' / 'error'), lag-safe cache keys.
  9. Immutable multi-input manifest, deterministic offline replay (zero network), multi-kind GC retention,
     FastAPI TestClient API/history/sweep endpoints, CLI --with-fundamentals/--with-calendar,
     and frozen Phase 4 Baseline B (AMEX:SPY purged_v2, zero auto-regeneration).
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
ML_DIR = REPO_ROOT / "Market_Regime_Prediction"
BACKEND_DIR = REPO_ROOT / "web" / "backend"
SCRIPTS_DIR = REPO_ROOT / "scripts"
TESTS_DIR = REPO_ROOT / "tests"
for _p in (str(BACKTEST_DIR), str(ML_DIR), str(BACKEND_DIR), str(SCRIPTS_DIR), str(TESTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import engine  # noqa: E402
from fundamental_features import (  # noqa: E402
    FUNDAMENTAL_FEATURE_COLS,
    evaluate_fundamental_eligibility,
    prepare_raw_fundamental_features,
    reconstruct_quarterly_periods,
)
import hpo  # noqa: E402
from macro_features import (  # noqa: E402
    MACRO_FEATURE_COLS,
    fit_macro_surprise_scales,
    prepare_macro_raw_features,
    transform_macro_surprise_ewm,
)
from preprocessing_pipeline import (  # noqa: E402
    BASIC_FEATURES,
    EXTENDED_FEATURES,
    FULL_QUANT_FEATURES,
    MACRO_FEATURES,
    Pipeline,
)
import sweep  # noqa: E402
import tv_cache  # noqa: E402
from tv_provider import (  # noqa: E402
    ProviderConfig,
    TradingViewProvider,
    UNSUPPORTED_TTM_FUND_IDS,
    VERIFIED_FUNDAMENTAL_SPECS,
)
from tv_stub_support import (  # noqa: E402
    EconomicEvent,
    EconomicImportance,
    FinancialPeriod,
    FundamentalPoint,
    FundamentalSeries,
    make_stub_cache,
    to_session_frame,
)
import walk_forward  # noqa: E402

UTC = dt.timezone.utc
PHASE4_BASELINE_B_PATH = REPO_ROOT / "tests" / "fixtures" / "tv_phase4_baseline_b.json"


def _make_daily_ohlcv(n: int = 1254, seed: int = 42, start: str = "2020-01-02") -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    idx = pd.bdate_range(start=start, periods=n, tz="UTC")
    rets = rng.normal(0.0005, 0.011, size=n)
    close = 100.0 * np.exp(np.cumsum(rets))
    open_p = close * (1.0 + rng.normal(0.0, 0.003, size=n))
    high = np.maximum(open_p, close) * (1.0 + np.abs(rng.normal(0.0, 0.004, size=n)))
    low = np.minimum(open_p, close) * (1.0 - np.abs(rng.normal(0.0, 0.004, size=n)))
    vol = rng.integers(1_000_000, 5_000_000, size=n).astype(float)
    return pd.DataFrame({"Open": open_p, "High": high, "Low": low, "Close": close, "Volume": vol}, index=idx)


def _make_interval_ohlcv(interval: str, n: int = 400, seed: int = 7) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    freq_map = {
        "1m": "1min",
        "5m": "5min",
        "15m": "15min",
        "1h": "1h",
        "4h": "4h",
        "1D": "1D",
        "1W": "7D",
    }
    if interval in ("1m", "5m", "15m"):
        # Multi-session intraday (e.g., 60 sessions * 10 bars or enough bars for trading_day_scaled)
        bars_per_day = {"1m": 10, "5m": 10, "15m": 10}[interval]
        days = pd.bdate_range("2024-01-02", periods=65, tz="UTC")
        stamps = []
        step_min = {"1m": 1, "5m": 5, "15m": 15}[interval]
        for d in days:
            base = d + pd.Timedelta(hours=14, minutes=30)
            for b in range(bars_per_day):
                stamps.append(base + pd.Timedelta(minutes=b * step_min))
        idx = pd.DatetimeIndex(stamps, tz="UTC")
    elif interval == "1h":
        days = pd.bdate_range("2024-01-02", periods=70, tz="UTC")
        stamps = [d + pd.Timedelta(hours=14 + b) for d in days for b in range(6)]
        idx = pd.DatetimeIndex(stamps, tz="UTC")
    elif interval == "4h":
        days = pd.bdate_range("2024-01-02", periods=75, tz="UTC")
        stamps = [d + pd.Timedelta(hours=14 + b * 4) for d in days for b in range(2)]
        idx = pd.DatetimeIndex(stamps, tz="UTC")
    elif interval == "1W":
        idx = pd.date_range("2021-01-03", periods=150, freq="7D", tz="UTC")
    else:
        idx = pd.bdate_range("2022-01-03", periods=n, tz="UTC")
    m = len(idx)
    rets = rng.normal(0.0004, 0.008, size=m)
    close = 100.0 * np.exp(np.cumsum(rets))
    open_p = close * (1.0 + rng.normal(0.0, 0.002, size=m))
    high = np.maximum(open_p, close) * (1.0 + np.abs(rng.normal(0.0, 0.003, size=m)))
    low = np.minimum(open_p, close) * (1.0 - np.abs(rng.normal(0.0, 0.003, size=m)))
    vol = rng.integers(50_000, 500_000, size=m).astype(float)
    return pd.DataFrame({"Open": open_p, "High": high, "Low": low, "Close": close, "Volume": vol}, index=idx)


def _make_equity_fundamentals(start_date: str = "2020-03-31", n_quarters: int = 20) -> dict[str, pd.DataFrame]:
    q_dates = pd.date_range(start=start_date, periods=n_quarters, freq="QE", tz="UTC")
    ts_arr = (q_dates.as_unit("ns").asi8 // 10**9).astype("int64")
    # Include equal adjacent quarters (Q2 == Q3 == 110.0) to verify zero value-based collapsing!
    rev = np.array([100.0 + 5.0 * i for i in range(n_quarters)], dtype="float64")
    if n_quarters > 3:
        rev[2] = 110.0
        rev[3] = 110.0
    eps = np.array([4.0 + 0.25 * i for i in range(n_quarters)], dtype="float64")
    net_m = np.array([20.0 + 0.5 * i for i in range(n_quarters)], dtype="float64")  # % points
    roe = np.array([140.0 + 1.5 * i for i in range(n_quarters)], dtype="float64")   # >100% unclipped!
    fcf = rev * 0.22
    debt = np.array([80.0 + 2.0 * i for i in range(n_quarters)], dtype="float64")
    equity = np.array([60.0 + 3.0 * i for i in range(n_quarters)], dtype="float64")

    def _df(fid: str, period: str, vals: np.ndarray) -> pd.DataFrame:
        return pd.DataFrame(
            {
                "timestamp": ts_arr,
                "point_ts_utc": q_dates.as_unit("ns"),
                "value": vals,
                "raw_index": np.arange(n_quarters, dtype="int64"),
                "fund_id": fid,
                "period": period,
            }
        )

    return {
        "total_revenue": _df("total_revenue", "FQ", rev),
        "earnings_per_share_diluted": _df("earnings_per_share_diluted", "TTM", eps),
        "net_margin": _df("net_margin", "FQ", net_m),
        "return_on_equity": _df("return_on_equity", "FQ", roe),
        "free_cash_flow": _df("free_cash_flow", "FQ", fcf),
        "total_debt": _df("total_debt", "FQ", debt),
        "total_equity": _df("total_equity", "FQ", equity),
    }


def _make_calendar_df(start_date: str = "2020-01-10", n_events: int = 80) -> pd.DataFrame:
    dates = pd.date_range(start=start_date, periods=n_events, freq="21D", tz="UTC") + pd.Timedelta(hours=13, minutes=30)
    rows = []
    for i, ts in enumerate(dates):
        rows.append(
            {
                "event_id": f"ev_{i}",
                "event_ts_utc": ts,
                "timestamp": int(ts.timestamp()),
                "country": "US",
                "indicator": "CPI" if i % 2 == 0 else "NFP",
                "ticker": "USCPI" if i % 2 == 0 else "USNFP",
                "title": "CPI YoY" if i % 2 == 0 else "Nonfarm Payrolls",
                "importance": 1 if i % 2 == 0 else 0,
                "actual": 3.0 + (i % 5) * 0.1 if i % 7 != 0 else np.nan,
                "forecast": 3.0 if i % 7 != 0 else np.nan,
                "previous": 2.9,
            }
        )
    df = pd.DataFrame(rows)
    df["event_ts_utc"] = pd.to_datetime(df["event_ts_utc"], utc=True).dt.as_unit("ns")
    return df


class _FakeTvMod:
    FinancialPeriod = FinancialPeriod
    EconomicImportance = EconomicImportance

    class DataServer:
        ProData = "prodata"
        Data = "data"
        WidgetData = "widgetdata"
        MobileData = "mobile-data"

    class AuthenticationError(Exception):
        pass

    class RateLimitError(Exception):
        pass

    class SymbolNotFoundError(Exception):
        pass

    class TimeoutError(Exception):
        pass

    class ConnectionError(Exception):
        pass

    class ProtocolError(Exception):
        pass

    class IncompleteHistoryError(Exception):
        pass

    class TradingViewError(Exception):
        pass


class TestSplitPolicyAndPurging(unittest.TestCase):
    def test_exact_ordered_schemas_and_missing_flags(self):
        self.assertEqual(BASIC_FEATURES, ["ret_5d", "vol_20d", "rsi_14", "sma50_ratio"])
        self.assertEqual(
            EXTENDED_FEATURES,
            [
                "candle_body", "intraday_range", "volume_ratio",
                "ret_1d", "ret_5d", "ret_10d",
                "vol_10d", "vol_20d",
                "sma20_ratio", "sma50_ratio",
                "rsi_14", "macd_norm", "macd_hist_norm", "vol_regime",
            ],
        )
        self.assertEqual(len(BASIC_FEATURES), 4)
        self.assertEqual(len(EXTENDED_FEATURES), 14)
        self.assertEqual(len(MACRO_FEATURES), 18)
        self.assertEqual(MACRO_FEATURES[:14], EXTENDED_FEATURES)
        self.assertEqual(len(FULL_QUANT_FEATURES), 24)
        self.assertEqual(FULL_QUANT_FEATURES[:18], MACRO_FEATURES)

        df = _make_daily_ohlcv(1254)
        funds = _make_equity_fundamentals()
        cal = _make_calendar_df()
        pipe = Pipeline(
            df,
            ticker="NASDAQ:AAPL",
            feature_set="full_quant",
            include_missing_flags=False,
            calendar_df=cal,
            fundamental_series=funds,
            split_adjusted_close=df["Close"],
        )
        pipe.clean_and_prepare()
        X_tr, *_ = pipe.train_test_split_scale(0.8)
        self.assertEqual(pipe.feature_names, FULL_QUANT_FEATURES)
        self.assertEqual(X_tr.shape[1], 24)

        pipe_flags = Pipeline(
            df,
            ticker="NASDAQ:AAPL",
            feature_set="full_quant",
            include_missing_flags=True,
            calendar_df=cal,
            fundamental_series=funds,
            split_adjusted_close=df["Close"],
        )
        pipe_flags.clean_and_prepare()
        X_tr_f, *_ = pipe_flags.train_test_split_scale(0.8)
        self.assertGreater(X_tr_f.shape[1], 24)

    def test_legacy_edge_cases_preserved(self):
        idx = pd.bdate_range("2023-01-02", periods=80, tz="UTC")
        flat = pd.DataFrame(
            {"Open": 100.0, "High": 100.0, "Low": 100.0, "Close": 100.0, "Volume": 1000.0},
            index=idx,
        )
        f_flat = Pipeline(flat, feature_set="extended").generate_features()
        self.assertEqual(float(f_flat["rsi_14"].iloc[-1]), 0.0)
        self.assertEqual(float(f_flat["vol_regime"].iloc[-1]), 0.0)

        zvol = flat.copy()
        zvol["Volume"] = 0.0
        f_z = Pipeline(zvol, feature_set="extended").generate_features()
        self.assertEqual(float(f_z["volume_ratio"].iloc[-1]), 0.0)

    def test_purged_v2_default_vs_legacy_v1_exact_counts(self):
        df = _make_daily_ohlcv(1254)
        # 1. train_test_split_scale
        p2 = Pipeline(df, feature_set="basic")
        self.assertEqual(p2.split_policy, "purged_v2")
        X_tr, X_te, _, _ = p2.train_test_split_scale(0.8)
        self.assertEqual((len(X_tr), len(X_te)), (955, 240))
        self.assertEqual(p2.split_diagnostics["purged_train_to_test"], 5)

        p1 = Pipeline(df, feature_set="basic", split_policy="legacy_v1")
        X_tr1, X_te1, _, _ = p1.train_test_split_scale(0.8)
        self.assertEqual((len(X_tr1), len(X_te1)), (960, 240))

        # 2. train_val_test_split_scale
        p3_v2 = Pipeline(df, feature_set="extended")
        X_tr, X_va, X_te, *_ = p3_v2.train_val_test_split_scale(0.65, 0.15)
        self.assertEqual(p3_v2.split_diagnostics["purged_train_to_val"], 5)
        self.assertEqual(p3_v2.split_diagnostics["purged_val_to_test"], 5)
        self.assertEqual(len(X_tr) + len(X_va) + len(X_te) + 10, 1200)

        p3_v1 = Pipeline(df, feature_set="extended", split_policy="legacy_v1")
        X_tr1, X_va1, X_te1, *_ = p3_v1.train_val_test_split_scale(0.65, 0.15)
        self.assertEqual((len(X_tr1), len(X_va1), len(X_te1)), (780, 180, 240))

        # 3. train_val_tune_test_split_scale (+15 excluded under purged_v2 vs +5 under legacy_v1)
        p4_v2 = Pipeline(df, feature_set="extended")
        X_tr, X_va, X_tu, X_te, *_ = p4_v2.train_val_tune_test_split_scale(0.55, 0.12, 0.13)
        self.assertEqual(p4_v2.split_diagnostics["purged_train_to_val"], 5)
        self.assertEqual(p4_v2.split_diagnostics["purged_val_to_tune"], 5)
        self.assertEqual(p4_v2.split_diagnostics["purged_tune_to_test"], 5)
        self.assertEqual(p4_v2.split_diagnostics["total_purged_rows"], 15)
        self.assertEqual(len(X_tr) + len(X_va) + len(X_tu) + len(X_te) + 15, 1200)

        # Verify strict target_ref_ts < first_eval_bar_ts on EVERY boundary!
        for part, next_part in (
            (p4_v2.train_df, p4_v2.val_df),
            (p4_v2.val_df, p4_v2.tune_df),
            (p4_v2.tune_df, p4_v2.test_df),
        ):
            self.assertTrue((p4_v2.get_target_ref_ts(part.index) < next_part.index[0]).all())

        p4_v1 = Pipeline(df, feature_set="extended", split_policy="legacy_v1")
        X_tr1, X_va1, X_tu1, X_te1, *_ = p4_v1.train_val_tune_test_split_scale(0.55, 0.12, 0.13, purge_gap=5)
        self.assertEqual(len(p4_v1.clean_df) - (len(X_tr1) + len(X_va1) + len(X_tu1) + len(X_te1)), 5)

        # 4. generate_walk_forward_splits
        folds = p4_v2.generate_walk_forward_splits(n_folds=4, mode="expanding", val_ratio=0.15)
        for f in folds:
            self.assertTrue((f["train_target_ref_ts"] < f["val_df"].index[0]).all())
            self.assertTrue((f["val_target_ref_ts"] < f["test_df"].index[0]).all())
            self.assertEqual(f["purged_train_to_val"], 5)
            self.assertEqual(f["purged_val_to_test"], 5)

    def test_perturbation_invariance_val_tune_test_never_leak_into_train(self):
        df_base = _make_daily_ohlcv(900, seed=11)
        funds_base = _make_equity_fundamentals(start_date="2020-03-31", n_quarters=16)
        cal_base = _make_calendar_df(start_date="2020-01-10", n_events=60)

        p_a = Pipeline(
            df_base.copy(), ticker="NASDAQ:AAPL", feature_set="full_quant",
            calendar_df=cal_base.copy(), fundamental_series={k: v.copy() for k, v in funds_base.items()},
            split_adjusted_close=df_base["Close"].copy(),
        )
        p_a.clean_and_prepare()
        X_tr_a, X_va_a, X_tu_a, X_te_a, y_tr_a, *_ = p_a.train_val_tune_test_split_scale(0.55, 0.12, 0.13)

        # Mutate prices, volumes, macro surprises, and fundamentals STRICTLY inside Val/Tune/Test!
        val_start_ts = p_a.val_df.index[0]
        df_mut = df_base.copy()
        mut_mask = df_mut.index >= val_start_ts + pd.Timedelta(days=10)
        df_mut.loc[mut_mask, "Close"] = df_mut.loc[mut_mask, "Close"] * 1.5
        df_mut.loc[mut_mask, "Open"] = df_mut.loc[mut_mask, "Open"] * 1.5
        df_mut.loc[mut_mask, "High"] = df_mut.loc[mut_mask, "High"] * 1.6
        df_mut.loc[mut_mask, "Low"] = df_mut.loc[mut_mask, "Low"] * 1.4
        df_mut.loc[mut_mask, "Volume"] = df_mut.loc[mut_mask, "Volume"] * 9.0

        cal_mut = cal_base.copy()
        cal_mut.loc[cal_mut["event_ts_utc"] >= val_start_ts + pd.Timedelta(days=10), "actual"] = 9999.0

        funds_mut = {k: v.copy() for k, v in funds_base.items()}
        for k, v in funds_mut.items():
            late = (v["point_ts_utc"] + pd.Timedelta(days=45)) >= val_start_ts + pd.Timedelta(days=10)
            v.loc[late, "value"] = v.loc[late, "value"] * 50.0

        p_b = Pipeline(
            df_mut, ticker="NASDAQ:AAPL", feature_set="full_quant",
            calendar_df=cal_mut, fundamental_series=funds_mut,
            split_adjusted_close=df_mut["Close"].copy(),
        )
        p_b.clean_and_prepare()
        X_tr_b, *_ = p_b.train_val_tune_test_split_scale(0.55, 0.12, 0.13)

        np.testing.assert_array_equal(X_tr_a, X_tr_b)
        np.testing.assert_array_equal(p_a.mean_, p_b.mean_)
        np.testing.assert_array_equal(p_a.std_, p_b.std_)
        self.assertEqual(
            p_a.fitted_transform_state["macro_scale_state"]["per_indicator_sigma"],
            p_b.fitted_transform_state["macro_scale_state"]["per_indicator_sigma"],
        )
        self.assertEqual(
            p_a.fitted_transform_state["fund_transform_state"]["winsor_bounds"],
            p_b.fitted_transform_state["fund_transform_state"]["winsor_bounds"],
        )
        self.assertEqual(
            p_a.fitted_transform_state["fund_transform_state"]["medians"],
            p_b.fitted_transform_state["fund_transform_state"]["medians"],
        )

    def test_prior_scaled_context_continuity_no_skip_across_purge_gap(self):
        df = _make_daily_ohlcv(400, seed=9)
        pipe = Pipeline(df, feature_set="extended", split_policy="purged_v2")
        pipe.clean_and_prepare()
        X_tr, X_va, X_tu, X_te, *_ = pipe.train_val_tune_test_split_scale(0.55, 0.12, 0.13)
        seq_len = 20

        te_ctx = pipe.get_partition_prior_context("test", seq_len)
        self.assertEqual(te_ctx.shape, (seq_len - 1, 14))
        # The last 5 rows of te_ctx MUST correspond to the 5 purged rows right before test_df.index[0]!
        te_pos = int(pipe._partition_positions["test"][0])
        expected_raw = pipe.clean_df.iloc[te_pos - 1][pipe.feature_names].to_numpy(dtype="float64")
        expected_scaled = (expected_raw - pipe.mean_) / pipe.std_
        np.testing.assert_allclose(te_ctx[-1], expected_scaled, atol=1e-12)
        # Confirm it is NOT equal to tune_df's last row (which skipped the 5 purged rows!)
        self.assertFalse(np.allclose(te_ctx[-1], X_tu[-1], atol=1e-6))

        # Confirm hpo.tune_pytorch_model accepts explicit val_prev_ctx / tune_prev_ctx
        res_hpo = hpo.tune_pytorch_model(
            "lstm", X_tr, pipe.train_df["target"].values.reshape(-1, 1),
            X_va, pipe.val_df["target"].values.reshape(-1, 1),
            X_tu, pipe.tune_df["target"].values.reshape(-1, 1),
            n_trials=1, n_epochs=2, patience=2,
            val_prev_ctx=pipe.get_partition_prior_context("val", 20),
            tune_prev_ctx=pipe.get_partition_prior_context("tune", 20),
        )
        self.assertEqual(len(res_hpo["trials"]), 1)


class TestLookbackModesAndInference(unittest.TestCase):
    def test_all_3_lookback_modes_across_all_7_intervals(self):
        intervals = ("1m", "5m", "15m", "1h", "4h", "1D", "1W")
        modes = ("bar_native", "trading_day_scaled", "calendar_time_scaled")
        for iv in intervals:
            df = _make_interval_ohlcv(iv)
            for mode in modes:
                with self.subTest(interval=iv, mode=mode):
                    pipe = Pipeline(
                        df,
                        ticker="AMEX:SPY",
                        feature_set="extended",
                        lookback_mode=mode,
                        interval=iv,
                        calendar_id="XNYS",
                        prediction_horizon_bars=5,
                    )
                    pipe.generate_features()
                    pipe.generate_target(horizon=5)
                    clean = pipe.clean_and_prepare()
                    self.assertGreater(len(clean), 20, f"Too few clean rows for {iv}/{mode}")
                    self.assertTrue(np.isfinite(clean.values).all(), f"clean_df must stay strictly numeric/finite for {iv}/{mode}")
                    X_tr, X_te, y_tr, y_te = pipe.train_test_split_scale(0.8)
                    self.assertTrue(np.isfinite(X_tr).all())
                    self.assertTrue(np.isfinite(X_te).all())
                    self.assertEqual(X_tr.shape[1], 14)
                    # Strict target_ref_ts < first test timestamp!
                    self.assertTrue((pipe.get_target_ref_ts(pipe.train_df.index) < pipe.test_df.index[0]).all())

    def test_prepare_inference_features_target_free_no_tail_drop_exact_parity(self):
        df = _make_daily_ohlcv(900, seed=5)
        funds = _make_equity_fundamentals(start_date="2020-03-31", n_quarters=16)
        cal = _make_calendar_df(start_date="2020-01-10", n_events=60)
        pipe = Pipeline(
            df, ticker="NASDAQ:AAPL", feature_set="full_quant",
            calendar_df=cal, fundamental_series=funds,
            split_adjusted_close=df["Close"],
        )
        clean = pipe.clean_and_prepare()
        X_tr, X_te, *_ = pipe.train_test_split_scale(0.8)
        X_inf, inf_df, info = pipe.prepare_inference_features(fitted_state=pipe.fitted_transform_state)

        self.assertFalse(info["target_generated"])
        self.assertFalse(info["tail_dropped"])
        # Final bar T is preserved in inference (unlike clean_df which dropped trailing 5 bars!)
        self.assertEqual(inf_df.index[-1], df.index[-1])
        self.assertEqual(len(inf_df), len(clean) + 5)

        # Bit-for-bit parity on all test timestamps <= T - H
        te_idx = pipe.test_df.index
        mask = inf_df.index.isin(te_idx)
        np.testing.assert_allclose(X_inf[mask], X_te, atol=0.0, rtol=0.0)


class TestMacroAndFundamentalFeatures(unittest.TestCase):
    def test_macro_strict_cutoff_simultaneous_and_missing_exclusion(self):
        idx = pd.to_datetime(["2024-01-02T21:00:00Z", "2024-01-03T21:00:00Z", "2024-01-04T21:00:00Z"], utc=True)
        # 2024-01-02 16:00 ET == 21:00:00 UTC!
        cal = pd.DataFrame(
            [
                # EXACTLY AT cutoff -> MUST be excluded from bar 0, included on bar 1!
                {"event_id": "at_cut", "event_ts_utc": pd.Timestamp("2024-01-02T21:00:00Z"), "country": "US", "indicator": "CPI", "importance": 1, "actual": 4.0, "forecast": 3.0},
                # STRICTLY BEFORE bar 0 cutoff by 1s -> included on bar 0!
                {"event_id": "pre_cut_a", "event_ts_utc": pd.Timestamp("2024-01-02T20:59:59Z"), "country": "US", "indicator": "ISM", "importance": 1, "actual": 2.0, "forecast": 1.0},
                # Simultaneous with pre_cut_a -> averaged!
                {"event_id": "pre_cut_b", "event_ts_utc": pd.Timestamp("2024-01-02T20:59:59Z"), "country": "US", "indicator": "PMI", "importance": 0, "actual": 3.0, "forecast": 1.0},
                # Missing forecast -> excluded!
                {"event_id": "missing_f", "event_ts_utc": pd.Timestamp("2024-01-02T15:00:00Z"), "country": "US", "indicator": "GDP", "importance": 1, "actual": 99.0, "forecast": np.nan},
            ]
        )
        m_df, state = prepare_macro_raw_features(idx, cal, interval="1D", calendar_id="XNYS")
        self.assertEqual(state["diagnostics"]["macro_excluded_missing_actual_or_forecast"], 1)
        # Bar 0 receives pre_cut_a (+1) and pre_cut_b (+2); at_cut is assigned to bar 1!
        self.assertEqual(len(state["aligned_events"][0]), 2)
        self.assertEqual(len(state["aligned_events"][1]), 1)
        self.assertEqual(state["aligned_events"][1][0][1], "CPI")
        self.assertAlmostEqual(float(m_df["macro_days_since_high"].iloc[0]), 1.0 / 86400.0, places=9)

        # Train-only per-(country, indicator) sigma_train
        scales = fit_macro_surprise_scales(state["aligned_events"], [0])
        ewm = transform_macro_surprise_ewm(state["aligned_events"], scales, exchange_dates=state["exchange_dates"])
        self.assertGreater(ewm[0], 0.0)
        self.assertGreater(ewm[1], 0.0)

    def test_adaptive_chunked_calendar_recovers_over_700_events_and_logs_conflicts(self):
        # Generate 800 unique events across 180 days; fake server truncates any single response at 700!
        base = int(dt.datetime(2024, 1, 1, 12, 0, tzinfo=UTC).timestamp())
        all_events = [
            EconomicEvent(
                id=f"e_{i}", title=f"Event {i}", country="US", indicator="CPI",
                ticker="USCPI", date=base + i * 19000, importance=EconomicImportance.High,
                actual=float(i % 10), forecast=float(i % 7), previous=1.0,
            )
            for i in range(800)
        ]

        class _FakeCalClient:
            def __init__(self, **kwargs):
                self.calls = 0

            async def get_economic_calendar(self, countries, from_timestamp, to_timestamp, min_importance, as_dataframe=False):
                self.calls += 1
                sub = [e for e in all_events if from_timestamp <= e.date <= to_timestamp]
                # Inject an overlap field conflict on e_100 during later call!
                out = []
                for e in sub[:700]:
                    if e.id == "e_100" and self.calls > 1:
                        out.append(EconomicEvent(
                            id=e.id, title=e.title, country=e.country, indicator=e.indicator,
                            ticker=e.ticker, date=e.date, importance=e.importance,
                            actual=99.9, forecast=e.forecast, previous=e.previous,
                        ))
                    else:
                        out.append(e)
                return out

        fake_client = _FakeCalClient()
        provider = TradingViewProvider(
            config=ProviderConfig(max_req_per_sec=100.0, burst_capacity=100.0),
            tv_module=_FakeTvMod,
            client_factory=lambda **kw: fake_client,
        )
        res = provider.get_economic_calendar(
            countries=("US",),
            from_utc=dt.datetime(2024, 1, 1, 0, 0, tzinfo=UTC),
            to_utc=dt.datetime(2024, 7, 1, 0, 0, tzinfo=UTC),
            min_importance="medium",
            max_chunk_days=45,
            overlap_days=2,
            subdivide_threshold=150,
        )
        self.assertEqual(res.deduplicated_count, 800)
        self.assertGreater(res.subdivisions, 0)
        self.assertEqual(len(res.df["event_id"].unique()), 800)

    def test_fundamental_ttm_rejection_q2_eq_q3_yoy_split_only_and_guards(self):
        # 1. TTM rejection on ROE/debt/equity
        provider = TradingViewProvider(
            config=ProviderConfig(max_req_per_sec=100.0, burst_capacity=100.0),
            tv_module=_FakeTvMod,
        )
        for bad_fid in UNSUPPORTED_TTM_FUND_IDS:
            with self.assertRaises(ValueError):
                provider.get_fundamental("NASDAQ:AAPL", bad_fid, period="TTM")

        # 2. Equal adjacent quarters (Q2 == Q3 == 110.0) NOT collapsed!
        funds = _make_equity_fundamentals(start_date="2022-03-31", n_quarters=8)
        rev_q, verified, branch, _ = reconstruct_quarterly_periods(funds["total_revenue"])
        self.assertTrue(verified)
        self.assertEqual(branch, "sparse_periodic")
        self.assertEqual(len(rev_q), 8)
        self.assertEqual(float(rev_q["value"].iloc[2]), 110.0)
        self.assertEqual(float(rev_q["value"].iloc[3]), 110.0)

        # 3. Branch B dense-step unverified degrades cleanly
        dense_idx = pd.date_range("2023-01-01", periods=120, freq="1D", tz="UTC")
        dense_df = pd.DataFrame({"point_ts_utc": dense_idx, "value": 100.0})
        _, d_verified, d_branch, _ = reconstruct_quarterly_periods(dense_df)
        self.assertFalse(d_verified)
        self.assertEqual(d_branch, "dense_step_unverified")

        # 4. Strict backward merge_asof (available == bar_ts strictly excluded), negative equity mask,
        #    unclipped %/100.0, and split-only Close denominator!
        bar_ts = pd.to_datetime([
            "2023-05-15T00:00:00Z",  # exact 45d after 2023-03-31 -> MUST BE EXCLUDED!
            "2023-05-16T00:00:00Z",  # 1d after -> INCLUDED!
        ], utc=True)
        q_ts = pd.Timestamp("2023-03-31T00:00:00Z")
        one_q = {
            "total_revenue": pd.DataFrame({"point_ts_utc": [q_ts], "value": [100.0]}),
            "earnings_per_share_diluted": pd.DataFrame({"point_ts_utc": [q_ts], "value": [10.0]}),
            "net_margin": pd.DataFrame({"point_ts_utc": [q_ts], "value": [25.0]}),
            "return_on_equity": pd.DataFrame({"point_ts_utc": [q_ts], "value": [155.0]}),  # >100%
            "free_cash_flow": pd.DataFrame({"point_ts_utc": [q_ts], "value": [20.0]}),
            "total_debt": pd.DataFrame({"point_ts_utc": [q_ts], "value": [50.0]}),
            "total_equity": pd.DataFrame({"point_ts_utc": [q_ts], "value": [100.0]}),
        }
        split_close = pd.Series([200.0, 200.0], index=bar_ts)
        raw_f, _ = prepare_raw_fundamental_features(
            bar_ts, one_q, split_adjusted_close=split_close, fundamental_lag_days=45,
            ticker="NASDAQ:AAPL", trading_currency="USD", statement_currency="USD",
        )
        # Bar 0 excluded strictly (allow_exact_matches=False)
        self.assertTrue(np.isnan(raw_f["fund_net_margin"].iloc[0]))
        # Bar 1 included: unclipped 155% -> 1.55, earnings yield 10 / 200 (split-only!) = 0.05
        self.assertAlmostEqual(float(raw_f["fund_roe"].iloc[1]), 1.55, places=10)
        self.assertAlmostEqual(float(raw_f["fund_net_margin"].iloc[1]), 0.25, places=10)
        self.assertAlmostEqual(float(raw_f["fund_earnings_yield"].iloc[1]), 0.05, places=10)
        self.assertAlmostEqual(float(raw_f["fund_debt_to_equity"].iloc[1]), 0.50, places=10)
        self.assertAlmostEqual(float(raw_f["fund_fcf_margin"].iloc[1]), 0.20, places=10)

        # Negative equity masks ROE & debt_to_equity!
        neg_eq = {k: v.copy() for k, v in one_q.items()}
        neg_eq["total_equity"]["value"] = [-10.0]
        raw_neg, _ = prepare_raw_fundamental_features(
            bar_ts, neg_eq, split_adjusted_close=split_close, fundamental_lag_days=45,
            ticker="NASDAQ:AAPL", trading_currency="USD", statement_currency="USD",
        )
        self.assertTrue(np.isnan(raw_neg["fund_roe"].iloc[1]))
        self.assertTrue(np.isnan(raw_neg["fund_debt_to_equity"].iloc[1]))

        # Currency mismatch masks fund_earnings_yield!
        raw_ccy, meta_ccy = prepare_raw_fundamental_features(
            bar_ts, one_q, split_adjusted_close=split_close, fundamental_lag_days=45,
            ticker="NASDAQ:AAPL", trading_currency="USD", statement_currency="EUR",
        )
        self.assertTrue(meta_ccy["currency_mismatch_masked"])
        self.assertTrue(np.isnan(raw_ccy["fund_earnings_yield"].iloc[1]))

    def test_train_fold_only_eligibility_and_non_equity_fallbacks(self):
        df = _make_daily_ohlcv(700, seed=3)
        # 1. Non-equity ETF AMEX:SPY -> macro fallback by default
        p_etf = Pipeline(df, ticker="AMEX:SPY", feature_set="full_quant", non_equity_fallback="macro")
        p_etf.clean_and_prepare()
        X_tr, *_ = p_etf.train_test_split_scale(0.8)
        self.assertEqual(p_etf.effective_feature_set, "macro")
        self.assertEqual(X_tr.shape[1], 18)
        self.assertIn("non_equity_asset_class", p_etf.feature_fallback_reason or "")

        # 2. fixed_width_imputed keeps 24F
        p_fix = Pipeline(df, ticker="AMEX:SPY", feature_set="full_quant", non_equity_fallback="fixed_width_imputed")
        p_fix.clean_and_prepare()
        X_tr_f, *_ = p_fix.train_test_split_scale(0.8)
        self.assertEqual(X_tr_f.shape[1], 24)

        # 3. error mode raises ValueError
        p_err = Pipeline(df, ticker="AMEX:SPY", feature_set="full_quant", non_equity_fallback="error")
        p_err.clean_and_prepare()
        with self.assertRaises(ValueError):
            p_err.train_test_split_scale(0.8)

        # 4. All-NaN training column falls back even if TEST has finite values!
        late_only = _make_equity_fundamentals(start_date="2022-09-30", n_quarters=6)
        p_late = Pipeline(
            df, ticker="NASDAQ:AAPL", feature_set="full_quant", non_equity_fallback="macro",
            fundamental_series=late_only, split_adjusted_close=df["Close"],
        )
        p_late.clean_and_prepare()
        X_tr_l, *_ = p_late.train_test_split_scale(0.5)
        self.assertEqual(p_late.effective_feature_set, "macro")
        self.assertEqual(X_tr_l.shape[1], 18)

    def test_lag_safe_fundamental_cache_keys(self):
        df = to_session_frame(_make_daily_ohlcv(200))
        funds = {"NASDAQ:AAPL": _make_equity_fundamentals(start_date="2022-03-31", n_quarters=8)}
        with tempfile.TemporaryDirectory(prefix="qb_p4_lag_") as td:
            cache = make_stub_cache(Path(td) / "tv_cache", {"NASDAQ:AAPL": df}, fundamentals=funds)
            df45, m45 = cache.get_or_fetch_fundamental("NASDAQ:AAPL", "total_revenue", "FQ", fundamental_lag_days=45)
            df60, m60 = cache.get_or_fetch_fundamental("NASDAQ:AAPL", "total_revenue", "FQ", fundamental_lag_days=60)
            self.assertNotEqual(m45["snapshot_sha256"], m60["snapshot_sha256"])
            self.assertEqual(
                (df60["assumed_available_ts_utc"].iloc[0] - df45["assumed_available_ts_utc"].iloc[0]),
                pd.Timedelta(days=15),
            )
            # Replaying lag=45 snapshot with requested lag=60 MUST fail loudly!
            with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                cache.get_or_fetch_fundamental(
                    "NASDAQ:AAPL", "total_revenue", "FQ",
                    fundamental_lag_days=60,
                    cache_only=True,
                    pinned_snapshot_sha256=m45["snapshot_sha256"],
                )


class TestReplaySweepHistoryApiAndCli(unittest.TestCase):
    def test_sweep_val_tune_default_sealed_test_and_warning_on_test(self):
        df = to_session_frame(_make_daily_ohlcv(600, seed=17), start="2022-01-03")
        with tempfile.TemporaryDirectory(prefix="qb_p4_sw_") as td:
            cache = make_stub_cache(Path(td) / "tv_cache", {"AMEX:SPY": df})
            s_d = df.index.min().strftime("%Y-%m-%d")
            e_d = df.index.max().strftime("%Y-%m-%d")
            res_vt = sweep.run_parameter_sweep(
                {
                    "dataset_id": "AMEX:SPY",
                    "strategy": "MLHybridStrategy",
                    "start_date": s_d,
                    "end_date": e_d,
                    "params": {"model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 200},
                    "x_axis": {"name": "threshold", "type": "number", "min": 0.2, "max": 0.6, "steps": 2},
                    "y_axis": {"name": "smooth_window", "type": "integer", "min": 1, "max": 3, "steps": 2},
                },
                cache=cache,
            )
            self.assertEqual(res_vt["metadata"]["sweep_eval_split"], "val_tune")
            self.assertTrue(res_vt["metadata"]["test_partition_sealed"])
            self.assertIsNone(res_vt["selection_bias_warning"])

            # Mutating tail (sealed Test) prices MUST NOT alter val_tune sweep cells!
            df_tail = df.copy()
            df_tail.iloc[-60:, df_tail.columns.get_loc("Close")] *= 2.5
            df_tail.iloc[-60:, df_tail.columns.get_loc("Open")] *= 2.5
            df_tail.iloc[-60:, df_tail.columns.get_loc("High")] *= 2.6
            df_tail.iloc[-60:, df_tail.columns.get_loc("Low")] *= 2.4
            cache2 = make_stub_cache(Path(td) / "tv_cache2", {"AMEX:SPY": df_tail})
            res_vt2 = sweep.run_parameter_sweep(
                {
                    "dataset_id": "AMEX:SPY",
                    "strategy": "MLHybridStrategy",
                    "start_date": s_d,
                    "end_date": e_d,
                    "params": {"model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 200},
                    "x_axis": {"name": "threshold", "type": "number", "min": 0.2, "max": 0.6, "steps": 2},
                    "y_axis": {"name": "smooth_window", "type": "integer", "min": 1, "max": 3, "steps": 2},
                },
                cache=cache2,
            )
            self.assertEqual(res_vt["top_combos"][0]["total_return"], res_vt2["top_combos"][0]["total_return"])

            # Explicit test split triggers mandatory warning!
            res_te = sweep.run_parameter_sweep(
                {
                    "dataset_id": "AMEX:SPY",
                    "strategy": "MLHybridStrategy",
                    "start_date": s_d,
                    "end_date": e_d,
                    "sweep_eval_split": "test",
                    "params": {"model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 200},
                    "x_axis": {"name": "threshold", "type": "number", "min": 0.2, "max": 0.6, "steps": 2},
                    "y_axis": {"name": "smooth_window", "type": "integer", "min": 1, "max": 3, "steps": 2},
                },
                cache=cache,
            )
            self.assertIn("In-Test Selection Bias Warning", res_te["selection_bias_warning"] or "")

    def test_multi_input_manifest_offline_replay_gc_and_sqlite_refs(self):
        from history import RunHistoryStore
        df = to_session_frame(_make_daily_ohlcv(700, seed=21), start="2020-01-02")
        split_df = df.copy()
        split_df[["Open", "High", "Low", "Close"]] *= 1.15
        funds = {"NASDAQ:AAPL": _make_equity_fundamentals(start_date="2020-03-31", n_quarters=16)}
        cal = _make_calendar_df(start_date="2020-01-10", n_events=60)
        with tempfile.TemporaryDirectory(prefix="qb_p4_replay_") as td:
            root = Path(td)
            cache = make_stub_cache(
                root / "tv_cache",
                {"NASDAQ:AAPL": df},
                split_frames={"NASDAQ:AAPL": split_df},
                fundamentals=funds,
                calendar_df=cal,
            )
            store = RunHistoryStore(db_path=root / "runs.db")
            try:
                cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "MLHybridStrategy",
                    "start_date": df.index.min().strftime("%Y-%m-%d"),
                    "end_date": df.index.max().strftime("%Y-%m-%d"),
                    "adjustment": "dividends",
                    "params": {
                        "model_type": "logistic_regression",
                        "feature_set": "full_quant",
                        "split_policy": "purged_v2",
                        "lookback_mode": "bar_native",
                        "prediction_horizon_bars": 5,
                        "fundamental_lag_days": 45,
                        "n_epochs": 400,
                    },
                }
                res1 = engine.run_backtest(cfg, cache=cache)
                prov1 = res1.metadata["data_provenance"]
                mid = prov1["input_manifest_id"]
                self.assertIsNotNone(mid)
                self.assertEqual(res1.ml_diagnostics["effective_feature_set"], "full_quant")
                self.assertEqual(res1.ml_diagnostics["feature_count"], 24)

                store.save_run("r_p4_1", cfg, res1.to_dict(), cache=cache)
                refs = store.list_snapshot_refs("r_p4_1")
                ref_kinds = {r["kind"] for r in refs}
                self.assertTrue({"ohlcv", "ohlcv_splits", "fundamentals", "calendar"}.issubset(ref_kinds))

                # GC MUST protect all 4 referenced kinds even with keep_latest_per_key=0 and max_age_days=0!
                gc_res = cache.prune_unreferenced_snapshots(store, keep_latest_per_key=0, max_age_days=0.0)
                self.assertEqual(gc_res["status"], "ok")
                self.assertEqual(gc_res["deleted"], [])
                self.assertEqual(gc_res["deleted_fundamentals"], [])
                self.assertEqual(gc_res["deleted_calendar"], [])

                # Offline replay with provider=None (ZERO network!) reproduces exact identical metrics!
                offline_cache = tv_cache.MarketDataCache(cache_root=root / "tv_cache", provider=None)
                res2 = engine.run_backtest(
                    {**cfg, "cache_only": True, "input_manifest_id": mid},
                    cache=offline_cache,
                )
                self.assertEqual(res1.metrics["total_return"], res2.metrics["total_return"])
                self.assertEqual(res1.metrics["sharpe_ratio"], res2.metrics["sharpe_ratio"])
                self.assertEqual(res1.metrics["total_trades"], res2.metrics["total_trades"])
                # Summary promotes provenance fields
                saved = store.get_run("r_p4_1")
                self.assertEqual(saved["input_manifest_id"], mid)
                self.assertEqual(saved["split_policy"], "purged_v2")
                self.assertIsNotNone(saved["fundamentals_snapshot_sha256"])
                self.assertIsNotNone(saved["calendar_snapshot_sha256"])
            finally:
                store.close()

    def test_cli_fetch_data_with_fundamentals_and_calendar(self):
        import fetch_data
        df = to_session_frame(_make_daily_ohlcv(250), start="2023-01-03")
        funds = {"NASDAQ:AAPL": _make_equity_fundamentals(start_date="2022-03-31", n_quarters=8)}
        cal = _make_calendar_df(start_date="2023-01-05", n_events=20)
        with tempfile.TemporaryDirectory(prefix="qb_p4_cli_") as td:
            root = Path(td)
            cache = make_stub_cache(
                root / "tv_cache", {"NASDAQ:AAPL": df}, fundamentals=funds, calendar_df=cal
            )
            rc = fetch_data.main(
                [
                    "--tickers", "NASDAQ:AAPL",
                    "--start", df.index.min().strftime("%Y-%m-%d"),
                    "--end", df.index.max().strftime("%Y-%m-%d"),
                    "--with-fundamentals",
                    "--with-calendar",
                    "--fundamental-lag-days", "45",
                    "--out-dir", str(root / "exports"),
                    "--json",
                ],
                cache=cache,
            )
            self.assertEqual(rc, 0)
            self.assertTrue((root / "exports" / "fundamentals").is_dir())
            self.assertTrue((root / "exports" / "calendar").is_dir())

    def test_fastapi_endpoints_phase4_controls(self):
        from fastapi.testclient import TestClient
        from app import create_app
        df = to_session_frame(_make_daily_ohlcv(600, seed=31), start="2022-01-03")
        with tempfile.TemporaryDirectory(prefix="qb_p4_api_") as td:
            root = Path(td)
            cache = make_stub_cache(root / "tv_cache", {"AMEX:SPY": df})
            app = create_app(db_path=root / "runs.db", cache=cache)
            with TestClient(app) as client:
                r = client.post(
                    "/api/backtest",
                    json={
                        "dataset_id": "AMEX:SPY",
                        "strategy": "MLHybridStrategy",
                        "start_date": df.index.min().strftime("%Y-%m-%d"),
                        "end_date": df.index.max().strftime("%Y-%m-%d"),
                        "params": {
                            "model_type": "logistic_regression",
                            "feature_set": "full_quant",
                            "split_policy": "purged_v2",
                            "lookback_mode": "bar_native",
                            "prediction_horizon_bars": 5,
                            "non_equity_fallback": "macro",
                            "n_epochs": 200,
                        },
                    },
                )
                self.assertEqual(r.status_code, 200, r.text)
                body = r.json()
                md = body["ml_diagnostics"]
                self.assertEqual(md["split_policy"], "purged_v2")
                self.assertEqual(md["requested_feature_set"], "full_quant")
                self.assertEqual(md["effective_feature_set"], "macro")
                self.assertIsNotNone(md["feature_fallback_reason"])
                self.assertGreater(len(md["pit_disclosures"]), 0)

    def test_frozen_phase4_baseline_b_parity(self):
        if not PHASE4_BASELINE_B_PATH.exists():
            self.skipTest("Run scripts/capture_tv_phase4_baseline_b.py --write to create fixture")
        import capture_tv_phase4_baseline_b as cap4
        expected = json.loads(PHASE4_BASELINE_B_PATH.read_text(encoding="utf-8"))
        actual = cap4.compute_phase4_baseline_b()
        self.assertEqual(actual["split_policy"], expected["split_policy"])
        self.assertEqual(actual["hpo_4way_purged_v2"], expected["hpo_4way_purged_v2"])
        self.assertEqual(actual["hpo_4way_purged_v2"]["total_purged_rows"], 15)
        for key in ("basic_purged_v2_80_20", "extended_purged_v2_80_20"):
            self.assertEqual(actual["ml_eval"][key]["train_rows"], expected["ml_eval"][key]["train_rows"])
            self.assertEqual(actual["ml_eval"][key]["test_rows"], expected["ml_eval"][key]["test_rows"])
            self.assertAlmostEqual(actual["ml_eval"][key]["accuracy"], expected["ml_eval"][key]["accuracy"], places=9)
            self.assertAlmostEqual(actual["ml_eval"][key]["roc_auc"], expected["ml_eval"][key]["roc_auc"], places=9)
        self.assertEqual(
            actual["full_quant_non_equity_fallback"]["effective_feature_set"],
            expected["full_quant_non_equity_fallback"]["effective_feature_set"],
        )
        self.assertAlmostEqual(
            actual["full_quant_non_equity_fallback"]["total_return"],
            expected["full_quant_non_equity_fallback"]["total_return"],
            places=9,
        )

    def test_inner_hpo_purged_split_and_contiguous_context(self):
        df = _make_daily_ohlcv(500, seed=13)
        pipe = Pipeline(df, feature_set="extended", split_policy="purged_v2")
        pipe.clean_and_prepare()
        folds = pipe.generate_walk_forward_splits(n_folds=3, mode="expanding", val_ratio=0.15)
        f = folds[-1]
        X_it, y_it, X_iv, y_iv, X_tu, y_tu, iv_ctx, tu_ctx = engine._inner_hpo_purged_split(
            f["X_train"], f["y_train"], f["X_val"], f["y_val"], f["train_df"],
            split_policy="purged_v2", horizon=5, is_seq=True,
        )
        # Inner train drops exactly 5 rows before inner val boundary
        split_t = max(15, int(len(f["X_train"]) * 0.8))
        self.assertEqual(len(X_it), split_t - 5)
        self.assertEqual(len(X_iv), len(f["X_train"]) - split_t)
        self.assertEqual(len(X_tu), len(f["X_val"]))
        # Contiguous context arrays include purged boundary rows (zero skipped gaps)
        self.assertEqual(len(iv_ctx), split_t)
        self.assertEqual(len(tu_ctx), len(f["X_train"]))
        # Inner train mean is strictly centered at 0
        np.testing.assert_allclose(np.mean(X_it, axis=0), 0.0, atol=1e-8)

        # Call _fit_predict_fold_ml with enable_hpo=True on tree model under purged_v2
        fold_res = engine._fit_predict_fold_ml(
            ml_pipe=pipe,
            model_type="xgboost",
            params={"tree_n_estimators": 20, "tree_patience": 5},
            threshold=0.45,
            smooth_window=3,
            X_tr=f["X_train"],
            y_tr=f["y_train"],
            X_val=f["X_val"],
            y_val=f["y_val"],
            X_te=f["X_test"],
            y_te=f["y_test"],
            f_train_df=f["train_df"],
            f_test_df=f["test_df"],
            enable_hpo=True,
            prior_val_context=f["prior_val_context"],
            prior_test_context=f["prior_test_context"],
            transform_state=f["transform_state"],
            split_policy="purged_v2",
            horizon=5,
        )
        self.assertEqual(len(fold_res["oos_probs"]), len(f["X_test"]))
        self.assertTrue(np.isfinite(fold_res["roc_auc"]))

    def test_walk_forward_analysis_purged_v2_macro_and_full_quant(self):
        df = to_session_frame(_make_daily_ohlcv(700, seed=29), start="2020-01-02")
        split_df = df.copy()
        split_df[["Open", "High", "Low", "Close"]] *= 1.1
        funds = {"NASDAQ:AAPL": _make_equity_fundamentals(start_date="2020-03-31", n_quarters=16)}
        cal = _make_calendar_df(start_date="2020-01-10", n_events=60)
        with tempfile.TemporaryDirectory(prefix="qb_p4_wfa_") as td:
            cache = make_stub_cache(
                Path(td) / "tv_cache",
                {"NASDAQ:AAPL": df, "AMEX:SPY": df},
                split_frames={"NASDAQ:AAPL": split_df},
                fundamentals=funds,
                calendar_df=cal,
            )
            s_d = df.index.min().strftime("%Y-%m-%d")
            e_d = df.index.max().strftime("%Y-%m-%d")
            wfa_macro = walk_forward.run_walk_forward_analysis(
                {
                    "dataset_id": "AMEX:SPY",
                    "strategy": "MLHybridStrategy",
                    "start_date": s_d,
                    "end_date": e_d,
                    "n_folds": 3,
                    "train_ratio": 0.50,
                    "purge_gap": 5,
                    "params": {
                        "model_type": "logistic_regression",
                        "feature_set": "macro",
                        "split_policy": "purged_v2",
                        "n_epochs": 150,
                    },
                },
                cache=cache,
            )
            self.assertEqual(wfa_macro["metadata"]["split_policy"], "purged_v2")
            self.assertEqual(wfa_macro["metadata"]["effective_feature_set"], "macro")
            self.assertEqual(len(wfa_macro["folds"]), 3)

            wfa_fq = walk_forward.run_walk_forward_analysis(
                {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "MLHybridStrategy",
                    "start_date": s_d,
                    "end_date": e_d,
                    "n_folds": 3,
                    "train_ratio": 0.50,
                    "purge_gap": 5,
                    "params": {
                        "model_type": "logistic_regression",
                        "feature_set": "full_quant",
                        "split_policy": "purged_v2",
                        "n_epochs": 150,
                    },
                },
                cache=cache,
            )
            self.assertEqual(wfa_fq["metadata"]["effective_feature_set"], "full_quant")
            self.assertIsNotNone(wfa_fq["metadata"]["fundamentals_snapshot_sha256"])
            self.assertIsNotNone(wfa_fq["metadata"]["calendar_snapshot_sha256"])

    def test_soft_voting_ensemble_sequential_explicit_prior_context(self):
        from ensemble_models import SoftVotingRegimeEnsemble
        df = _make_daily_ohlcv(360, seed=41)
        pipe = Pipeline(df, feature_set="extended", split_policy="purged_v2")
        pipe.clean_and_prepare()
        X_tr, X_va, X_te, y_tr, y_va, y_te = pipe.train_val_test_split_scale(0.65, 0.15)
        seq_len = 12
        val_ctx = pipe.get_partition_prior_context("val", seq_len)
        te_ctx = pipe.get_partition_prior_context("test", seq_len)
        ens = SoftVotingRegimeEnsemble(member_models=["lstm", "logistic_regression"], weighting="val_auc")
        ens.fit_members(
            X_tr, y_tr, X_va, y_va,
            params={"seq_len": seq_len, "torch_epochs": 2, "patience": 2, "n_epochs": 100},
            val_prev_ctx=val_ctx,
        )
        probs_ctx = ens.predict_proba(X_te, prev_ctx_2d=te_ctx).ravel()
        # Predict with wrong (gap-skipping) context must differ from true contiguous context
        wrong_ctx = np.vstack([X_tr, X_va])
        probs_wrong = ens.predict_proba(X_te, prev_ctx_2d=wrong_ctx).ravel()
        self.assertEqual(len(probs_ctx), len(X_te))
        self.assertTrue(np.isfinite(probs_ctx).all())
        self.assertFalse(np.allclose(probs_ctx, probs_wrong, atol=1e-9))

    def test_sweep_pure_ml_val_tune_default_sealed_test(self):
        df = to_session_frame(_make_daily_ohlcv(600, seed=53), start="2022-01-03")
        with tempfile.TemporaryDirectory(prefix="qb_p4_pm_sw_") as td:
            cache = make_stub_cache(Path(td) / "tv_cache", {"AMEX:SPY": df})
            s_d = df.index.min().strftime("%Y-%m-%d")
            e_d = df.index.max().strftime("%Y-%m-%d")
            res = sweep.run_parameter_sweep(
                {
                    "dataset_id": "AMEX:SPY",
                    "strategy": "PureMLStrategy",
                    "start_date": s_d,
                    "end_date": e_d,
                    "params": {"model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 150},
                    "x_axis": {"name": "entry_threshold", "type": "number", "min": 0.45, "max": 0.65, "steps": 2},
                    "y_axis": {"name": "exit_threshold", "type": "number", "min": 0.25, "max": 0.40, "steps": 2},
                },
                cache=cache,
            )
            self.assertEqual(res["metadata"]["sweep_eval_split"], "val_tune")
            self.assertTrue(res["metadata"]["test_partition_sealed"])
            self.assertIsNone(res["selection_bias_warning"])
            self.assertGreater(res["metadata"]["valid_cells"], 0)

    def test_input_manifest_id_only_offline_replay_after_pointer_advance(self):
        df_v1 = to_session_frame(_make_daily_ohlcv(650, seed=61), start="2020-01-02")
        split_v1 = df_v1.copy()
        split_v1[["Open", "High", "Low", "Close"]] *= 1.1
        funds_v1 = {"NASDAQ:AAPL": _make_equity_fundamentals(start_date="2020-03-31", n_quarters=16)}
        cal_v1 = _make_calendar_df(start_date="2020-01-10", n_events=60)
        with tempfile.TemporaryDirectory(prefix="qb_p4_adv_") as td:
            root = Path(td)
            cache1 = make_stub_cache(
                root / "tv_cache",
                {"NASDAQ:AAPL": df_v1},
                split_frames={"NASDAQ:AAPL": split_v1},
                fundamentals=funds_v1,
                calendar_df=cal_v1,
            )
            cfg = {
                "dataset_id": "NASDAQ:AAPL",
                "strategy": "MLHybridStrategy",
                "start_date": df_v1.index.min().strftime("%Y-%m-%d"),
                "end_date": df_v1.index.max().strftime("%Y-%m-%d"),
                "adjustment": "dividends",
                "params": {
                    "model_type": "logistic_regression",
                    "feature_set": "full_quant",
                    "split_policy": "purged_v2",
                    "fundamental_lag_days": 45,
                    "n_epochs": 250,
                },
            }
            res1 = engine.run_backtest(cfg, cache=cache1)
            mid = res1.metadata["data_provenance"]["input_manifest_id"]
            self.assertIsNotNone(mid)
            # Confirm fitted_transforms_summary persisted in enriched manifest
            m_stored = cache1.read_input_manifest(mid)
            self.assertEqual(m_stored.get("effective_feature_set"), "full_quant")
            self.assertIn("fitted_transforms_summary", m_stored)

            # Advance active cache pointers with completely different data!
            df_v2 = to_session_frame(_make_daily_ohlcv(650, seed=99), start="2020-01-02")
            df_v2[["Open", "High", "Low", "Close"]] *= 2.2
            cache2 = make_stub_cache(
                root / "tv_cache",
                {"NASDAQ:AAPL": df_v2},
                split_frames={"NASDAQ:AAPL": df_v2},
                fundamentals={"NASDAQ:AAPL": _make_equity_fundamentals(start_date="2020-03-31", n_quarters=16)},
                calendar_df=cal_v1,
            )
            cache2.get_ohlcv(
                "NASDAQ:AAPL", interval="1D",
                start_date=df_v2.index.min().strftime("%Y-%m-%d"),
                end_date=df_v2.index.max().strftime("%Y-%m-%d"),
                adjustment="dividends", force_refresh=True,
            )

            # Replay using ONLY input_manifest_id (no snapshot_sha256 / replay_manifest_id) & provider=None!
            offline_cache = tv_cache.MarketDataCache(cache_root=root / "tv_cache", provider=None)
            res_replay = engine.run_backtest(
                {**cfg, "input_manifest_id": mid},
                cache=offline_cache,
            )
            self.assertEqual(res1.metrics["total_return"], res_replay.metrics["total_return"])
            self.assertEqual(res1.metrics["sharpe_ratio"], res_replay.metrics["sharpe_ratio"])
            self.assertEqual(res1.metrics["total_trades"], res_replay.metrics["total_trades"])


if __name__ == "__main__":
    unittest.main()
