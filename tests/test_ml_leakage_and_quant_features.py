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
    from market_calendar import get_market_calendar
    rng = np.random.default_rng(seed)
    sessions = pd.to_datetime(get_market_calendar("XNYS").expected_sessions("2024-01-02", "2024-12-31")[:75], utc=True)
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
        days = sessions[:65]
        stamps = []
        step_min = {"1m": 1, "5m": 5, "15m": 15}[interval]
        for d in days:
            base = d + pd.Timedelta(hours=14, minutes=30)
            for b in range(bars_per_day):
                stamps.append(base + pd.Timedelta(minutes=b * step_min))
        idx = pd.DatetimeIndex(stamps, tz="UTC")
    elif interval == "1h":
        days = sessions[:70]
        stamps = [d + pd.Timedelta(hours=14 + b) for d in days for b in range(6)]
        idx = pd.DatetimeIndex(stamps, tz="UTC")
    elif interval == "4h":
        days = sessions[:75]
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
        frame = pd.DataFrame(
            {
                "timestamp": ts_arr,
                "point_ts_utc": q_dates.as_unit("ns"),
                "value": vals,
                "raw_index": np.arange(n_quarters, dtype="int64"),
                "fund_id": fid,
                "period": period,
            }
        )
        # Explicit reporting-currency metadata for this synthetic fixture only.
        frame.attrs["statement_currency"] = "USD"
        return frame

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
            trading_currency="USD", statement_currency="USD", ticker="NASDAQ:AAPL",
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
            trading_currency="USD", statement_currency="USD", ticker="NASDAQ:AAPL",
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
            df_base.copy(), trading_currency="USD", statement_currency="USD", ticker="NASDAQ:AAPL", feature_set="full_quant",
            calendar_df=cal_base.copy(), fundamental_series={k: v.copy() for k, v in funds_base.items()},
            split_adjusted_close=df_base["Close"].copy(),
        )
        p_a.clean_and_prepare()
        X_tr_a, X_va_a, X_tu_a, X_te_a, y_tr_a, y_va_a, *_ = p_a.train_val_tune_test_split_scale(0.55, 0.12, 0.13)

        # Mutate prices, volumes, macro surprises, and fundamentals STRICTLY starting at val_df.index[0]!
        val_start_ts = p_a.val_df.index[0]
        df_mut, cal_mut, funds_mut = _perturb_window(df_base, cal_base, funds_base, val_start_ts)
        _assert_perturbed_interval(
            df_base, df_mut, cal_base, cal_mut, funds_base, funds_mut,
            val_start_ts,
            expected_first_ts=df_base.index[df_base.index >= val_start_ts][0],
            expected_last_ts=df_base.index[-1],
            require_cal_changed=True,
            require_funds_changed=True,
        )

        p_b = Pipeline(
            df_mut, trading_currency="USD", statement_currency="USD", ticker="NASDAQ:AAPL", feature_set="full_quant",
            calendar_df=cal_mut, fundamental_series=funds_mut,
            split_adjusted_close=df_mut["Close"].copy(),
        )
        p_b.clean_and_prepare()
        X_tr_b, _, _, _, y_tr_b, y_va_b, *_ = p_b.train_val_tune_test_split_scale(0.55, 0.12, 0.13)

        self.assertFalse(np.array_equal(y_va_a, y_va_b))
        np.testing.assert_array_equal(y_tr_a, y_tr_b)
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
            df, trading_currency="USD", statement_currency="USD", ticker="NASDAQ:AAPL", feature_set="full_quant",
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
        self.assertAlmostEqual(float(m_df["macro_days_since_high"].iloc[0]), (1.0 / 86400.0) / 30.0, places=9)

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
            df, trading_currency="USD", statement_currency="USD", ticker="NASDAQ:AAPL", feature_set="full_quant", non_equity_fallback="macro",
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
            changed_tail = df.index[(df[["Open", "High", "Low", "Close", "Volume"]] != df_tail[["Open", "High", "Low", "Close", "Volume"]]).any(axis=1)]
            self.assertEqual(changed_tail[0], df.index[-60])
            self.assertEqual(changed_tail[-1], df.index[-1])
            pd.testing.assert_frame_equal(df.iloc[:-60], df_tail.iloc[:-60])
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
            self.assertEqual(res_vt["cells"], res_vt2["cells"])

            # Explicit test split triggers mandatory warning AND reflects tail mutation (non-vacuous)!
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
            res_te2 = sweep.run_parameter_sweep(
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
                cache=cache2,
            )
            self.assertIn("In-Test Selection Bias Warning", res_te["selection_bias_warning"] or "")
            self.assertNotEqual(res_te["cells"], res_te2["cells"])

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
        X_it, y_it, X_iv, y_iv, X_tu, y_tu, iv_ctx, tu_ctx, inner_state = engine._inner_hpo_purged_split(
            f["X_train"], f["y_train"], f["X_val"], f["y_val"], f["train_df"],
            f_train_target_ref_ts=f["train_target_ref_ts"],
            split_policy="purged_v2",
            horizon=5,
            is_seq=True,
            max_seq=30,
            lookback_mode=pipe.lookback_mode,
            ml_pipe=pipe,
            train_clean_positions=f["train_clean_positions"],
            val_clean_positions=f["val_clean_positions"],
        )
        # Inner train drops exactly 5 rows before inner val boundary
        split_t = max(15, int(len(f["X_train"]) * 0.8))
        self.assertEqual(len(X_it), split_t - 5)
        self.assertEqual(len(X_iv), len(f["X_train"]) - split_t)
        self.assertEqual(len(X_tu), len(f["X_val"]))
        # Contiguous context arrays include exactly max_seq - 1 immediately preceding rows (zero skipped gaps)
        self.assertEqual(len(iv_ctx), 29)
        self.assertEqual(len(tu_ctx), 29)
        self.assertIsNotNone(inner_state)
        # Inner train mean is strictly centered at 0
        np.testing.assert_allclose(np.mean(X_it, axis=0), 0.0, atol=1e-8)
        # Assert tu_ctx[-1] corresponds to the EXACT bar immediately preceding val_df.index[0] (NOT skipping purged rows!)
        val_pos0 = int(f["val_clean_positions"][0])
        exp_tu_last, _ = pipe._apply_transform_state(
            pipe.clean_df, [val_pos0 - 1], inner_state,
            macro_events=pipe._clean_macro_aligned_events,
            exchange_dates=pipe._clean_exchange_dates,
        )
        np.testing.assert_allclose(tu_ctx[-1], exp_tu_last[0], atol=1e-12)
        self.assertFalse(np.allclose(tu_ctx[-1], X_iv[-1], atol=1e-6))

        # Small 1h trading_day_scaled fold (H=5 sessions ~ 35 bars, len(X_tr)=45, split_t=36) MUST fail closed!
        from zoneinfo import ZoneInfo
        stamps_1h: list[pd.Timestamp] = []
        for d in pd.bdate_range("2024-02-01", periods=30, tz="UTC"):
            op = pd.Timestamp(dt.datetime(d.year, d.month, d.day, 9, 30, tzinfo=ZoneInfo("America/New_York"))).tz_convert("UTC")
            for b in range(7):
                stamps_1h.append(op + pd.Timedelta(hours=b))
        rng_1h = np.random.default_rng(77)
        c_1h = 100.0 * np.exp(np.cumsum(rng_1h.normal(0.0002, 0.003, size=len(stamps_1h))))
        df_1h_small = pd.DataFrame({
            "Open": c_1h, "High": c_1h * 1.002, "Low": c_1h * 0.998, "Close": c_1h,
            "Volume": np.full(len(stamps_1h), 100_000.0),
        }, index=pd.DatetimeIndex(stamps_1h, tz="UTC"))
        p_small = Pipeline(df_1h_small, feature_set="extended", lookback_mode="trading_day_scaled", interval="1h", calendar_id="XNYS", prediction_horizon_bars=5)
        p_small.clean_and_prepare()
        X_s = np.zeros((45, 14))
        y_s = np.zeros((45, 1))
        with self.assertRaises(ValueError):
            engine._inner_hpo_purged_split(
                X_s, y_s, X_s[:12], y_s[:12], p_small.clean_df.iloc[:45],
                f_train_target_ref_ts=p_small.get_target_ref_ts(p_small.clean_df.index[:45]),
                split_policy="purged_v2",
                horizon=5,
                lookback_mode="trading_day_scaled",
            )

        # Fail-closed checks under purged_v2
        with self.assertRaises(ValueError):
            engine._inner_hpo_purged_split(
                f["X_train"], f["y_train"], f["X_val"], f["y_val"], None,
                split_policy="purged_v2", horizon=5,
            )
        with self.assertRaises(ValueError):
            engine._inner_hpo_purged_split(
                f["X_train"], f["y_train"], f["X_val"], f["y_val"], f["train_df"].iloc[:-1],
                f_train_target_ref_ts=f["train_target_ref_ts"], split_policy="purged_v2", horizon=5,
            )
        with self.assertRaises(ValueError):
            engine._inner_hpo_purged_split(
                f["X_train"], f["y_train"], f["X_val"], f["y_val"], f["train_df"],
                f_train_target_ref_ts=None, split_policy="purged_v2", horizon=5,
            )
        bad_ref = f["train_target_ref_ts"].copy()
        bad_ref.iloc[0] = pd.NaT
        with self.assertRaises(ValueError):
            engine._inner_hpo_purged_split(
                f["X_train"], f["y_train"], f["X_val"], f["y_val"], f["train_df"],
                f_train_target_ref_ts=bad_ref, split_policy="purged_v2", horizon=5,
            )
        with self.assertRaises(ValueError):
            engine._inner_hpo_purged_split(
                f["X_train"][:15], f["y_train"][:15], f["X_val"], f["y_val"], f["train_df"].iloc[:15],
                f_train_target_ref_ts=f["train_target_ref_ts"].iloc[:15], split_policy="purged_v2", horizon=10,
            )
        # legacy_v1 preserves unpurged fallback replay
        leg = engine._inner_hpo_purged_split(
            f["X_train"], f["y_train"], f["X_val"], f["y_val"], None, split_policy="legacy_v1",
        )
        self.assertEqual(len(leg[0]), split_t)
        self.assertIsNone(leg[8])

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
            train_clean_positions=f["train_clean_positions"],
            val_clean_positions=f["val_clean_positions"],
            test_clean_positions=f["test_clean_positions"],
            test_start_pos=f["test_start_pos"],
            f_train_target_ref_ts=f["train_target_ref_ts"],
        )
        self.assertEqual(len(fold_res["oos_probs"]), len(f["X_test"]))
        self.assertTrue(np.isfinite(fold_res["roc_auc"]))
        self.assertIsNotNone(fold_res["inner_transform_state"])
        # Coordinate-parity check: clf.predict_proba on inner_transform_state-scaled X_test matches oos_probs exactly!
        X_te_chk, _ = pipe._apply_transform_state(
            pipe.clean_df, f["test_clean_positions"], fold_res["inner_transform_state"],
            macro_events=pipe._clean_macro_aligned_events,
            exchange_dates=pipe._clean_exchange_dates,
        )
        np.testing.assert_allclose(
            fold_res["model"].predict_proba(X_te_chk).ravel(),
            fold_res["oos_probs"],
            atol=0.0,
            rtol=0.0,
        )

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
            for key, value in {
                "feature_set": "full_quant", "split_policy": "purged_v2",
                "lookback_mode": "bar_native", "prediction_horizon_bars": 5,
                "fundamental_lag_days": 45, "include_missing_flags": False,
                "non_equity_fallback": "macro",
            }.items():
                self.assertEqual(wfa_fq["metadata"]["base_params"][key], value)
            self.assertFalse({"input_manifest_id", "snapshot_sha256", "cache_only", "force_refresh"} & wfa_fq["metadata"]["base_params"].keys())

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


def _perturb_window(
    df_base: pd.DataFrame,
    cal_base: pd.DataFrame,
    funds_base: dict[str, pd.DataFrame],
    start_ts: pd.Timestamp,
    end_ts: pd.Timestamp | None = None,
    *,
    lag_days: int = 45,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, pd.DataFrame]]:
    """Mutates prices (label-flipping inversion/spike), volume, macro surprises & fundamentals strictly inside [start_ts, end_ts)."""
    st_utc = pd.Timestamp(start_ts)
    st_utc = st_utc.tz_localize("UTC") if st_utc.tzinfo is None else st_utc.tz_convert("UTC")
    en_utc = None
    if end_ts is not None:
        en_utc = pd.Timestamp(end_ts)
        en_utc = en_utc.tz_localize("UTC") if en_utc.tzinfo is None else en_utc.tz_convert("UTC")

    df_m = df_base.copy()
    mask = df_m.index >= st_utc
    if en_utc is not None:
        mask = mask & (df_m.index < en_utc)
    n_m = int(mask.sum())
    if n_m > 0:
        factors = np.where(np.arange(n_m) % 2 == 0, 0.25, 3.8)
        for col in ("Open", "High", "Low", "Close"):
            vals = df_m.loc[mask, col].to_numpy(dtype="float64") * factors
            df_m.loc[mask, col] = vals
        hi = np.maximum.reduce([df_m.loc[mask, "Open"], df_m.loc[mask, "High"], df_m.loc[mask, "Close"]]) * 1.01
        lo = np.minimum.reduce([df_m.loc[mask, "Open"], df_m.loc[mask, "Low"], df_m.loc[mask, "Close"]]) * 0.99
        df_m.loc[mask, "High"] = hi
        df_m.loc[mask, "Low"] = lo
        df_m.loc[mask, "Volume"] = df_m.loc[mask, "Volume"].to_numpy(dtype="float64") * 17.0

    cal_m = cal_base.copy()
    cal_ts = pd.to_datetime(cal_m["event_ts_utc"], utc=True)
    cal_mask = cal_ts >= st_utc
    if en_utc is not None:
        cal_mask = cal_mask & (cal_ts < en_utc)
    cal_m.loc[cal_mask, "actual"] = 99999.0

    funds_m = {k: v.copy() for k, v in funds_base.items()}
    for _fid, fdf in funds_m.items():
        avail = pd.to_datetime(fdf["point_ts_utc"], utc=True) + pd.Timedelta(days=lag_days)
        f_mask = avail >= st_utc
        if en_utc is not None:
            f_mask = f_mask & (avail < en_utc)
        fdf.loc[f_mask, "value"] = fdf.loc[f_mask, "value"] * 42.0
    return df_m, cal_m, funds_m


def _assert_perturbed_interval(
    df_base: pd.DataFrame,
    df_mut: pd.DataFrame,
    cal_base: pd.DataFrame,
    cal_mut: pd.DataFrame,
    funds_base: dict[str, pd.DataFrame],
    funds_mut: dict[str, pd.DataFrame],
    start_ts: pd.Timestamp,
    end_ts: pd.Timestamp | None = None,
    *,
    expected_first_ts: pd.Timestamp,
    expected_last_ts: pd.Timestamp,
    lag_days: int = 45,
    require_cal_changed: bool = False,
    require_funds_changed: bool = False,
) -> None:
    """Asserts exact first/last changed timestamps, full coverage inside [start_ts, end_ts), and zero spillover outside."""
    cols = ["Open", "High", "Low", "Close", "Volume"]
    st_utc = pd.Timestamp(start_ts)
    st_utc = st_utc.tz_localize("UTC") if st_utc.tzinfo is None else st_utc.tz_convert("UTC")
    en_utc = None
    if end_ts is not None:
        en_utc = pd.Timestamp(end_ts)
        en_utc = en_utc.tz_localize("UTC") if en_utc.tzinfo is None else en_utc.tz_convert("UTC")

    pd.testing.assert_index_equal(df_base.index, df_mut.index)
    changed_mask = (df_base[cols] != df_mut[cols]).any(axis=1).to_numpy()
    assert changed_mask.any(), "Perturbation was vacuous: zero OHLCV rows changed."
    changed_idx = df_base.index[changed_mask]
    assert changed_idx[0] == expected_first_ts, f"Expected first changed ts {expected_first_ts}, got {changed_idx[0]}"
    assert changed_idx[-1] == expected_last_ts, f"Expected last changed ts {expected_last_ts}, got {changed_idx[-1]}"

    in_mask = df_base.index >= st_utc
    if en_utc is not None:
        in_mask = in_mask & (df_base.index < en_utc)
    out_mask = ~in_mask
    assert np.array_equal(changed_mask, in_mask), (
        f"Changed mask did not match intended [{st_utc}, {en_utc}): "
        f"spilled_out={int((changed_mask & out_mask).sum())}, unchanged_in={int((~changed_mask & in_mask).sum())}"
    )
    pd.testing.assert_frame_equal(df_base.loc[out_mask], df_mut.loc[out_mask])

    if not cal_base.empty or not cal_mut.empty:
        cal_ts = pd.to_datetime(cal_base["event_ts_utc"], utc=True)
        cal_in = cal_ts >= st_utc
        if en_utc is not None:
            cal_in = cal_in & (cal_ts < en_utc)
        cal_out = ~cal_in
        pd.testing.assert_frame_equal(cal_base.loc[cal_out], cal_mut.loc[cal_out])
        if require_cal_changed:
            cal_diff = cal_base.loc[cal_in, "actual"].ne(cal_mut.loc[cal_in, "actual"]).fillna(False)
            assert int(cal_diff.sum()) >= 1, f"Expected >=1 calendar event changed inside [{st_utc}, {en_utc})."

    total_fund_changed = 0
    for fid in funds_base:
        fb = funds_base[fid]
        fm = funds_mut[fid]
        avail = pd.to_datetime(fb["point_ts_utc"], utc=True) + pd.Timedelta(days=lag_days)
        f_in = avail >= st_utc
        if en_utc is not None:
            f_in = f_in & (avail < en_utc)
        f_out = ~f_in
        pd.testing.assert_frame_equal(fb.loc[f_out], fm.loc[f_out])
        total_fund_changed += int(fb.loc[f_in, "value"].ne(fm.loc[f_in, "value"]).sum())
    if require_funds_changed:
        assert total_fund_changed >= 1, f"Expected >=1 fundamental point changed inside [{st_utc}, {en_utc})."


def _torch_state_equal(model_a, model_b) -> None:
    import torch
    sd_a = model_a.model.state_dict()
    sd_b = model_b.model.state_dict()
    assert sd_a.keys() == sd_b.keys()
    for k in sd_a:
        torch.testing.assert_close(sd_a[k], sd_b[k], atol=0.0, rtol=0.0)


def _assert_transform_states_equal(st_a: dict, st_b: dict) -> None:
    assert st_a["feature_names"] == st_b["feature_names"]
    assert st_a["effective_feature_set"] == st_b["effective_feature_set"]
    np.testing.assert_array_equal(st_a["mean_"], st_b["mean_"])
    np.testing.assert_array_equal(st_a["std_"], st_b["std_"])
    if st_a.get("macro_scale_state") is not None or st_b.get("macro_scale_state") is not None:
        assert st_a["macro_scale_state"] == st_b["macro_scale_state"]
    if st_a.get("fund_transform_state") is not None or st_b.get("fund_transform_state") is not None:
        assert st_a["fund_transform_state"] == st_b["fund_transform_state"]


class TestPhase4AuditOptionValidation(unittest.TestCase):
    def test_codex_repro_top_level_feature_set_preserved_and_legacy_blocked(self):
        from schemas import BacktestConfigRequest
        from pydantic import ValidationError

        # Valid top-level feature_set='full_quant' MUST survive model_dump() -> _extract_phase4_ml_settings()
        req = BacktestConfigRequest(
            dataset_id="NASDAQ:AAPL",
            strategy="PureMLStrategy",
            params={},
            feature_set="full_quant",
            force_refresh=True,
        )
        dumped = req.model_dump()
        self.assertEqual(dumped["feature_set"], "full_quant")
        self.assertEqual(dumped["params"]["feature_set"], "full_quant")
        self.assertEqual(dumped["split_policy"], "purged_v2")
        extracted = engine._extract_phase4_ml_settings(dumped, dumped["params"])
        self.assertEqual(extracted["feature_set"], "full_quant")
        self.assertEqual(extracted["split_policy"], "purged_v2")
        self.assertTrue(extracted["force_refresh"])

        # Nested legacy_v1 on new TV MUST fail both with default/explicit purged_v2 and with force_refresh
        for extra in ({}, {"split_policy": "purged_v2"}, {"force_refresh": True}):
            with self.assertRaises(ValidationError):
                BacktestConfigRequest(
                    dataset_id="NASDAQ:AAPL",
                    strategy="PureMLStrategy",
                    params={"split_policy": "legacy_v1"},
                    feature_set="full_quant",
                    **extra,
                )

    def test_malformed_conflicts_strict_types_and_legitimate_nested_retention(self):
        from schemas import BacktestConfigRequest, ParameterSweepRequest, WalkForwardRequest
        from pydantic import ValidationError

        valid_sha = "a" * 64
        valid_sha_b = "b" * 64

        # 1. Malformed / out-of-range / non-strict types rejected
        bad_payloads = [
            {"fundamental_lag_days": -90},
            {"fundamental_lag_days": 181},
            {"fundamental_lag_days": True},
            {"fundamental_lag_days": 45.0},
            {"fundamental_lag_days": "45"},
            {"prediction_horizon_bars": 0},
            {"prediction_horizon_bars": 61},
            {"prediction_horizon_bars": False},
            {"target_horizon": 0},
            {"input_manifest_id": "bad"},
            {"snapshot_sha256": "BAD"},
            {"replay_manifest_id": "1234"},
            {"include_missing_flags": "false"},
            {"include_missing_flags": 1},
            {"cache_only": "true"},
            {"force_refresh": 1},
            {"cache_only": True, "force_refresh": True},
            {"input_manifest_id": valid_sha, "force_refresh": True},
            {"snapshot_sha256": valid_sha, "force_refresh": True},
            {"params": {"input_manifest_id": valid_sha}, "force_refresh": True},
            {"params": {"fundamental_lag_days": -90}},
            {"params": {"prediction_horizon_bars": 0}},
            {"params": {"target_horizon": 0}},
            {"params": {"input_manifest_id": "bad"}},
            {"params": {"include_missing_flags": "true"}},
            # Conflicts between explicit top-level and nested params / aliases
            {"feature_set": "full_quant", "params": {"feature_set": "macro"}},
            {"split_policy": "purged_v2", "params": {"split_policy": "legacy_v1"}},
            {"lookback_mode": "bar_native", "params": {"lookback_mode": "trading_day_scaled"}},
            {"prediction_horizon_bars": 5, "params": {"prediction_horizon_bars": 10}},
            {"prediction_horizon_bars": 5, "target_horizon": 10},
            {"prediction_horizon_bars": 5, "params": {"target_horizon": 10}},
            {"fundamental_lag_days": 45, "params": {"fundamental_lag_days": 60}},
            {"include_missing_flags": False, "params": {"include_missing_flags": True}},
            {"non_equity_fallback": "macro", "params": {"non_equity_fallback": "error"}},
            {"input_manifest_id": valid_sha, "params": {"input_manifest_id": valid_sha_b}},
            {"cache_only": True, "params": {"cache_only": False}},
            {"force_refresh": True, "params": {"force_refresh": False}},
        ]
        for bp in bad_payloads:
            with self.subTest(bad_payload=bp):
                with self.assertRaises((ValidationError, ValueError)):
                    BacktestConfigRequest(dataset_id="AMEX:SPY", strategy="MLHybridStrategy", **bp)
                # Direct engine resolver must reject every single malformed/conflicting case too!
                with self.assertRaises(ValueError):
                    engine._extract_phase4_ml_settings(
                        {"dataset_id": "AMEX:SPY", "strategy": "MLHybridStrategy", **bp},
                        bp.get("params") or {},
                    )

        # Sweep-specific conflict & WFA purge_gap < effective horizon
        with self.assertRaises(ValidationError):
            ParameterSweepRequest(
                dataset_id="AMEX:SPY",
                strategy="MLHybridStrategy",
                sweep_eval_split="val_tune",
                params={"sweep_eval_split": "test"},
                x_axis={"name": "threshold", "type": "number", "min": 0.2, "max": 0.6, "steps": 2},
                y_axis={"name": "smooth_window", "type": "integer", "min": 1, "max": 3, "steps": 2},
            )
        with self.assertRaises(ValidationError):
            WalkForwardRequest(
                dataset_id="AMEX:SPY",
                strategy="MLHybridStrategy",
                purge_gap=5,
                prediction_horizon_bars=10,
            )
        with self.assertRaises(ValidationError):
            WalkForwardRequest(
                dataset_id="AMEX:SPY",
                strategy="MLHybridStrategy",
                purge_gap=5,
                params={"target_horizon": 8},
            )

        # 2. Legitimate nested UI values retained when top-level omitted
        req_ui = BacktestConfigRequest(
            dataset_id="NASDAQ:AAPL",
            strategy="MLHybridStrategy",
            params={
                "feature_set": "full_quant",
                "lookback_mode": "trading_day_scaled",
                "prediction_horizon_bars": 10,
                "fundamental_lag_days": 60,
                "include_missing_flags": True,
                "non_equity_fallback": "error",
            },
        )
        d_ui = req_ui.model_dump()
        self.assertEqual(d_ui["feature_set"], "full_quant")
        self.assertEqual(d_ui["lookback_mode"], "trading_day_scaled")
        self.assertEqual(d_ui["prediction_horizon_bars"], 10)
        self.assertEqual(d_ui["fundamental_lag_days"], 60)
        self.assertTrue(d_ui["include_missing_flags"])
        self.assertEqual(d_ui["non_equity_fallback"], "error")
        self.assertEqual(d_ui["split_policy"], "purged_v2")

        # 3. legacy_v1 permitted ONLY on legacy dataset or explicit pinned offline replay (never with force_refresh)
        req_leg = BacktestConfigRequest(
            dataset_id="LEGACY:SPY_5Y",
            strategy="MLHybridStrategy",
            params={"split_policy": "legacy_v1"},
        )
        self.assertEqual(req_leg.split_policy, "legacy_v1")
        req_pin = BacktestConfigRequest(
            dataset_id="AMEX:SPY",
            strategy="MLHybridStrategy",
            cache_only=True,
            snapshot_sha256=valid_sha,
            replay_manifest_id=valid_sha_b,
            params={"split_policy": "legacy_v1"},
        )
        self.assertEqual(req_pin.split_policy, "legacy_v1")
        req_im = BacktestConfigRequest(
            dataset_id="AMEX:SPY",
            strategy="MLHybridStrategy",
            input_manifest_id=valid_sha,
            params={"split_policy": "legacy_v1"},
        )
        self.assertEqual(req_im.split_policy, "legacy_v1")
        with self.assertRaises(ValidationError):
            BacktestConfigRequest(
                dataset_id="LEGACY:SPY_5Y",
                strategy="MLHybridStrategy",
                force_refresh=True,
                params={"split_policy": "legacy_v1"},
            )
        with self.assertRaises(ValidationError):
            BacktestConfigRequest(
                dataset_id="AMEX:SPY",
                strategy="MLHybridStrategy",
                cache_only=False,
                snapshot_sha256=valid_sha,
                replay_manifest_id=valid_sha_b,
                params={"split_policy": "legacy_v1"},
            )

    def test_rejected_requests_zero_side_effects_and_top_level_feature_set_e2e(self):
        from fastapi.testclient import TestClient
        import app as fastapi_app_mod

        df = to_session_frame(_make_daily_ohlcv(650, seed=71), start="2020-01-02")
        split_df = df.copy()
        split_df[["Open", "High", "Low", "Close"]] *= 1.08
        funds = {"NASDAQ:AAPL": _make_equity_fundamentals(start_date="2020-03-31", n_quarters=16)}
        cal = _make_calendar_df(start_date="2020-01-10", n_events=60)

        with tempfile.TemporaryDirectory(prefix="qb_p4_nosfx_") as td:
            tdp = Path(td)
            cache_root = tdp / "tv_cache"
            cache = make_stub_cache(
                cache_root,
                {"NASDAQ:AAPL": df},
                split_frames={"NASDAQ:AAPL": split_df},
                fundamentals=funds,
                calendar_df=cal,
            )
            stub_prov = cache.provider
            iso_app = fastapi_app_mod.create_app(db_path=tdp / "runs.db", cache_root=cache_root, cache=cache)
            client = TestClient(iso_app)
            try:
                # Hit API / direct job manager / engine / sweep / WFA with invalid payloads
                for ep, body in (
                    ("/api/backtest", {"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "feature_set": "full_quant", "params": {"split_policy": "legacy_v1"}}),
                    ("/api/runs", {"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "fundamental_lag_days": -90}),
                    ("/api/sweeps", {"dataset_id": "NASDAQ:AAPL", "strategy": "MLHybridStrategy", "input_manifest_id": "bad", "x_axis": {"name": "threshold", "type": "number", "min": 0.2, "max": 0.6, "steps": 2}, "y_axis": {"name": "smooth_window", "type": "integer", "min": 1, "max": 3, "steps": 2}}),
                    ("/api/wfa", {"dataset_id": "NASDAQ:AAPL", "strategy": "MLHybridStrategy", "purge_gap": 5, "prediction_horizon_bars": 12}),
                ):
                    r = client.post(ep, json=body)
                    self.assertEqual(r.status_code, 422, f"{ep} -> {r.status_code} {r.text}")

                # Direct manager.submit, engine, sweep, walk_forward reject synchronously with ZERO side effects
                jm = iso_app.state.job_manager
                if jm is None:
                    # Trigger lazy startup via health endpoint
                    client.get("/api/health")
                    jm = iso_app.state.job_manager
                with self.assertRaises(ValueError):
                    jm.submit({"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "params": {"split_policy": "legacy_v1"}}, kind="backtest")
                with self.assertRaises(ValueError):
                    engine.run_backtest({"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "params": {"split_policy": "legacy_v1"}}, cache=cache)
                with self.assertRaises(ValueError):
                    sweep.run_parameter_sweep({"dataset_id": "NASDAQ:AAPL", "strategy": "MLHybridStrategy", "params": {"fundamental_lag_days": -90}, "x_axis": {"name": "threshold", "type": "number", "min": 0.2, "max": 0.6, "steps": 2}, "y_axis": {"name": "smooth_window", "type": "integer", "min": 1, "max": 3, "steps": 2}}, cache=cache)
                with self.assertRaises(ValueError):
                    walk_forward.run_walk_forward_analysis({"dataset_id": "NASDAQ:AAPL", "strategy": "MLHybridStrategy", "purge_gap": 5, "params": {"target_horizon": 9}}, cache=cache)

                # Confirm ZERO side effects across OHLCV, fundamentals, calendar, snapshots, jobs, and history!
                self.assertEqual(stub_prov.calls, 0)
                self.assertEqual(stub_prov.fundamental_calls, 0)
                self.assertEqual(stub_prov.calendar_calls, 0)
                self.assertEqual(list((cache_root / "snapshots").rglob("*.parquet")), [])
                self.assertEqual(client.get("/api/jobs").json()["jobs"], [])
                self.assertEqual(client.get("/api/history").json()["runs"], [])

                # Valid top-level feature_set='full_quant' executes identically to nested params['feature_set']='full_quant'
                s_d = df.index.min().strftime("%Y-%m-%d")
                e_d = df.index.max().strftime("%Y-%m-%d")
                r_top = client.post("/api/backtest", json={
                    "dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "start_date": s_d, "end_date": e_d,
                    "feature_set": "full_quant",
                    "params": {"model_type": "logistic_regression", "n_epochs": 120},
                })
                r_nest = client.post("/api/backtest", json={
                    "dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "start_date": s_d, "end_date": e_d,
                    "params": {"model_type": "logistic_regression", "feature_set": "full_quant", "n_epochs": 120},
                })
                self.assertEqual(r_top.status_code, 200, r_top.text)
                self.assertEqual(r_nest.status_code, 200, r_nest.text)
                d_top, d_nest = r_top.json(), r_nest.json()
                self.assertEqual(d_top["ml_diagnostics"]["effective_feature_set"], "full_quant")
                self.assertEqual(d_top["ml_diagnostics"]["feature_count"], 24)
                self.assertEqual(d_top["metrics"]["total_return"], d_nest["metrics"]["total_return"])
                self.assertEqual(d_top["metadata"]["data_provenance"]["snapshot_sha256"], d_nest["metadata"]["data_provenance"]["snapshot_sha256"])
                self.assertEqual(d_top["metadata"]["data_provenance"]["fundamentals_snapshot_sha256"], d_nest["metadata"]["data_provenance"]["fundamentals_snapshot_sha256"])
                self.assertEqual(d_top["metadata"]["data_provenance"]["calendar_snapshot_sha256"], d_nest["metadata"]["data_provenance"]["calendar_snapshot_sha256"])
                m_top = cache.read_input_manifest(d_top["metadata"]["data_provenance"]["input_manifest_id"])
                m_nest = cache.read_input_manifest(d_nest["metadata"]["data_provenance"]["input_manifest_id"])
                self.assertEqual(m_top["effective_feature_set"], m_nest["effective_feature_set"])
                self.assertEqual(m_top["fitted_transforms_summary"], m_nest["fitted_transforms_summary"])
                # Conflicting snapshot pin vs input_manifest_id MUST fail closed with SnapshotIdentityMismatchError
                from tv_cache import SnapshotIdentityMismatchError
                mid = d_top["metadata"]["data_provenance"]["input_manifest_id"]
                with self.assertRaises(SnapshotIdentityMismatchError):
                    engine.run_backtest({
                        "dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "start_date": s_d, "end_date": e_d,
                        "input_manifest_id": mid,
                        "snapshot_sha256": "f" * 64,
                        "params": {"model_type": "logistic_regression", "feature_set": "full_quant", "n_epochs": 120},
                    }, cache=cache)

                # Async /api/runs with top-level feature_set='full_quant' persists canonical provenance into /api/history & replays offline
                r_run = client.post("/api/runs", json={
                    "dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "start_date": s_d, "end_date": e_d,
                    "feature_set": "full_quant", "save_to_history": True,
                    "params": {"model_type": "logistic_regression", "n_epochs": 120},
                })
                self.assertEqual(r_run.status_code, 200, r_run.text)
                run_id = r_run.json()["run_id"]
                import time
                term_job = None
                for _ in range(120):
                    st = client.get(f"/api/runs/{run_id}").json()
                    if st["status"] in ("completed", "failed"):
                        term_job = st
                        break
                    time.sleep(0.05)
                self.assertIsNotNone(term_job)
                self.assertEqual(term_job["status"], "completed", term_job)
                hist_rows = client.get("/api/history").json()["runs"]
                saved = next(h for h in hist_rows if h["run_id"] == run_id)
                self.assertEqual(saved["config"]["feature_set"], "full_quant")
                self.assertEqual(saved["config"]["params"]["feature_set"], "full_quant")
                self.assertEqual(saved["split_policy"], "purged_v2")
                self.assertIsNotNone(saved["fundamentals_snapshot_sha256"])
                self.assertIsNotNone(saved["calendar_snapshot_sha256"])
                self.assertIsNotNone(saved["input_manifest_id"])

                # Deterministic offline replay from persisted input_manifest_id with provider=None
                offline_cache = tv_cache.MarketDataCache(cache_root=cache_root, provider=None)
                rep = engine.run_backtest({
                    "dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "start_date": s_d, "end_date": e_d,
                    "feature_set": "full_quant", "input_manifest_id": saved["input_manifest_id"],
                    "params": {"model_type": "logistic_regression", "n_epochs": 120},
                }, cache=offline_cache)
                self.assertEqual(rep.metrics["total_return"], saved["metrics"]["total_return"])
                self.assertEqual(rep.metrics["sharpe_ratio"], saved["metrics"]["sharpe_ratio"])
            finally:
                client.close()
                if iso_app.state.job_manager is not None:
                    iso_app.state.job_manager.shutdown(wait=True)
                if iso_app.state.history_store is not None:
                    iso_app.state.history_store.close()

    def test_nested_and_top_level_input_manifest_pin_equivalence_and_replay(self):
        import time
        from fastapi.testclient import TestClient
        from pydantic import ValidationError
        from schemas import BacktestConfigRequest, ParameterSweepRequest, WalkForwardRequest
        import app as fastapi_app_mod

        fake_mid = "a" * 64
        fake_mid_b = "b" * 64
        sw_axes = {
            "x_axis": {"name": "entry_threshold", "type": "number", "min": 0.45, "max": 0.65, "steps": 2},
            "y_axis": {"name": "exit_threshold", "type": "number", "min": 0.20, "max": 0.40, "steps": 2},
        }

        # 1. Schema & model_dump()/revalidation equivalence across BacktestConfigRequest, ParameterSweepRequest, WalkForwardRequest
        for cls, extra in (
            (BacktestConfigRequest, {}),
            (ParameterSweepRequest, sw_axes),
            (WalkForwardRequest, {"purge_gap": 7}),
        ):
            with self.subTest(schema=cls.__name__):
                r_top = cls(strategy="PureMLStrategy", input_manifest_id=fake_mid, params={}, **extra)
                r_nest = cls(strategy="PureMLStrategy", params={"input_manifest_id": fake_mid}, **extra)
                d_top = r_top.model_dump()
                d_nest = r_nest.model_dump()
                for field in ("dataset_id", "interval", "adjustment", "session_type", "fundamental_lag_days"):
                    self.assertIsNone(d_top[field])
                    self.assertIsNone(d_nest[field])
                self.assertEqual(d_top["input_manifest_id"], fake_mid)
                self.assertEqual(d_nest["input_manifest_id"], fake_mid)
                self.assertNotIn("fundamental_lag_days", d_top["params"])
                self.assertNotIn("fundamental_lag_days", d_nest["params"])
                # Revalidation of model_dump() stays idempotent and preserves None identity/lag
                rv_top = cls.model_validate(d_top).model_dump()
                rv_nest = cls.model_validate(d_nest).model_dump()
                for field in ("dataset_id", "interval", "adjustment", "session_type", "fundamental_lag_days", "input_manifest_id"):
                    self.assertEqual(rv_top[field], d_top[field])
                    self.assertEqual(rv_nest[field], d_nest[field])
                self.assertNotIn("fundamental_lag_days", rv_top["params"])
                self.assertNotIn("fundamental_lag_days", rv_nest["params"])

                # Explicit non-default fundamental_lag_days=30 preserved & revalidates identically
                rl_top = cls(strategy="PureMLStrategy", input_manifest_id=fake_mid, fundamental_lag_days=30, params={}, **extra)
                rl_nest = cls(strategy="PureMLStrategy", params={"input_manifest_id": fake_mid, "fundamental_lag_days": 30}, **extra)
                self.assertEqual(rl_top.model_dump()["fundamental_lag_days"], 30)
                self.assertEqual(rl_nest.model_dump()["fundamental_lag_days"], 30)
                self.assertEqual(rl_top.model_dump()["params"]["fundamental_lag_days"], 30)
                self.assertEqual(rl_nest.model_dump()["params"]["fundamental_lag_days"], 30)
                self.assertEqual(cls.model_validate(rl_top.model_dump()).fundamental_lag_days, 30)
                self.assertEqual(cls.model_validate(rl_nest.model_dump()).fundamental_lag_days, 30)

                # Negative schema checks
                for bad in (
                    {"dataset_id": None, "params": {}},
                    {"dataset_id": None, "params": {"input_manifest_id": None}},
                    {"params": {"input_manifest_id": "bad"}},
                    {"input_manifest_id": fake_mid, "params": {"input_manifest_id": fake_mid_b}},
                    {"params": {"input_manifest_id": fake_mid}, "force_refresh": True},
                    {"params": {"input_manifest_id": fake_mid, "force_refresh": True}},
                    {"params": {"split_policy": "legacy_v1"}},
                ):
                    with self.assertRaises(ValidationError, msg=f"{cls.__name__} accepted {bad}"):
                        cls(strategy="PureMLStrategy", **bad, **extra)

        # 2. Offline non-SPY (NASDAQ:AAPL) replay after pointer refresh v1 -> v2 with non-default fundamental_lag_days=30
        df_v1 = to_session_frame(_make_daily_ohlcv(560, seed=67), start="2020-01-02")
        df_v2 = df_v1.copy()
        df_v2[["Open", "High", "Low", "Close"]] *= 2.5
        sp_v1 = df_v1.copy()
        sp_v1[["Open", "High", "Low", "Close"]] *= 1.12
        funds = {"NASDAQ:AAPL": _make_equity_fundamentals(start_date="2020-03-31", n_quarters=16)}
        cal = _make_calendar_df(start_date="2020-01-10", n_events=55)

        with tempfile.TemporaryDirectory(prefix="qb_p4_b1_") as td:
            root = Path(td)
            cache_root = root / "tv_cache"
            cache_v1 = make_stub_cache(
                cache_root,
                {"NASDAQ:AAPL": df_v1, "AMEX:SPY": df_v1},
                split_frames={"NASDAQ:AAPL": sp_v1},
                fundamentals=funds,
                calendar_df=cal,
            )
            s_d = df_v1.index.min().strftime("%Y-%m-%d")
            e_d = df_v1.index.max().strftime("%Y-%m-%d")
            init_cfg = {
                "dataset_id": "NASDAQ:AAPL",
                "strategy": "PureMLStrategy",
                "start_date": s_d,
                "end_date": e_d,
                "params": {
                    "model_type": "logistic_regression",
                    "feature_set": "full_quant",
                    "split_policy": "purged_v2",
                    "fundamental_lag_days": 30,
                    "n_epochs": 120,
                },
            }
            r_init = engine.run_backtest(init_cfg, cache=cache_v1)
            mid_v1 = r_init.metadata["data_provenance"]["input_manifest_id"]
            self.assertIsNotNone(mid_v1)
            self.assertEqual(r_init.ml_diagnostics["fundamental_lag_days"], 30)
            self.assertEqual(r_init.ml_diagnostics["effective_feature_set"], "full_quant")

            sw_v1 = sweep.run_parameter_sweep({**init_cfg, **sw_axes}, cache=cache_v1)
            wfa_v1 = walk_forward.run_walk_forward_analysis({**init_cfg, "n_folds": 3, "train_ratio": 0.50, "purge_gap": 5}, cache=cache_v1)

            # Advance active cache pointer to v2 (2.5x prices)
            cache_v2 = make_stub_cache(
                cache_root,
                {"NASDAQ:AAPL": df_v2, "AMEX:SPY": df_v1},
                split_frames={"NASDAQ:AAPL": sp_v1},
                fundamentals=funds,
                calendar_df=cal,
            )
            cache_v2.get_ohlcv("NASDAQ:AAPL", interval="1D", start_date=s_d, end_date=e_d, force_refresh=True)

            off_cache = tv_cache.MarketDataCache(cache_root=cache_root, provider=None)
            iso_app = fastapi_app_mod.create_app(db_path=root / "runs.db", cache_root=cache_root, cache=off_cache)
            client = TestClient(iso_app)

            def _wait_job(jid: str) -> dict:
                for _ in range(160):
                    st = client.get(f"/api/runs/{jid}").json()
                    if st["status"] in ("completed", "failed"):
                        self.assertEqual(st["status"], "completed", st)
                        return st
                    time.sleep(0.05)
                self.fail(f"Job {jid} timed out")

            try:
                base_replay_params = {"model_type": "logistic_regression", "feature_set": "full_quant", "n_epochs": 120}

                # (a) Direct engine replay with omitted identity & lag
                r_dir_top = engine.run_backtest(
                    {"strategy": "PureMLStrategy", "input_manifest_id": mid_v1, "params": dict(base_replay_params)},
                    cache=off_cache,
                )
                r_dir_nest = engine.run_backtest(
                    {"strategy": "PureMLStrategy", "params": {**base_replay_params, "input_manifest_id": mid_v1}},
                    cache=off_cache,
                )
                self.assertEqual(r_dir_top.metrics["total_return"], r_init.metrics["total_return"])
                self.assertEqual(r_dir_nest.metrics["total_return"], r_init.metrics["total_return"])
                self.assertEqual(r_dir_nest.ml_diagnostics["fundamental_lag_days"], 30)

                # (b) Sync /api/backtest: top-level vs nested pin (no dataset_id, interval, adjustment, session_type, dates, lag)
                bt_top = client.post("/api/backtest", json={"strategy": "PureMLStrategy", "input_manifest_id": mid_v1, "params": dict(base_replay_params)})
                bt_nest = client.post("/api/backtest", json={"strategy": "PureMLStrategy", "params": {**base_replay_params, "input_manifest_id": mid_v1}})
                self.assertEqual(bt_top.status_code, 200, bt_top.text)
                self.assertEqual(bt_nest.status_code, 200, bt_nest.text)
                for resp in (bt_top.json(), bt_nest.json()):
                    self.assertEqual(resp["metrics"]["total_return"], r_init.metrics["total_return"])
                    self.assertEqual(resp["metadata"]["data_provenance"]["snapshot_sha256"], r_init.metadata["data_provenance"]["snapshot_sha256"])
                    self.assertEqual(resp["ml_diagnostics"]["fundamental_lag_days"], 30)
                    self.assertEqual(resp["ml_diagnostics"]["effective_feature_set"], "full_quant")

                # (c) Async /api/runs + /api/history: top-level vs nested pin
                job_top_id = client.post("/api/runs", json={"strategy": "PureMLStrategy", "save_to_history": True, "input_manifest_id": mid_v1, "params": dict(base_replay_params)}).json()["run_id"]
                job_nest_id = client.post("/api/runs", json={"strategy": "PureMLStrategy", "save_to_history": True, "params": {**base_replay_params, "input_manifest_id": mid_v1}}).json()["run_id"]
                j_top, j_nest = _wait_job(job_top_id), _wait_job(job_nest_id)
                hist_map = {h["run_id"]: h for h in client.get("/api/history").json()["runs"]}
                for jid, jdata in ((job_top_id, j_top), (job_nest_id, j_nest)):
                    self.assertEqual(jdata["result"]["metrics"]["total_return"], r_init.metrics["total_return"])
                    self.assertEqual(jdata["result"]["ml_diagnostics"]["fundamental_lag_days"], 30)
                    self.assertEqual(hist_map[jid]["metrics"]["total_return"], r_init.metrics["total_return"])
                    self.assertEqual(hist_map[jid]["dataset_id"], "NASDAQ:AAPL")
                    self.assertEqual(hist_map[jid]["config"]["fundamental_lag_days"], 30)

                # (d) Sweep /api/sweeps: top-level vs nested pin
                sw_top_id = client.post("/api/sweeps", json={"strategy": "PureMLStrategy", "input_manifest_id": mid_v1, "params": dict(base_replay_params), **sw_axes}).json()["run_id"]
                sw_nest_id = client.post("/api/sweeps", json={"strategy": "PureMLStrategy", "params": {**base_replay_params, "input_manifest_id": mid_v1}, **sw_axes}).json()["run_id"]
                sw_top_res = _wait_job(sw_top_id)["result"]
                sw_nest_res = _wait_job(sw_nest_id)["result"]
                for sr in (sw_top_res, sw_nest_res):
                    self.assertEqual(sr["cells"], sw_v1["cells"])
                    self.assertEqual(sr["metadata"]["data_provenance"]["snapshot_sha256"], sw_v1["metadata"]["data_provenance"]["snapshot_sha256"])
                    self.assertEqual(sr["metadata"]["base_params"]["fundamental_lag_days"], 30)

                # (e) Walk-Forward /api/wfa: top-level vs nested pin
                wfa_extra = {"n_folds": 3, "train_ratio": 0.50, "purge_gap": 5}
                wfa_top_id = client.post("/api/wfa", json={"strategy": "PureMLStrategy", "input_manifest_id": mid_v1, "params": dict(base_replay_params), **wfa_extra}).json()["run_id"]
                wfa_nest_id = client.post("/api/wfa", json={"strategy": "PureMLStrategy", "params": {**base_replay_params, "input_manifest_id": mid_v1}, **wfa_extra}).json()["run_id"]
                wfa_top_res = _wait_job(wfa_top_id)["result"]
                wfa_nest_res = _wait_job(wfa_nest_id)["result"]
                for wr in (wfa_top_res, wfa_nest_res):
                    self.assertEqual(wr["stitched_metrics"]["total_return"], wfa_v1["stitched_metrics"]["total_return"])
                    self.assertEqual(wr["metadata"]["data_provenance"]["snapshot_sha256"], wfa_v1["metadata"]["data_provenance"]["snapshot_sha256"])
                    self.assertEqual(wr["metadata"]["fundamental_lag_days"], 30)

                # (f) Negative offline API cases with nested params.input_manifest_id (zero jobs/history added!)
                jobs_before = len(client.get("/api/jobs").json()["jobs"])
                hist_before = len(client.get("/api/history").json()["runs"])
                mismatch_patches = [
                    {"dataset_id": "AMEX:SPY"},
                    {"interval": "1h"},
                    {"adjustment": "splits"},
                    {"session_type": "extended"},
                    {"fundamental_lag_days": 10},
                ]
                endpoints = [
                    ("/api/backtest", {}),
                    ("/api/runs", {}),
                    ("/api/sweeps", sw_axes),
                    ("/api/wfa", wfa_extra),
                ]
                for ep, ep_extra in endpoints:
                    for patch_body in mismatch_patches:
                        r_err = client.post(ep, json={"strategy": "PureMLStrategy", **patch_body, "params": {**base_replay_params, "input_manifest_id": mid_v1}, **ep_extra})
                        self.assertEqual(r_err.status_code, 409, f"{ep} {patch_body} -> {r_err.status_code} {r_err.text}")
                    # Nested lag mismatch
                    r_nlag = client.post(ep, json={"strategy": "PureMLStrategy", "params": {**base_replay_params, "input_manifest_id": mid_v1, "fundamental_lag_days": 10}, **ep_extra})
                    self.assertEqual(r_nlag.status_code, 409, f"{ep} nested lag -> {r_nlag.status_code} {r_nlag.text}")
                    # Non-existent 64-hex nested manifest -> 404
                    r_404 = client.post(ep, json={"strategy": "PureMLStrategy", "params": {**base_replay_params, "input_manifest_id": "0" * 64}, **ep_extra})
                    self.assertEqual(r_404.status_code, 404, f"{ep} 404 -> {r_404.status_code} {r_404.text}")

                self.assertEqual(len(client.get("/api/jobs").json()["jobs"]), jobs_before)
                self.assertEqual(len(client.get("/api/history").json()["runs"]), hist_before)
            finally:
                client.close()
                if iso_app.state.job_manager is not None:
                    iso_app.state.job_manager.shutdown(wait=True)
                if iso_app.state.history_store is not None:
                    iso_app.state.history_store.close()

    def test_sync_strips_nested_replay_pins_preserving_conflict_and_replay_contracts(self):
        import json as _json
        import sqlite3
        import time
        from fastapi.testclient import TestClient
        from pydantic import ValidationError
        from schemas import BacktestConfigRequest, ParameterSweepRequest, WalkForwardRequest
        import app as fastapi_app_mod

        fake_a = "a" * 64
        fake_b = "b" * 64
        pin_keys = (
            "snapshot_sha256",
            "replay_manifest_id",
            "input_manifest_id",
            "expected_dataset_version",
            "cache_only",
            "force_refresh",
        )
        sw_axes = {
            "x_axis": {"name": "entry_threshold", "type": "number", "min": 0.45, "max": 0.65, "steps": 2},
            "y_axis": {"name": "exit_threshold", "type": "number", "min": 0.20, "max": 0.40, "steps": 2},
        }

        for cls, extra in (
            (BacktestConfigRequest, {}),
            (ParameterSweepRequest, sw_axes),
            (WalkForwardRequest, {"purge_gap": 7}),
        ):
            with self.subTest(schema=cls.__name__):
                r_top = cls(strategy="PureMLStrategy", input_manifest_id=fake_a, params={}, **extra)
                r_nest = cls(
                    strategy="PureMLStrategy",
                    params={
                        "input_manifest_id": fake_a,
                        "snapshot_sha256": fake_b,
                        "replay_manifest_id": fake_a,
                        "expected_dataset_version": 2,
                        "cache_only": True,
                        "force_refresh": False,
                        "target_horizon": 7,
                    },
                    **extra,
                )
                d_top = r_top.model_dump()
                d_nest = r_nest.model_dump()
                self.assertEqual(d_top["input_manifest_id"], fake_a)
                self.assertEqual(d_nest["input_manifest_id"], fake_a)
                self.assertEqual(d_nest["snapshot_sha256"], fake_b)
                self.assertEqual(d_nest["replay_manifest_id"], fake_a)
                self.assertEqual(d_nest["expected_dataset_version"], 2)
                self.assertTrue(d_nest["cache_only"])
                self.assertFalse(d_nest["force_refresh"])
                self.assertEqual(d_nest["prediction_horizon_bars"], 7)
                for pk in (*pin_keys, "target_horizon", "sweep_eval_split"):
                    self.assertNotIn(pk, d_top["params"])
                    self.assertNotIn(pk, d_nest["params"])
                # Revalidation stays 100% idempotent
                self.assertEqual(cls.model_validate(d_nest).model_dump(), d_nest)

                # Carbon repros #1, #2, #3: model_dump() round-trip unpin / cache_only toggle / pinned replay after nested force_refresh
                a = cls(strategy="PureMLStrategy", params={"input_manifest_id": fake_a}, **extra).model_dump()
                for pk in (*pin_keys, "target_horizon", "sweep_eval_split"):
                    self.assertNotIn(pk, a["params"])
                a.update(
                    dataset_id="NASDAQ:AAPL",
                    interval="1D",
                    force_refresh=True,
                    cache_only=False,
                    input_manifest_id=None,
                    replay_manifest_id=None,
                    snapshot_sha256=None,
                    expected_dataset_version=None,
                )
                a_val = cls.model_validate(a)
                self.assertTrue(a_val.force_refresh)
                self.assertFalse(a_val.cache_only)
                self.assertIsNone(a_val.input_manifest_id)

                b = cls(strategy="PureMLStrategy", params={"cache_only": True}, **extra).model_dump()
                b.update(cache_only=False)
                b_val = cls.model_validate(b)
                self.assertFalse(b_val.cache_only)

                c = cls(strategy="PureMLStrategy", params={"force_refresh": True}, **extra).model_dump()
                c.update(force_refresh=False, cache_only=True, snapshot_sha256=fake_b, replay_manifest_id=fake_a)
                c_val = cls.model_validate(c)
                self.assertFalse(c_val.force_refresh)
                self.assertTrue(c_val.cache_only)
                self.assertEqual(c_val.snapshot_sha256, fake_b)
                self.assertEqual(c_val.replay_manifest_id, fake_a)

                # Explicit top-level None vs non-None nested pin MUST raise ValidationError (no silent resurrection)
                for null_pin, null_val in (
                    ("input_manifest_id", fake_a),
                    ("snapshot_sha256", fake_b),
                    ("replay_manifest_id", fake_a),
                    ("expected_dataset_version", 2),
                ):
                    with self.assertRaises(ValidationError, msg=f"{cls.__name__} resurrected nested {null_pin}"):
                        cls(
                            dataset_id="NASDAQ:AAPL",
                            strategy="PureMLStrategy",
                            **{null_pin: None},
                            params={null_pin: null_val},
                            **extra,
                        )
                    with self.assertRaises(ValueError):
                        engine._extract_phase4_ml_settings(
                            {null_pin: None}, {null_pin: null_val}
                        )

                # Backend conflict rejections MUST remain fully intact
                for bad in (
                    {"params": {"input_manifest_id": fake_a}, "force_refresh": True},
                    {"input_manifest_id": fake_a, "params": {"input_manifest_id": fake_b}},
                    {"params": {"cache_only": True}, "force_refresh": True},
                    {"feature_set": "full_quant", "params": {"feature_set": "basic"}},
                    {"prediction_horizon_bars": 5, "params": {"target_horizon": 9}},
                    {"params": {"split_policy": "legacy_v1"}},
                ):
                    with self.assertRaises(ValidationError, msg=f"{cls.__name__} accepted {bad}"):
                        cls(strategy="PureMLStrategy", **bad, **extra)

        # Confirm ParameterSweepRequest strips nested sweep_eval_split from params too
        sw_nested = ParameterSweepRequest(
            strategy="PureMLStrategy",
            params={"sweep_eval_split": "test", "input_manifest_id": fake_a},
            **sw_axes,
        ).model_dump()
        self.assertEqual(sw_nested["sweep_eval_split"], "test")
        self.assertNotIn("sweep_eval_split", sw_nested["params"])
        self.assertNotIn("input_manifest_id", sw_nested["params"])

        # Persisted /api/runs with nested input_manifest_id stores ZERO nested pins in SQLite config_json["params"],
        # while legacy DB records containing nested pins remain readable by RunHistoryStore!
        df = to_session_frame(_make_daily_ohlcv(560, seed=73), start="2020-01-02")
        sp_df = df.copy()
        sp_df[["Open", "High", "Low", "Close"]] *= 1.09
        funds = {"NASDAQ:AAPL": _make_equity_fundamentals(start_date="2020-03-31", n_quarters=16)}
        cal = _make_calendar_df(start_date="2020-01-10", n_events=55)
        with tempfile.TemporaryDirectory(prefix="qb_p4r_pins_") as td:
            root = Path(td)
            cache = make_stub_cache(
                root / "tv_cache",
                {"NASDAQ:AAPL": df},
                split_frames={"NASDAQ:AAPL": sp_df},
                fundamentals=funds,
                calendar_df=cal,
            )
            s_d = df.index.min().strftime("%Y-%m-%d")
            e_d = df.index.max().strftime("%Y-%m-%d")
            init = engine.run_backtest(
                {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "start_date": s_d,
                    "end_date": e_d,
                    "params": {"model_type": "logistic_regression", "feature_set": "full_quant", "n_epochs": 100},
                },
                cache=cache,
            )
            mid = init.metadata["data_provenance"]["input_manifest_id"]
            db_path = root / "runs.db"
            iso_app = fastapi_app_mod.create_app(db_path=db_path, cache_root=root / "tv_cache", cache=cache)
            client = TestClient(iso_app)
            try:
                r = client.post(
                    "/api/runs",
                    json={
                        "strategy": "PureMLStrategy",
                        "save_to_history": True,
                        "params": {
                            "model_type": "logistic_regression",
                            "feature_set": "full_quant",
                            "input_manifest_id": mid,
                            "n_epochs": 100,
                        },
                    },
                )
                self.assertEqual(r.status_code, 200, r.text)
                rid = r.json()["run_id"]
                for _ in range(160):
                    st = client.get(f"/api/runs/{rid}").json()
                    if st["status"] in ("completed", "failed"):
                        self.assertEqual(st["status"], "completed", st)
                        break
                    time.sleep(0.05)
                saved = client.get(f"/api/history/{rid}").json()
                self.assertEqual(saved["config"]["input_manifest_id"], mid)
                for pk in (*pin_keys, "target_horizon", "sweep_eval_split"):
                    self.assertNotIn(pk, saved["config"]["params"])

                # Sweep metadata.base_params also contains ZERO nested pin/transport/alias keys
                sw_res = sweep.run_parameter_sweep(
                    {
                        "strategy": "PureMLStrategy",
                        "params": {
                            "model_type": "logistic_regression",
                            "feature_set": "full_quant",
                            "input_manifest_id": mid,
                            "sweep_eval_split": "val_tune",
                            "cache_only": True,
                            "force_refresh": False,
                            "target_horizon": 5,
                            "n_epochs": 100,
                        },
                        **sw_axes,
                    },
                    cache=cache,
                )
                for pk in (*pin_keys, "target_horizon", "sweep_eval_split"):
                    self.assertNotIn(pk, sw_res["metadata"]["base_params"])

                # Simulate an old saved record with nested pins inside SQLite config_json and verify RunHistoryStore still reads it cleanly
                con = sqlite3.connect(str(db_path))
                try:
                    raw_cfg = _json.loads(con.execute("SELECT config_json FROM runs WHERE run_id = ?", (rid,)).fetchone()[0])
                    raw_cfg["params"]["input_manifest_id"] = mid
                    raw_cfg["params"]["cache_only"] = True
                    raw_cfg["params"]["force_refresh"] = False
                    raw_cfg["params"]["target_horizon"] = 5
                    con.execute("UPDATE runs SET config_json = ? WHERE run_id = ?", (_json.dumps(raw_cfg), rid))
                    con.commit()
                finally:
                    con.close()
                reloaded = client.get(f"/api/history/{rid}").json()
                self.assertEqual(reloaded["config"]["params"]["input_manifest_id"], mid)
                self.assertTrue(reloaded["config"]["params"]["cache_only"])
            finally:
                client.close()
                if iso_app.state.job_manager is not None:
                    iso_app.state.job_manager.shutdown(wait=True)
                if iso_app.state.history_store is not None:
                    iso_app.state.history_store.close()


class TestSection94IndependentPerturbationMatrix(unittest.TestCase):
    """Mandatory plan §9.4 independent Val, Tune, and Sealed Test perturbations across ALL 7 split/eval paths."""

    def _base_equity_inputs(self, n: int = 900, seed: int = 19):
        df = _make_daily_ohlcv(n, seed=seed)
        funds = _make_equity_fundamentals(start_date="2020-03-31", n_quarters=16)
        cal = _make_calendar_df(start_date="2020-01-10", n_events=60)
        return df, cal, funds

    def _make_pipe(self, df, cal, funds, *, feature_set="full_quant", **kwargs):
        return Pipeline(
            df.copy(), ticker="NASDAQ:AAPL", feature_set=feature_set,
            trading_currency="USD", statement_currency="USD",
            calendar_df=cal.copy(), fundamental_series={k: v.copy() for k, v in funds.items()},
            split_adjusted_close=df["Close"].copy(), **kwargs,
        )

    def test_path1_train_test_sealed_test_perturbation_logreg_and_rf(self):
        from LogisticRegression import LogisticRegression
        from ensemble_models import TreeRegimeClassifier

        df, cal, funds = self._base_equity_inputs()
        p_a = self._make_pipe(df, cal, funds)
        p_a.clean_and_prepare()
        X_tr_a, X_te_a, y_tr_a, y_te_a = p_a.train_test_split_scale(0.8)

        df_m, cal_m, funds_m = _perturb_window(df, cal, funds, p_a.test_df.index[0])
        _assert_perturbed_interval(
            df, df_m, cal, cal_m, funds, funds_m,
            p_a.test_df.index[0],
            expected_first_ts=df.index[df.index >= p_a.test_df.index[0]][0],
            expected_last_ts=df.index[-1],
            require_cal_changed=True,
            require_funds_changed=True,
        )
        p_b = self._make_pipe(df_m, cal_m, funds_m)
        p_b.clean_and_prepare()
        X_tr_b, X_te_b, y_tr_b, y_te_b = p_b.train_test_split_scale(0.8)

        # Ensure perturbation was non-vacuous
        self.assertFalse(np.array_equal(y_te_a, y_te_b))
        # Exact Train/transform invariance
        np.testing.assert_array_equal(X_tr_a, X_tr_b)
        np.testing.assert_array_equal(y_tr_a, y_tr_b)
        _assert_transform_states_equal(p_a.fitted_transform_state, p_b.fitted_transform_state)

        lr_a = LogisticRegression(learning_rate=0.05, n_epochs=120, class_weight="balanced")
        lr_a.fit(X_tr_a, y_tr_a)
        lr_b = LogisticRegression(learning_rate=0.05, n_epochs=120, class_weight="balanced")
        lr_b.fit(X_tr_b, y_tr_b)
        np.testing.assert_array_equal(lr_a.w, lr_b.w)

        rf_a = TreeRegimeClassifier("random_forest", n_estimators=20, max_depth=4, random_state=42)
        rf_a.fit(X_tr_a, y_tr_a)
        rf_b = TreeRegimeClassifier("random_forest", n_estimators=20, max_depth=4, random_state=42)
        rf_b.fit(X_tr_b, y_tr_b)
        np.testing.assert_array_equal(rf_a.predict_proba(X_tr_a), rf_b.predict_proba(X_tr_b))

    def test_path2_train_val_test_independent_val_and_sealed_test_lstm_xgb_ensemble(self):
        from ensemble_models import SoftVotingRegimeEnsemble, TreeRegimeClassifier
        from torch_models import DeepRegimeClassifier

        df, cal, funds = self._base_equity_inputs()
        seq_len = 12
        p_a = self._make_pipe(df, cal, funds)
        p_a.clean_and_prepare()
        X_tr_a, X_va_a, X_te_a, y_tr_a, y_va_a, y_te_a = p_a.train_val_test_split_scale(0.65, 0.15)
        va_ctx_a = p_a.get_partition_prior_context("val", seq_len)
        te_ctx_a = p_a.get_partition_prior_context("test", seq_len)

        # (A) Independent Val-only perturbation strictly inside [val.index[0], test.index[0])
        df_v, cal_v, funds_v = _perturb_window(df, cal, funds, p_a.val_df.index[0], p_a.test_df.index[0])
        _assert_perturbed_interval(
            df, df_v, cal, cal_v, funds, funds_v,
            p_a.val_df.index[0], p_a.test_df.index[0],
            expected_first_ts=df.index[df.index >= p_a.val_df.index[0]][0],
            expected_last_ts=df.index[df.index < p_a.test_df.index[0]][-1],
            require_cal_changed=True,
            require_funds_changed=True,
        )
        p_v = self._make_pipe(df_v, cal_v, funds_v)
        p_v.clean_and_prepare()
        X_tr_v, X_va_v, _, y_tr_v, y_va_v, _ = p_v.train_val_test_split_scale(0.65, 0.15)
        va_ctx_v = p_v.get_partition_prior_context("val", seq_len)
        self.assertFalse(np.array_equal(y_va_a, y_va_v))
        np.testing.assert_array_equal(X_tr_a, X_tr_v)
        np.testing.assert_array_equal(y_tr_a, y_tr_v)
        _assert_transform_states_equal(p_a.fitted_transform_state, p_v.fitted_transform_state)

        # (B) Independent Sealed Test perturbation strictly inside [test.index[0], None)
        df_t, cal_t, funds_t = _perturb_window(df, cal, funds, p_a.test_df.index[0])
        _assert_perturbed_interval(
            df, df_t, cal, cal_t, funds, funds_t,
            p_a.test_df.index[0],
            expected_first_ts=df.index[df.index >= p_a.test_df.index[0]][0],
            expected_last_ts=df.index[-1],
            require_cal_changed=True,
            require_funds_changed=True,
        )
        p_t = self._make_pipe(df_t, cal_t, funds_t)
        p_t.clean_and_prepare()
        X_tr_t, X_va_t, X_te_t, y_tr_t, y_va_t, y_te_t = p_t.train_val_test_split_scale(0.65, 0.15)
        va_ctx_t = p_t.get_partition_prior_context("val", seq_len)
        te_ctx_t = p_t.get_partition_prior_context("test", seq_len)

        self.assertFalse(np.array_equal(y_te_a, y_te_t))
        np.testing.assert_array_equal(X_tr_a, X_tr_t)
        np.testing.assert_array_equal(X_va_a, X_va_t)
        np.testing.assert_array_equal(y_tr_a, y_tr_t)
        np.testing.assert_array_equal(y_va_a, y_va_t)
        np.testing.assert_array_equal(va_ctx_a, va_ctx_t)
        np.testing.assert_array_equal(te_ctx_a, te_ctx_t)
        _assert_transform_states_equal(p_a.fitted_transform_state, p_t.fitted_transform_state)

        # LSTM weights + early-stopping val_loss_history change on Val mutation (non-vacuous),
        # and remain bit-identical under Sealed Test mutation
        tr_sa, tr_ya = Pipeline.create_sequences(X_tr_a, y_tr_a, seq_len=seq_len)
        va_sa, va_ya = Pipeline.create_sequences(X_va_a, y_va_a, seq_len=seq_len, prev_features_2d=va_ctx_a)
        tr_sv, tr_yv = Pipeline.create_sequences(X_tr_v, y_tr_v, seq_len=seq_len)
        va_sv, va_yv = Pipeline.create_sequences(X_va_v, y_va_v, seq_len=seq_len, prev_features_2d=va_ctx_v)
        tr_st, tr_yt = Pipeline.create_sequences(X_tr_t, y_tr_t, seq_len=seq_len)
        va_st, va_yt = Pipeline.create_sequences(X_va_t, y_va_t, seq_len=seq_len, prev_features_2d=va_ctx_t)
        lstm_a = DeepRegimeClassifier("lstm", input_dim=X_tr_a.shape[1], seq_len=seq_len, hidden_dim=16, n_epochs=4, patience=3, random_state=42)
        lstm_a.fit(tr_sa, tr_ya, X_val=va_sa, y_val=va_ya)
        lstm_v = DeepRegimeClassifier("lstm", input_dim=X_tr_v.shape[1], seq_len=seq_len, hidden_dim=16, n_epochs=4, patience=3, random_state=42)
        lstm_v.fit(tr_sv, tr_yv, X_val=va_sv, y_val=va_yv)
        lstm_t = DeepRegimeClassifier("lstm", input_dim=X_tr_t.shape[1], seq_len=seq_len, hidden_dim=16, n_epochs=4, patience=3, random_state=42)
        lstm_t.fit(tr_st, tr_yt, X_val=va_st, y_val=va_yt)
        self.assertNotEqual(lstm_a.val_loss_history, lstm_v.val_loss_history)
        self.assertEqual(lstm_a.val_loss_history, lstm_t.val_loss_history)
        _torch_state_equal(lstm_a, lstm_t)

        # XGBoost booster predictions bit-identical under Sealed Test mutation
        xgb_a = TreeRegimeClassifier("xgboost", n_estimators=20, max_depth=3, patience=5, random_state=42).fit(X_tr_a, y_tr_a, X_val=X_va_a, y_val=y_va_a)
        xgb_t = TreeRegimeClassifier("xgboost", n_estimators=20, max_depth=3, patience=5, random_state=42).fit(X_tr_t, y_tr_t, X_val=X_va_t, y_val=y_va_t)
        self.assertEqual(xgb_a.val_loss_history, xgb_t.val_loss_history)
        np.testing.assert_array_equal(xgb_a.predict_proba(X_va_a), xgb_t.predict_proba(X_va_t))

        # SoftVotingRegimeEnsemble val_auc weights change on Val mutation (non-vacuous)
        # and stay bit-identical under Sealed Test mutation
        ens_a = SoftVotingRegimeEnsemble(["lstm", "logistic_regression"], weighting="val_auc").fit_members(
            X_tr_a, y_tr_a, X_va_a, y_va_a, params={"seq_len": seq_len, "torch_epochs": 3, "patience": 2, "n_epochs": 80, "random_state": 42}, val_prev_ctx=va_ctx_a
        )
        ens_v = SoftVotingRegimeEnsemble(["lstm", "logistic_regression"], weighting="val_auc").fit_members(
            X_tr_v, y_tr_v, X_va_v, y_va_v, params={"seq_len": seq_len, "torch_epochs": 3, "patience": 2, "n_epochs": 80, "random_state": 42}, val_prev_ctx=va_ctx_v
        )
        ens_t = SoftVotingRegimeEnsemble(["lstm", "logistic_regression"], weighting="val_auc").fit_members(
            X_tr_t, y_tr_t, X_va_t, y_va_t, params={"seq_len": seq_len, "torch_epochs": 3, "patience": 2, "n_epochs": 80, "random_state": 42}, val_prev_ctx=va_ctx_t
        )
        self.assertNotEqual(
            [m["val_auc"] for m in ens_a.fitted_members],
            [m["val_auc"] for m in ens_v.fitted_members],
        )
        for ma, mt in zip(ens_a.fitted_members, ens_t.fitted_members):
            self.assertEqual(ma["val_auc"], mt["val_auc"])
            self.assertEqual(ma["weight"], mt["weight"])
        np.testing.assert_array_equal(ens_a.predict_proba(X_va_a, prev_ctx_2d=va_ctx_a), ens_t.predict_proba(X_va_t, prev_ctx_2d=va_ctx_t))

    def test_path3_four_way_hpo_independent_val_tune_and_sealed_test(self):
        df, cal, funds = self._base_equity_inputs()
        max_seq = 30
        p_a = self._make_pipe(df, cal, funds)
        p_a.clean_and_prepare()
        X_tr_a, X_va_a, X_tu_a, X_te_a, y_tr_a, y_va_a, y_tu_a, y_te_a = p_a.train_val_tune_test_split_scale(0.55, 0.12, 0.13)
        v_ctx_a = p_a.get_partition_prior_context("val", max_seq)
        tu_ctx_a = p_a.get_partition_prior_context("tune", max_seq)

        # (A) Val-only perturbation strictly inside [val.index[0], tune.index[0]) -> Train & transform state invariant
        df_v, cal_v, funds_v = _perturb_window(df, cal, funds, p_a.val_df.index[0], p_a.tune_df.index[0])
        _assert_perturbed_interval(
            df, df_v, cal, cal_v, funds, funds_v,
            p_a.val_df.index[0], p_a.tune_df.index[0],
            expected_first_ts=df.index[df.index >= p_a.val_df.index[0]][0],
            expected_last_ts=df.index[df.index < p_a.tune_df.index[0]][-1],
            require_cal_changed=True,
            require_funds_changed=True,
        )
        p_v = self._make_pipe(df_v, cal_v, funds_v)
        p_v.clean_and_prepare()
        X_tr_v, _, _, _, y_tr_v, y_va_v, *_ = p_v.train_val_tune_test_split_scale(0.55, 0.12, 0.13)
        self.assertFalse(np.array_equal(y_va_a, y_va_v))
        np.testing.assert_array_equal(X_tr_a, X_tr_v)
        np.testing.assert_array_equal(y_tr_a, y_tr_v)
        _assert_transform_states_equal(p_a.fitted_transform_state, p_v.fitted_transform_state)

        # (B) Tune-only perturbation strictly inside [tune.index[0], test.index[0]) -> Train/Val/transforms + fixed Trial 1 early-stopping & weights invariant; Tune score changes!
        df_tu, cal_tu, funds_tu = _perturb_window(df, cal, funds, p_a.tune_df.index[0], p_a.test_df.index[0])
        _assert_perturbed_interval(
            df, df_tu, cal, cal_tu, funds, funds_tu,
            p_a.tune_df.index[0], p_a.test_df.index[0],
            expected_first_ts=df.index[df.index >= p_a.tune_df.index[0]][0],
            expected_last_ts=df.index[df.index < p_a.test_df.index[0]][-1],
            require_cal_changed=True,
            require_funds_changed=True,
        )
        p_tu = self._make_pipe(df_tu, cal_tu, funds_tu)
        p_tu.clean_and_prepare()
        X_tr_tu, X_va_tu, X_tu_tu, X_te_tu, y_tr_tu, y_va_tu, y_tu_tu, y_te_tu_chk = p_tu.train_val_tune_test_split_scale(0.55, 0.12, 0.13)
        v_ctx_tu = p_tu.get_partition_prior_context("val", max_seq)
        tu_ctx_tu = p_tu.get_partition_prior_context("tune", max_seq)
        self.assertFalse(np.array_equal(y_tu_a, y_tu_tu))
        np.testing.assert_array_equal(X_tr_a, X_tr_tu)
        np.testing.assert_array_equal(y_tr_a, y_tr_tu)
        np.testing.assert_array_equal(X_va_a, X_va_tu)
        np.testing.assert_array_equal(y_va_a, y_va_tu)
        np.testing.assert_array_equal(v_ctx_a, v_ctx_tu)
        _assert_transform_states_equal(p_a.fitted_transform_state, p_tu.fitted_transform_state)

        res_a = hpo.tune_pytorch_model(
            "lstm", X_tr_a, y_tr_a, X_va_a, y_va_a, X_tu_a, y_tu_a,
            n_trials=2, n_epochs=3, patience=2, seed=42, val_prev_ctx=v_ctx_a, tune_prev_ctx=tu_ctx_a,
        )
        res_tu = hpo.tune_pytorch_model(
            "lstm", X_tr_tu, y_tr_tu, X_va_tu, y_va_tu, X_tu_tu, y_tu_tu,
            n_trials=2, n_epochs=3, patience=2, seed=42, val_prev_ctx=v_ctx_tu, tune_prev_ctx=tu_ctx_tu,
        )
        t1_a = next(t for t in res_a["trials"] if t["trial_id"] == 1)
        t1_tu = next(t for t in res_tu["trials"] if t["trial_id"] == 1)
        self.assertEqual(t1_a["epochs_run"], t1_tu["epochs_run"])
        self.assertNotEqual(t1_a["score"], t1_tu["score"])
        # Confirm fixed Trial 1 trained model weights themselves are bit-identical under Tune mutation
        res_t1_a = hpo.tune_pytorch_model(
            "lstm", X_tr_a, y_tr_a, X_va_a, y_va_a, X_tu_a, y_tu_a,
            n_trials=1, n_epochs=3, patience=2, seed=42, val_prev_ctx=v_ctx_a, tune_prev_ctx=tu_ctx_a,
        )
        res_t1_tu = hpo.tune_pytorch_model(
            "lstm", X_tr_tu, y_tr_tu, X_va_tu, y_va_tu, X_tu_tu, y_tu_tu,
            n_trials=1, n_epochs=3, patience=2, seed=42, val_prev_ctx=v_ctx_tu, tune_prev_ctx=tu_ctx_tu,
        )
        _torch_state_equal(res_t1_a["best_model"], res_t1_tu["best_model"])

        # (C) Sealed Test-only perturbation strictly inside [test.index[0], None) -> ALL trials, selection, winning weights bit-identical!
        df_te, cal_te, funds_te = _perturb_window(df, cal, funds, p_a.test_df.index[0])
        _assert_perturbed_interval(
            df, df_te, cal, cal_te, funds, funds_te,
            p_a.test_df.index[0],
            expected_first_ts=df.index[df.index >= p_a.test_df.index[0]][0],
            expected_last_ts=df.index[-1],
            require_cal_changed=True,
            require_funds_changed=True,
        )
        p_te = self._make_pipe(df_te, cal_te, funds_te)
        p_te.clean_and_prepare()
        X_tr_te, X_va_te, X_tu_te, _, y_tr_te, y_va_te, y_tu_te, y_te_te = p_te.train_val_tune_test_split_scale(0.55, 0.12, 0.13)
        self.assertFalse(np.array_equal(y_te_a, y_te_te))
        res_te = hpo.tune_pytorch_model(
            "lstm", X_tr_te, y_tr_te, X_va_te, y_va_te, X_tu_te, y_tu_te,
            n_trials=2, n_epochs=3, patience=2, seed=42,
            val_prev_ctx=p_te.get_partition_prior_context("val", max_seq),
            tune_prev_ctx=p_te.get_partition_prior_context("tune", max_seq),
        )
        self.assertEqual(res_a["best_trial_id"], res_te["best_trial_id"])
        self.assertEqual(res_a["best_params"], res_te["best_params"])
        self.assertEqual(res_a["best_score"], res_te["best_score"])
        _torch_state_equal(res_a["best_model"], res_te["best_model"])

        # Tree HPO Sealed Test invariance
        xt_a = hpo.tune_tree_model("xgboost", X_tr_a, y_tr_a, X_va_a, y_va_a, X_tu_a, y_tu_a, n_trials=2, patience=4, seed=42)
        xt_te = hpo.tune_tree_model("xgboost", X_tr_te, y_tr_te, X_va_te, y_va_te, X_tu_te, y_tu_te, n_trials=2, patience=4, seed=42)
        self.assertEqual(xt_a["best_trial_id"], xt_te["best_trial_id"])
        self.assertEqual(xt_a["best_score"], xt_te["best_score"])
        np.testing.assert_array_equal(xt_a["best_model"].predict_proba(X_tu_a), xt_te["best_model"].predict_proba(X_tu_te))

    def test_path4_and_path6_wfcv_and_inner_hpo_independent_perturbations(self):
        df, cal, funds = self._base_equity_inputs(n=900, seed=23)
        for mode in ("expanding", "rolling"):
            p_a = self._make_pipe(df, cal, funds)
            p_a.clean_and_prepare()
            folds_a = p_a.generate_walk_forward_splits(n_folds=3, mode=mode, val_ratio=0.15)
            f_a = folds_a[-1]

            # Path 4: independent Fold-Val-only [val, test) & Fold-Test-only [test, None) perturbations
            df_v, cal_v, funds_v = _perturb_window(df, cal, funds, f_a["val_df"].index[0], f_a["test_df"].index[0])
            _assert_perturbed_interval(
                df, df_v, cal, cal_v, funds, funds_v,
                f_a["val_df"].index[0], f_a["test_df"].index[0],
                expected_first_ts=df.index[df.index >= f_a["val_df"].index[0]][0],
                expected_last_ts=df.index[df.index < f_a["test_df"].index[0]][-1],
            )
            p_v = self._make_pipe(df_v, cal_v, funds_v)
            p_v.clean_and_prepare()
            f_v = p_v.generate_walk_forward_splits(n_folds=3, mode=mode, val_ratio=0.15)[-1]
            np.testing.assert_array_equal(f_a["X_train"], f_v["X_train"])
            np.testing.assert_array_equal(f_a["y_train"], f_v["y_train"])
            _assert_transform_states_equal(f_a["transform_state"], f_v["transform_state"])

            df_t, cal_t, funds_t = _perturb_window(df, cal, funds, f_a["test_df"].index[0])
            _assert_perturbed_interval(
                df, df_t, cal, cal_t, funds, funds_t,
                f_a["test_df"].index[0],
                expected_first_ts=df.index[df.index >= f_a["test_df"].index[0]][0],
                expected_last_ts=df.index[-1],
            )
            p_t = self._make_pipe(df_t, cal_t, funds_t)
            p_t.clean_and_prepare()
            f_t = p_t.generate_walk_forward_splits(n_folds=3, mode=mode, val_ratio=0.15)[-1]
            self.assertFalse(np.array_equal(f_a["y_test"], f_t["y_test"]))
            np.testing.assert_array_equal(f_a["X_train"], f_t["X_train"])
            np.testing.assert_array_equal(f_a["X_val"], f_t["X_val"])
            np.testing.assert_array_equal(f_a["prior_val_context"], f_t["prior_val_context"])
            np.testing.assert_array_equal(f_a["prior_test_context"], f_t["prior_test_context"])
            _assert_transform_states_equal(f_a["transform_state"], f_t["transform_state"])

        # Path 4 (_run_walk_forward_cv):
        #  - mutating strictly at final fold test_start leaves Fold 0 completely identical AND Fold 1 trading/model outputs identical
        #    (note: Fold 1's last 5 rows' forward labels y_test[-5:] legitimately reach into Fold 2).
        #  - mutating after Fold 1's forward target horizon (f_last_ts + 10d) leaves folds[:2] 100% bit-identical on every metric!
        p_cv_a = self._make_pipe(df, cal, funds)
        p_cv_a.clean_and_prepare()
        f_last_ts = p_cv_a.generate_walk_forward_splits(n_folds=3, mode="expanding", val_ratio=0.0)[-1]["test_df"].index[0]
        df_cv_t, cal_cv_t, funds_cv_t = _perturb_window(df, cal, funds, f_last_ts)
        _assert_perturbed_interval(
            df, df_cv_t, cal, cal_cv_t, funds, funds_cv_t,
            f_last_ts,
            expected_first_ts=df.index[df.index >= f_last_ts][0],
            expected_last_ts=df.index[-1],
        )
        p_cv_t = self._make_pipe(df_cv_t, cal_cv_t, funds_cv_t)
        p_cv_t.clean_and_prepare()
        df_cv_t2, cal_cv_t2, funds_cv_t2 = _perturb_window(df, cal, funds, f_last_ts + pd.Timedelta(days=10))
        _assert_perturbed_interval(
            df, df_cv_t2, cal, cal_cv_t2, funds, funds_cv_t2,
            f_last_ts + pd.Timedelta(days=10),
            expected_first_ts=df.index[df.index >= f_last_ts + pd.Timedelta(days=10)][0],
            expected_last_ts=df.index[-1],
        )
        p_cv_t2 = self._make_pipe(df_cv_t2, cal_cv_t2, funds_cv_t2)
        p_cv_t2.clean_and_prepare()
        cv_a = engine._run_walk_forward_cv(
            ml_pipe=p_cv_a, full_df=df, ticker="NASDAQ:AAPL", strategy_id="MLHybridStrategy",
            model_type="logistic_regression", params={"n_epochs": 80}, cv_mode="expanding",
            cv_folds=3, cv_purge_gap=5, threshold=0.22, smooth_window=3,
            starting_capital=100_000.0, commission_frac=0.0, slippage_frac=0.0,
        )
        cv_t = engine._run_walk_forward_cv(
            ml_pipe=p_cv_t, full_df=df_cv_t, ticker="NASDAQ:AAPL", strategy_id="MLHybridStrategy",
            model_type="logistic_regression", params={"n_epochs": 80}, cv_mode="expanding",
            cv_folds=3, cv_purge_gap=5, threshold=0.22, smooth_window=3,
            starting_capital=100_000.0, commission_frac=0.0, slippage_frac=0.0,
        )
        cv_t2 = engine._run_walk_forward_cv(
            ml_pipe=p_cv_t2, full_df=df_cv_t2, ticker="NASDAQ:AAPL", strategy_id="MLHybridStrategy",
            model_type="logistic_regression", params={"n_epochs": 80}, cv_mode="expanding",
            cv_folds=3, cv_purge_gap=5, threshold=0.22, smooth_window=3,
            starting_capital=100_000.0, commission_frac=0.0, slippage_frac=0.0,
        )
        self.assertEqual(cv_a["folds"][0], cv_t["folds"][0])
        for k_inv in ("total_return", "benchmark_return", "sharpe_ratio", "max_drawdown", "win_rate", "total_trades", "best_params"):
            self.assertEqual(cv_a["folds"][1][k_inv], cv_t["folds"][1][k_inv])
        self.assertEqual(cv_a["folds"][:2], cv_t2["folds"][:2])
        self.assertNotEqual(cv_a["folds"][2]["accuracy"], cv_t["folds"][2]["accuracy"])

        # Path 6: _inner_hpo_purged_split + _fit_predict_fold_ml(enable_hpo=True) on expanding full_quant (LSTM + XGBoost)
        p_a = self._make_pipe(df, cal, funds)
        p_a.clean_and_prepare()
        f_a = p_a.generate_walk_forward_splits(n_folds=3, mode="expanding", val_ratio=0.15)[-1]
        split_t = max(15, int(len(f_a["X_train"]) * 0.8))
        iv_start_ts = f_a["train_df"].index[split_t]

        # Inner-Val-only perturbation [iv_start_ts, fold_val_start) -> inner_train & inner_state invariant
        df_iv, cal_iv, funds_iv = _perturb_window(df, cal, funds, iv_start_ts, f_a["val_df"].index[0])
        _assert_perturbed_interval(
            df, df_iv, cal, cal_iv, funds, funds_iv,
            iv_start_ts, f_a["val_df"].index[0],
            expected_first_ts=df.index[df.index >= iv_start_ts][0],
            expected_last_ts=df.index[df.index < f_a["val_df"].index[0]][-1],
        )
        p_iv = self._make_pipe(df_iv, cal_iv, funds_iv)
        p_iv.clean_and_prepare()
        f_iv = p_iv.generate_walk_forward_splits(n_folds=3, mode="expanding", val_ratio=0.15)[-1]
        in_a = engine._inner_hpo_purged_split(
            f_a["X_train"], f_a["y_train"], f_a["X_val"], f_a["y_val"], f_a["train_df"],
            f_train_target_ref_ts=f_a["train_target_ref_ts"], is_seq=True,
            ml_pipe=p_a, train_clean_positions=f_a["train_clean_positions"], val_clean_positions=f_a["val_clean_positions"],
        )
        in_iv = engine._inner_hpo_purged_split(
            f_iv["X_train"], f_iv["y_train"], f_iv["X_val"], f_iv["y_val"], f_iv["train_df"],
            f_train_target_ref_ts=f_iv["train_target_ref_ts"], is_seq=True,
            ml_pipe=p_iv, train_clean_positions=f_iv["train_clean_positions"], val_clean_positions=f_iv["val_clean_positions"],
        )
        np.testing.assert_array_equal(in_a[0], in_iv[0])
        np.testing.assert_array_equal(in_a[1], in_iv[1])
        _assert_transform_states_equal(in_a[8], in_iv[8])

        # Inner-Tune-only (= fold val_df) perturbation [fold_val_start, fold_test_start)
        df_itu, cal_itu, funds_itu = _perturb_window(df, cal, funds, f_a["val_df"].index[0], f_a["test_df"].index[0])
        _assert_perturbed_interval(
            df, df_itu, cal, cal_itu, funds, funds_itu,
            f_a["val_df"].index[0], f_a["test_df"].index[0],
            expected_first_ts=df.index[df.index >= f_a["val_df"].index[0]][0],
            expected_last_ts=df.index[df.index < f_a["test_df"].index[0]][-1],
        )
        p_itu = self._make_pipe(df_itu, cal_itu, funds_itu)
        p_itu.clean_and_prepare()
        f_itu = p_itu.generate_walk_forward_splits(n_folds=3, mode="expanding", val_ratio=0.15)[-1]
        in_itu = engine._inner_hpo_purged_split(
            f_itu["X_train"], f_itu["y_train"], f_itu["X_val"], f_itu["y_val"], f_itu["train_df"],
            f_train_target_ref_ts=f_itu["train_target_ref_ts"], is_seq=True,
            ml_pipe=p_itu, train_clean_positions=f_itu["train_clean_positions"], val_clean_positions=f_itu["val_clean_positions"],
        )
        np.testing.assert_array_equal(in_a[0], in_itu[0])
        np.testing.assert_array_equal(in_a[1], in_itu[1])
        np.testing.assert_array_equal(in_a[2], in_itu[2])
        np.testing.assert_array_equal(in_a[3], in_itu[3])
        np.testing.assert_array_equal(in_a[6], in_itu[6])
        _assert_transform_states_equal(in_a[8], in_itu[8])
        self.assertFalse(np.array_equal(in_a[5], in_itu[5]))

        # Fold-Test-only perturbation [fold_test_start, None) -> inner split + _fit_predict_fold_ml winning model weights bit-identical!
        df_te, cal_te, funds_te = _perturb_window(df, cal, funds, f_a["test_df"].index[0])
        _assert_perturbed_interval(
            df, df_te, cal, cal_te, funds, funds_te,
            f_a["test_df"].index[0],
            expected_first_ts=df.index[df.index >= f_a["test_df"].index[0]][0],
            expected_last_ts=df.index[-1],
        )
        p_te = self._make_pipe(df_te, cal_te, funds_te)
        p_te.clean_and_prepare()
        f_te = p_te.generate_walk_forward_splits(n_folds=3, mode="expanding", val_ratio=0.15)[-1]
        for mt, prm in (("xgboost", {"tree_n_estimators": 20, "tree_patience": 5}), ("lstm", {"torch_epochs": 3, "patience": 2})):
            r_a = engine._fit_predict_fold_ml(
                ml_pipe=p_a, model_type=mt, params=prm, threshold=0.45, smooth_window=3,
                X_tr=f_a["X_train"], y_tr=f_a["y_train"], X_val=f_a["X_val"], y_val=f_a["y_val"],
                X_te=f_a["X_test"], y_te=f_a["y_test"], f_train_df=f_a["train_df"], f_test_df=f_a["test_df"],
                enable_hpo=True, prior_val_context=f_a["prior_val_context"], prior_test_context=f_a["prior_test_context"],
                transform_state=f_a["transform_state"], split_policy="purged_v2", horizon=5,
                train_clean_positions=f_a["train_clean_positions"], val_clean_positions=f_a["val_clean_positions"],
                test_clean_positions=f_a["test_clean_positions"], test_start_pos=f_a["test_start_pos"],
                f_train_target_ref_ts=f_a["train_target_ref_ts"],
            )
            r_te = engine._fit_predict_fold_ml(
                ml_pipe=p_te, model_type=mt, params=prm, threshold=0.45, smooth_window=3,
                X_tr=f_te["X_train"], y_tr=f_te["y_train"], X_val=f_te["X_val"], y_val=f_te["y_val"],
                X_te=f_te["X_test"], y_te=f_te["y_test"], f_train_df=f_te["train_df"], f_test_df=f_te["test_df"],
                enable_hpo=True, prior_val_context=f_te["prior_val_context"], prior_test_context=f_te["prior_test_context"],
                transform_state=f_te["transform_state"], split_policy="purged_v2", horizon=5,
                train_clean_positions=f_te["train_clean_positions"], val_clean_positions=f_te["val_clean_positions"],
                test_clean_positions=f_te["test_clean_positions"], test_start_pos=f_te["test_start_pos"],
                f_train_target_ref_ts=f_te["train_target_ref_ts"],
            )
            self.assertEqual(r_a["best_fold_params"], r_te["best_fold_params"])
            _assert_transform_states_equal(r_a["inner_transform_state"], r_te["inner_transform_state"])
            if mt == "lstm":
                _torch_state_equal(r_a["model"], r_te["model"])
            else:
                np.testing.assert_array_equal(r_a["model"].predict_proba(f_a["X_val"]), r_te["model"].predict_proba(f_te["X_val"]))

    def test_path5_wfa_and_path7_sweep_independent_perturbations(self):
        from pipeline import to_daily_session_df

        df_raw, cal, funds = self._base_equity_inputs(n=900, seed=31)
        # Re-index ONCE onto genuine XNYS sessions; NEVER reindex after perturbing!
        df = to_session_frame(df_raw, start="2020-01-02")
        s_d, e_d = df.index.min().strftime("%Y-%m-%d"), df.index.max().strftime("%Y-%m-%d")

        # Path 5: WFA future-fold OOS perturbation directly on session-indexed df
        with tempfile.TemporaryDirectory(prefix="qb_p4_s94_wfa_") as td:
            c1 = make_stub_cache(Path(td) / "c1", {"NASDAQ:AAPL": df}, split_frames={"NASDAQ:AAPL": df}, fundamentals={"NASDAQ:AAPL": funds}, calendar_df=cal)
            cfg = {
                "dataset_id": "NASDAQ:AAPL", "strategy": "MLHybridStrategy", "start_date": s_d, "end_date": e_d,
                "n_folds": 3, "train_ratio": 0.50, "purge_gap": 5,
                "params": {"model_type": "logistic_regression", "feature_set": "full_quant", "n_epochs": 100},
            }
            w1 = walk_forward.run_walk_forward_analysis(cfg, cache=c1)
            last_oos_day = pd.Timestamp(w1["folds"][-1]["oos_start"], tz="UTC")
            exp_wfa_first = df.index[df.index >= last_oos_day][0]
            self.assertEqual(exp_wfa_first.strftime("%Y-%m-%d"), w1["folds"][-1]["oos_start"])
            self.assertEqual(int(exp_wfa_first.timestamp()), int(w1["folds"][-1]["oos_start_timestamp"]))

            df_m, cal_m, funds_m = _perturb_window(df, cal, funds, last_oos_day)
            _assert_perturbed_interval(
                df, df_m, cal, cal_m, funds, funds_m,
                last_oos_day,
                expected_first_ts=exp_wfa_first,
                expected_last_ts=df.index[-1],
                require_cal_changed=True,
                require_funds_changed=True,
            )
            c2 = make_stub_cache(Path(td) / "c2", {"NASDAQ:AAPL": df_m}, split_frames={"NASDAQ:AAPL": df_m}, fundamentals={"NASDAQ:AAPL": funds_m}, calendar_df=cal_m)
            w2 = walk_forward.run_walk_forward_analysis(cfg, cache=c2)
            self.assertEqual(w1["folds"][0]["is_return"], w2["folds"][0]["is_return"])
            self.assertEqual(w1["folds"][0]["oos_return"], w2["folds"][0]["oos_return"])
            self.assertEqual(w1["folds"][0]["oos_accuracy"], w2["folds"][0]["oos_accuracy"])
            self.assertEqual(w1["folds"][0]["best_params"], w2["folds"][0]["best_params"])
            self.assertEqual(w1["folds"][1]["is_return"], w2["folds"][1]["is_return"])
            self.assertEqual(w1["folds"][1]["oos_return"], w2["folds"][1]["oos_return"])
            self.assertEqual(w1["folds"][1]["best_params"], w2["folds"][1]["best_params"])
            self.assertEqual(w1["folds"][-1]["is_return"], w2["folds"][-1]["is_return"])
            self.assertEqual(w1["folds"][-1]["best_params"], w2["folds"][-1]["best_params"])
            # Non-vacuous: final fold OOS return must change!
            self.assertNotEqual(w1["folds"][-1]["oos_return"], w2["folds"][-1]["oos_return"])

            # Also verify val_ratio > 0 WFA path (xgboost) with exact same un-reindexed perturbation
            cfg_xgb = {
                **cfg,
                "params": {"model_type": "xgboost", "feature_set": "full_quant", "tree_n_estimators": 15, "tree_patience": 4},
            }
            wx1 = walk_forward.run_walk_forward_analysis(cfg_xgb, cache=c1)
            wx2 = walk_forward.run_walk_forward_analysis(cfg_xgb, cache=c2)
            self.assertEqual(wx1["folds"][0]["is_return"], wx2["folds"][0]["is_return"])
            self.assertEqual(wx1["folds"][0]["oos_return"], wx2["folds"][0]["oos_return"])
            self.assertEqual(wx1["folds"][0]["oos_accuracy"], wx2["folds"][0]["oos_accuracy"])
            self.assertEqual(wx1["folds"][1]["is_return"], wx2["folds"][1]["is_return"])
            self.assertEqual(wx1["folds"][1]["oos_return"], wx2["folds"][1]["oos_return"])
            self.assertEqual(wx1["folds"][-1]["is_return"], wx2["folds"][-1]["is_return"])
            self.assertEqual(wx1["folds"][-1]["best_params"], wx2["folds"][-1]["best_params"])
            self.assertNotEqual(wx1["folds"][-1]["oos_return"], wx2["folds"][-1]["oos_return"])

            # Path 7: sweep val_tune independent Val / Tune / Sealed Test perturbations directly on session-indexed df
            df_daily = to_daily_session_df(df, calendar_id="XNYS")
            probe = self._make_pipe(df_daily, cal, funds)
            probe.clean_and_prepare()
            probe.train_val_tune_test_split_scale(0.55, 0.12, 0.13)
            va_start = pd.Timestamp(probe.val_df.index[0], tz="UTC")
            tu_start = pd.Timestamp(probe.tune_df.index[0], tz="UTC")
            te_start = pd.Timestamp(probe.test_df.index[0], tz="UTC")

            df_va, cal_va, funds_va = _perturb_window(df, cal, funds, va_start, tu_start)
            _assert_perturbed_interval(
                df, df_va, cal, cal_va, funds, funds_va,
                va_start, tu_start,
                expected_first_ts=df.index[df.index >= va_start][0],
                expected_last_ts=df.index[df.index < tu_start][-1],
                require_cal_changed=True,
                require_funds_changed=True,
            )
            c_va = make_stub_cache(Path(td) / "c_va", {"NASDAQ:AAPL": df_va}, split_frames={"NASDAQ:AAPL": df_va}, fundamentals={"NASDAQ:AAPL": funds_va}, calendar_df=cal_va)

            df_tu, cal_tu, funds_tu = _perturb_window(df, cal, funds, tu_start, te_start)
            _assert_perturbed_interval(
                df, df_tu, cal, cal_tu, funds, funds_tu,
                tu_start, te_start,
                expected_first_ts=df.index[df.index >= tu_start][0],
                expected_last_ts=df.index[df.index < te_start][-1],
                require_cal_changed=True,
                require_funds_changed=True,
            )
            # Explicit zero Tune spill into Sealed Test
            pd.testing.assert_frame_equal(df.loc[df.index >= te_start], df_tu.loc[df_tu.index >= te_start])
            c_tu = make_stub_cache(Path(td) / "c_tu", {"NASDAQ:AAPL": df_tu}, split_frames={"NASDAQ:AAPL": df_tu}, fundamentals={"NASDAQ:AAPL": funds_tu}, calendar_df=cal_tu)

            df_te, cal_te, funds_te = _perturb_window(df, cal, funds, te_start)
            _assert_perturbed_interval(
                df, df_te, cal, cal_te, funds, funds_te,
                te_start,
                expected_first_ts=df.index[df.index >= te_start][0],
                expected_last_ts=df.index[-1],
                require_cal_changed=True,
                require_funds_changed=True,
            )
            c_te = make_stub_cache(Path(td) / "c_te", {"NASDAQ:AAPL": df_te}, split_frames={"NASDAQ:AAPL": df_te}, fundamentals={"NASDAQ:AAPL": funds_te}, calendar_df=cal_te)

            for strat_id, x_ax, y_ax in (
                ("MLHybridStrategy", {"name": "threshold", "type": "number", "min": 0.2, "max": 0.6, "steps": 2}, {"name": "smooth_window", "type": "integer", "min": 1, "max": 3, "steps": 2}),
                ("PureMLStrategy", {"name": "entry_threshold", "type": "number", "min": 0.45, "max": 0.65, "steps": 2}, {"name": "exit_threshold", "type": "number", "min": 0.20, "max": 0.40, "steps": 2}),
            ):
                sw_cfg = {
                    "dataset_id": "NASDAQ:AAPL", "strategy": strat_id, "start_date": s_d, "end_date": e_d,
                    "params": {"model_type": "lstm", "feature_set": "full_quant", "seq_len": 12, "torch_epochs": 5, "patience": 2},
                    "x_axis": x_ax, "y_axis": y_ax,
                }
                s1 = sweep.run_parameter_sweep(sw_cfg, cache=c1)
                s_va = sweep.run_parameter_sweep(sw_cfg, cache=c_va)
                s_tu = sweep.run_parameter_sweep(sw_cfg, cache=c_tu)
                s_te = sweep.run_parameter_sweep(sw_cfg, cache=c_te)
                # Sealed Test invariance under val_tune
                self.assertEqual(s1["cells"], s_te["cells"])
                self.assertEqual(s1["top_combos"], s_te["top_combos"])
                # Non-vacuous Tune and Val perturbations
                self.assertNotEqual(s1["cells"], s_tu["cells"])
                self.assertNotEqual(s1["cells"], s_va["cells"])
                # Non-vacuous Sealed Test perturbation when sweep_eval_split='test'
                s_test_1 = sweep.run_parameter_sweep({**sw_cfg, "sweep_eval_split": "test"}, cache=c1)
                s_test_te = sweep.run_parameter_sweep({**sw_cfg, "sweep_eval_split": "test"}, cache=c_te)
                self.assertNotEqual(s_test_1["cells"], s_test_te["cells"])

    def test_variable_length_target_cutoffs_1h_early_close_invariance(self):
        from zoneinfo import ZoneInfo
        # Build 140-session 1h US equity DataFrame including real 4-bar early-close half-days (Jul 3, Nov 29, Dec 24)
        cal_df = pd.DataFrame(columns=["event_id", "event_ts_utc", "country", "indicator", "importance", "actual", "forecast"])
        early_closes = {dt.date(2024, 7, 3), dt.date(2024, 11, 29), dt.date(2024, 12, 24)}
        holidays = {dt.date(2024, 6, 19), dt.date(2024, 7, 4), dt.date(2024, 9, 2), dt.date(2024, 11, 28), dt.date(2024, 12, 25)}
        stamps: list[pd.Timestamp] = []
        for d in pd.bdate_range("2024-06-03", "2024-12-31", tz="UTC"):
            if d.date() in holidays:
                continue
            n_bars = 4 if d.date() in early_closes else 7
            open_utc = pd.Timestamp(dt.datetime(d.year, d.month, d.day, 9, 30, tzinfo=ZoneInfo("America/New_York"))).tz_convert("UTC")
            for b in range(n_bars):
                stamps.append(open_utc + pd.Timedelta(hours=b))
        idx = pd.DatetimeIndex(stamps, tz="UTC")
        rng = np.random.default_rng(47)
        close = 100.0 * np.exp(np.cumsum(rng.normal(0.0004, 0.008, size=len(idx))))
        open_p = close * (1.0 + rng.normal(0.0, 0.002, size=len(idx)))
        df_1h = pd.DataFrame({
            "Open": open_p,
            "High": np.maximum(open_p, close) * 1.003,
            "Low": np.minimum(open_p, close) * 0.997,
            "Close": close,
            "Volume": rng.integers(100_000, 1_000_000, size=len(idx)).astype(float),
        }, index=idx)
        for mode in ("trading_day_scaled", "calendar_time_scaled"):
            with self.subTest(lookback_mode=mode):
                p_a = Pipeline(df_1h.copy(), ticker="AMEX:SPY", feature_set="extended", lookback_mode=mode, interval="1h", calendar_id="XNYS", prediction_horizon_bars=5)
                p_a.clean_and_prepare()
                X_tr_a, X_va_a, X_te_a, y_tr_a, y_va_a, y_te_a = p_a.train_val_test_split_scale(0.65, 0.15)
                # Strict target_ref_ts < next eval start timestamp
                self.assertTrue((p_a.get_target_ref_ts(p_a.train_df.index) < p_a.val_df.index[0]).all())
                self.assertTrue((p_a.get_target_ref_ts(p_a.val_df.index) < p_a.test_df.index[0]).all())
                # Perturb STRICTLY at val.index[0] (no gap buffer!)
                df_mut, cal_mut, funds_mut = _perturb_window(df_1h, cal_df, {}, p_a.val_df.index[0], p_a.test_df.index[0])
                _assert_perturbed_interval(
                    df_1h, df_mut, cal_df, cal_mut, {}, funds_mut,
                    p_a.val_df.index[0], p_a.test_df.index[0],
                    expected_first_ts=df_1h.index[df_1h.index >= p_a.val_df.index[0]][0],
                    expected_last_ts=df_1h.index[df_1h.index < p_a.test_df.index[0]][-1],
                )
                p_b = Pipeline(df_mut, ticker="AMEX:SPY", feature_set="extended", lookback_mode=mode, interval="1h", calendar_id="XNYS", prediction_horizon_bars=5)
                p_b.clean_and_prepare()
                X_tr_b, _, _, y_tr_b, y_va_b, _ = p_b.train_val_test_split_scale(0.65, 0.15)
                self.assertFalse(np.array_equal(y_va_a, y_va_b))
                np.testing.assert_array_equal(X_tr_a, X_tr_b)
                np.testing.assert_array_equal(y_tr_a, y_tr_b)
                np.testing.assert_array_equal(p_a.train_df["forward_return"].to_numpy(), p_b.train_df["forward_return"].to_numpy())
                np.testing.assert_array_equal(p_a.mean_, p_b.mean_)
                np.testing.assert_array_equal(p_a.std_, p_b.std_)


class TestCarbonAuditRegressions(unittest.TestCase):
    """Focused regressions for Gemini Carbon P0-2, P0-3, P0-4, P1-1, and P2-1 audit findings."""

    def test_p0_2_cv_hpo_no_future_fold_leakage(self):
        df_raw = _make_daily_ohlcv(560, seed=101)
        df_base = to_session_frame(df_raw, start="2021-01-04")
        with tempfile.TemporaryDirectory(prefix="qb_p0_2_") as td:
            c1 = make_stub_cache(Path(td) / "c1", {"AMEX:SPY": df_base})
            s_d = df_base.index.min().strftime("%Y-%m-%d")
            e_d = df_base.index.max().strftime("%Y-%m-%d")
            cfg = {
                "dataset_id": "AMEX:SPY",
                "strategy": "MLHybridStrategy",
                "start_date": s_d,
                "end_date": e_d,
                "params": {
                    "model_type": "xgboost",
                    "feature_set": "extended",
                    "split_policy": "purged_v2",
                    "enable_hpo": True,
                    "enable_cv": True,
                    "cv_mode": "expanding",
                    "cv_folds": 4,
                    "tree_n_estimators": 25,
                    "tree_patience": 5,
                },
            }
            r1 = engine.run_backtest(cfg, cache=c1)
            cv1 = r1.ml_diagnostics["cross_validation"]
            f1_end = pd.Timestamp(cv1["folds"][0]["test_end"])
            # Perturb strictly AFTER Fold 1's test_end (+10d past Fold 1's forward label horizon)
            df_mut = df_base.copy()
            f1_end_utc = f1_end.tz_localize("UTC") if f1_end.tzinfo is None else f1_end.tz_convert("UTC")
            mut_mask = df_mut.index > f1_end_utc + pd.Timedelta(days=10)
            self.assertTrue(mut_mask.any())
            df_mut.loc[mut_mask, ["Open", "High", "Low", "Close"]] *= 2.3
            df_mut.loc[mut_mask, "Volume"] *= 7.0
            changed_cv = df_base.index[(df_base[["Open", "High", "Low", "Close", "Volume"]] != df_mut[["Open", "High", "Low", "Close", "Volume"]]).any(axis=1)]
            self.assertEqual(changed_cv[0], df_base.index[mut_mask][0])
            self.assertEqual(changed_cv[-1], df_base.index[-1])
            pd.testing.assert_frame_equal(df_base.loc[~mut_mask], df_mut.loc[~mut_mask])
            c2 = make_stub_cache(Path(td) / "c2", {"AMEX:SPY": df_mut})
            r2 = engine.run_backtest(cfg, cache=c2)
            cv2 = r2.ml_diagnostics["cross_validation"]

            self.assertEqual(cv1["folds"][0]["best_params"], cv2["folds"][0]["best_params"])
            self.assertEqual(cv1["folds"][0]["roc_auc"], cv2["folds"][0]["roc_auc"])
            self.assertEqual(cv1["folds"][0]["total_return"], cv2["folds"][0]["total_return"])
            self.assertEqual(cv1["folds"][0]["accuracy"], cv2["folds"][0]["accuracy"])
            # Non-vacuous: final fold must reflect the mutation
            self.assertNotEqual(cv1["folds"][-1]["total_return"], cv2["folds"][-1]["total_return"])

    def test_p0_3_macro_cutoffs_early_close_weekly_fx_prewindow_and_scaling(self):
        # 1. US equity 1h closing bar (15:30 ET = 20:30Z) excludes 16:15 ET (21:15Z) post-close event!
        idx_1h = pd.to_datetime(["2025-01-02T20:30:00Z", "2025-01-03T14:30:00Z"], utc=True)
        cal_1h = pd.DataFrame([
            {"event_id": "pc_1h", "event_ts_utc": pd.Timestamp("2025-01-02T21:15:00Z"), "country": "US", "indicator": "ISM", "importance": 1, "actual": 55.0, "forecast": 50.0},
        ])
        _, st_1h = prepare_macro_raw_features(idx_1h, cal_1h, interval="1h", calendar_id="XNYS")
        self.assertEqual(st_1h["aligned_events"][0], [])
        self.assertEqual(len(st_1h["aligned_events"][1]), 1)

        # 2. US equity 4h closing bar (13:30 ET = 18:30Z) excludes 17:00 ET (22:00Z) post-close event!
        idx_4h = pd.to_datetime(["2025-01-02T18:30:00Z", "2025-01-03T14:30:00Z"], utc=True)
        cal_4h = pd.DataFrame([
            {"event_id": "pc_4h", "event_ts_utc": pd.Timestamp("2025-01-02T22:00:00Z"), "country": "US", "indicator": "FOMC", "importance": 1, "actual": 5.0, "forecast": 4.5},
        ])
        _, st_4h = prepare_macro_raw_features(idx_4h, cal_4h, interval="4h", calendar_id="XNYS")
        self.assertEqual(st_4h["aligned_events"][0], [])
        self.assertEqual(len(st_4h["aligned_events"][1]), 1)

        # 3. Early-close 2024-07-03 (13:00 ET = 17:00Z): 1D and 1h bars exclude 14:00 ET (18:00Z) release!
        cal_ec = pd.DataFrame([
            {"event_id": "ec_post", "event_ts_utc": pd.Timestamp("2024-07-03T18:00:00Z"), "country": "US", "indicator": "PMI", "importance": 1, "actual": 52.0, "forecast": 50.0},
        ])
        idx_ec_1d = pd.to_datetime(["2024-07-03T00:00:00Z", "2024-07-05T00:00:00Z"], utc=True)
        _, st_ec_1d = prepare_macro_raw_features(idx_ec_1d, cal_ec, interval="1D", calendar_id="XNYS")
        self.assertEqual(st_ec_1d["aligned_events"][0], [])
        self.assertEqual(len(st_ec_1d["aligned_events"][1]), 1)
        idx_ec_1h = pd.to_datetime(["2024-07-03T16:30:00Z", "2024-07-05T13:30:00Z"], utc=True)
        _, st_ec_1h = prepare_macro_raw_features(idx_ec_1h, cal_ec, interval="1h", calendar_id="XNYS")
        self.assertEqual(st_ec_1h["aligned_events"][0], [])
        self.assertEqual(len(st_ec_1h["aligned_events"][1]), 1)

        # 4. Weekly 1W bar stamped Monday 09:30 ET includes Friday 08:30 ET NFP in Week 1 (NOT Week 2!)
        idx_1w = pd.to_datetime(["2025-01-06T14:30:00Z", "2025-01-13T14:30:00Z"], utc=True)
        cal_nfp = pd.DataFrame([
            {"event_id": "nfp_fri", "event_ts_utc": pd.Timestamp("2025-01-10T13:30:00Z"), "country": "US", "indicator": "NFP", "importance": 1, "actual": 250.0, "forecast": 160.0},
        ])
        df_1w, st_1w = prepare_macro_raw_features(idx_1w, cal_nfp, interval="1W", calendar_id="XNYS")
        self.assertEqual(float(df_1w["macro_high_impact_today"].iloc[0]), 1.0)
        self.assertEqual(float(df_1w["macro_high_impact_today"].iloc[1]), 0.0)
        self.assertEqual(len(st_1w["aligned_events"][0]), 1)
        self.assertEqual(st_1w["aligned_events"][1], [])

        # 5. FX_24_5 Sunday 2025-01-05T22:00:00Z bar -> exchange_date 2025-01-06, cutoff 2025-01-06T22:00:00Z
        idx_fx = pd.to_datetime(["2025-01-05T22:00:00Z", "2025-01-06T22:00:00Z"], utc=True)
        cal_fx = pd.DataFrame([
            {"event_id": "fx_mon", "event_ts_utc": pd.Timestamp("2025-01-06T15:00:00Z"), "country": "US", "indicator": "ISM", "importance": 1, "actual": 51.0, "forecast": 49.0},
        ])
        _, st_fx = prepare_macro_raw_features(idx_fx, cal_fx, interval="1D", calendar_id="FX_24_5")
        self.assertEqual(st_fx["exchange_dates"][0], "2025-01-06")
        self.assertEqual(st_fx["decision_cutoffs"][0], pd.Timestamp("2025-01-06T22:00:00Z"))
        self.assertEqual(len(st_fx["aligned_events"][0]), 1)

        # 6. Pre-window event 47 days prior decays by elapsed sessions instead of dumping undiluted on bar 0!
        idx_pre = pd.date_range("2024-06-03", periods=10, freq="B", tz="UTC")
        cal_pre = pd.DataFrame([
            {"event_id": "old_ev", "event_ts_utc": pd.Timestamp("2024-04-17T13:30:00Z"), "country": "US", "indicator": "CPI", "importance": 1, "actual": 4.0, "forecast": 3.0},
        ])
        df_pre, st_pre = prepare_macro_raw_features(idx_pre, cal_pre, interval="1D", calendar_id="XNYS")
        self.assertEqual(st_pre["aligned_events"][0], [])
        self.assertEqual(len(st_pre["pre_window_events"]), 1)
        self.assertEqual(float(df_pre["macro_surprise_available"].iloc[0]), 0.0)
        scales_pre = {"per_indicator_sigma": {"US|CPI": 1.0}, "global_sigma": 1.0}
        ewm_pre = transform_macro_surprise_ewm(
            st_pre["aligned_events"], scales_pre,
            exchange_dates=st_pre["exchange_dates"],
            pre_window_events=st_pre["pre_window_events"],
            calendar_id="XNYS",
        )
        # Undiluted 1-day injection would be (1 - decay) * 1.0 ~= 0.12945; decayed over ~32 sessions must be < 0.002!
        undiluted = 1.0 - np.exp(-np.log(2.0) / 5.0)
        self.assertLess(abs(ewm_pre[0]), 0.02 * undiluted)
        # 7. Scaling bounds strictly in [0.0, 1.0] per Plan §9.6
        self.assertTrue((df_pre["macro_days_to_next_high"] >= 0.0).all() and (df_pre["macro_days_to_next_high"] <= 1.0).all())
        self.assertTrue((df_pre["macro_days_since_high"] >= 0.0).all() and (df_pre["macro_days_since_high"] <= 1.0).all())

    def test_p0_4_manifest_replay_sweep_wfa_identity_calendar_window_and_api(self):
        from fastapi.testclient import TestClient
        from app import create_app
        from tv_cache import SnapshotIdentityMismatchError

        df_v1 = to_session_frame(_make_daily_ohlcv(420, seed=61), start="2022-01-03")
        df_v2 = df_v1.copy()
        df_v2[["Open", "High", "Low", "Close"]] *= 2.5
        sp_v1 = df_v1.copy()
        sp_v1[["Open", "High", "Low", "Close"]] *= 1.1
        funds = {"NASDAQ:AAPL": _make_equity_fundamentals(start_date="2022-03-31", n_quarters=10)}
        # Include early-year events OUTSIDE [win_start - 60d, win_end + 45d] to test calendar window slicing!
        cal = pd.concat([
            _make_calendar_df(start_date="2022-01-05", n_events=8),
            _make_calendar_df(start_date="2022-09-01", n_events=30),
        ], ignore_index=True)
        cal["event_id"] = [f"cw_{i}" for i in range(len(cal))]

        with tempfile.TemporaryDirectory(prefix="qb_p0_4_") as td:
            root = Path(td)
            cache_v1 = make_stub_cache(
                root / "tv_cache",
                {"NASDAQ:AAPL": df_v1, "AMEX:SPY": df_v1},
                split_frames={"NASDAQ:AAPL": sp_v1},
                fundamentals=funds,
                calendar_df=cal,
            )
            # Warm full v1 OHLCV cache first so sub-window [2022-06-01, end] slices cleanly while 2022 calendar has early-year events outside [win_s-60d, win_e+45d]
            full_s = df_v1.index.min().strftime("%Y-%m-%d")
            win_s = "2022-06-01"
            win_e = df_v1.index.max().strftime("%Y-%m-%d")
            cache_v1.get_ohlcv("NASDAQ:AAPL", interval="1D", start_date=full_s, end_date=win_e)
            cache_v1.get_ohlcv("NASDAQ:AAPL", interval="1D", start_date=full_s, end_date=win_e, adjustment="splits")
            base_cfg = {
                "dataset_id": "NASDAQ:AAPL",
                "strategy": "MLHybridStrategy",
                "start_date": win_s,
                "end_date": win_e,
                "params": {
                    "model_type": "logistic_regression",
                    "feature_set": "full_quant",
                    "split_policy": "purged_v2",
                    "fundamental_lag_days": 45,
                    "n_epochs": 120,
                },
            }
            r_init = engine.run_backtest(base_cfg, cache=cache_v1)
            mid_v1 = r_init.metadata["data_provenance"]["input_manifest_id"]
            init_ev_cnt = r_init.ml_diagnostics["missingness_diagnostics"]["macro_event_count"]
            self.assertIsNotNone(mid_v1)

            sw_cfg = {
                **base_cfg,
                "x_axis": {"name": "threshold", "type": "number", "min": 0.2, "max": 0.6, "steps": 2},
                "y_axis": {"name": "smooth_window", "type": "integer", "min": 1, "max": 3, "steps": 2},
            }
            sw_v1 = sweep.run_parameter_sweep(sw_cfg, cache=cache_v1)
            wfa_cfg = {**base_cfg, "n_folds": 3, "train_ratio": 0.50, "purge_gap": 5}
            wfa_v1 = walk_forward.run_walk_forward_analysis(wfa_cfg, cache=cache_v1)

            # Advance active cache pointer to v2 (2.5x prices)
            cache_v2 = make_stub_cache(
                root / "tv_cache",
                {"NASDAQ:AAPL": df_v2, "AMEX:SPY": df_v1},
                split_frames={"NASDAQ:AAPL": sp_v1},
                fundamentals=funds,
                calendar_df=cal,
            )
            cache_v2.get_ohlcv("NASDAQ:AAPL", interval="1D", start_date=full_s, end_date=win_e, force_refresh=True)

            # 1. Offline replay of Backtest, Sweep, and WFA must all use v1 primary + secondary AND match event_count!
            off_cache = tv_cache.MarketDataCache(cache_root=root / "tv_cache", provider=None)
            r_rep = engine.run_backtest({**base_cfg, "input_manifest_id": mid_v1}, cache=off_cache)
            self.assertEqual(r_init.metrics["total_return"], r_rep.metrics["total_return"])
            self.assertEqual(
                init_ev_cnt,
                r_rep.ml_diagnostics["missingness_diagnostics"]["macro_event_count"],
            )

            sw_rep = sweep.run_parameter_sweep({**sw_cfg, "input_manifest_id": mid_v1}, cache=off_cache)
            self.assertEqual(sw_v1["metadata"]["data_provenance"]["snapshot_sha256"], sw_rep["metadata"]["data_provenance"]["snapshot_sha256"])
            self.assertEqual(sw_v1["cells"], sw_rep["cells"])

            wfa_rep = walk_forward.run_walk_forward_analysis({**wfa_cfg, "input_manifest_id": mid_v1}, cache=off_cache)
            self.assertEqual(wfa_v1["metadata"]["data_provenance"]["snapshot_sha256"], wfa_rep["metadata"]["data_provenance"]["snapshot_sha256"])
            self.assertEqual(wfa_v1["stitched_metrics"]["total_return"], wfa_rep["stitched_metrics"]["total_return"])

            # 2. Identity mismatch checks raise SnapshotIdentityMismatchError
            for bad_patch in (
                {"dataset_id": "AMEX:SPY"},
                {"fundamental_lag_days": 5, "params": {**base_cfg["params"], "fundamental_lag_days": 5}},
                {"interval": "1h"},
                {"adjustment": "splits"},
                {"session_type": "extended"},
                {"snapshot_sha256": "0" * 64},
            ):
                with self.assertRaises(SnapshotIdentityMismatchError):
                    engine.run_backtest({**base_cfg, **bad_patch, "input_manifest_id": mid_v1}, cache=off_cache)

            # 3. Manifest-only non-SPY API call succeeds 200; cross-symbol returns HTTP 409!
            app = create_app(db_path=root / "runs.db", cache=off_cache)
            with TestClient(app) as client:
                r_ok = client.post(
                    "/api/backtest",
                    json={
                        "input_manifest_id": mid_v1,
                        "strategy": "MLHybridStrategy",
                        "params": {"model_type": "logistic_regression", "feature_set": "full_quant", "n_epochs": 120},
                    },
                )
                self.assertEqual(r_ok.status_code, 200, r_ok.text)
                self.assertEqual(r_ok.json()["metrics"]["total_return"], r_init.metrics["total_return"])

                r_409 = client.post(
                    "/api/backtest",
                    json={
                        "dataset_id": "AMEX:SPY",
                        "input_manifest_id": mid_v1,
                        "strategy": "MLHybridStrategy",
                        "params": {"model_type": "logistic_regression", "feature_set": "full_quant", "n_epochs": 120},
                    },
                )
                self.assertEqual(r_409.status_code, 409, r_409.text)

                r_run_409 = client.post(
                    "/api/runs",
                    json={
                        "dataset_id": "AMEX:SPY",
                        "input_manifest_id": mid_v1,
                        "strategy": "MLHybridStrategy",
                        "params": {"model_type": "logistic_regression", "feature_set": "full_quant", "n_epochs": 120},
                    },
                )
                self.assertEqual(r_run_409.status_code, 409, r_run_409.text)

            # 4. include_incomplete_last_bar_explicit with provisional_bar_included=True rejects replay with 409!
            prov_m_body = dict(r_init.metadata["data_provenance"]["input_manifest"])
            prov_p_info = dict(prov_m_body["primary_ohlcv"])
            prov_p_info["incomplete_bar_policy"] = "include_incomplete_last_bar_explicit"
            prov_p_info["provisional_bar_included"] = True
            prov_m_body["primary_ohlcv"] = prov_p_info
            bad_mid, _ = off_cache.write_input_manifest(prov_m_body)
            with self.assertRaises(SnapshotIdentityMismatchError):
                engine.run_backtest({**base_cfg, "input_manifest_id": bad_mid}, cache=off_cache)

    def test_p1_1_atomic_secondary_validation_single_manifest_gc_and_canonical_aux(self):
        from history import RunHistoryStore
        from tv_cache import SnapshotNotFoundError

        df = to_session_frame(_make_daily_ohlcv(420, seed=71), start="2022-01-03")
        sp_df = df.copy()
        sp_df[["Open", "High", "Low", "Close"]] *= 1.15
        funds = {"NASDAQ:AAPL": _make_equity_fundamentals(start_date="2022-03-31", n_quarters=10)}
        cal = _make_calendar_df(start_date="2022-01-10", n_events=30)

        with tempfile.TemporaryDirectory(prefix="qb_p1_1_") as td:
            root = Path(td)
            cache = make_stub_cache(
                root / "tv_cache",
                {"NASDAQ:AAPL": df},
                split_frames={"NASDAQ:AAPL": sp_df},
                fundamentals=funds,
                calendar_df=cal,
            )
            # Bare symbol resolves canonically to NASDAQ:AAPL
            _, fmeta_bare = cache.get_or_fetch_fundamental("AAPL", "total_revenue", period="FQ", fundamental_lag_days=45)
            self.assertEqual(fmeta_bare["canonical_symbol"], "NASDAQ:AAPL")

            # _atomic_write_bytes(..., write_once=True) refreshes mtime on reuse
            reuse_p = root / "tv_cache" / "snapshots" / "reuse.bin"
            cache._atomic_write_bytes(reuse_p, b"abc123", write_once=True)
            old_t = cache._now_utc().timestamp() - 86400.0 * 30
            os.utime(reuse_p, (old_t, old_t))
            cache._atomic_write_bytes(reuse_p, b"abc123", write_once=True)
            self.assertGreater(reuse_p.stat().st_mtime, old_t + 3600.0)

            cfg = {
                "dataset_id": "NASDAQ:AAPL",
                "strategy": "MLHybridStrategy",
                "start_date": df.index.min().strftime("%Y-%m-%d"),
                "end_date": df.index.max().strftime("%Y-%m-%d"),
                "params": {
                    "model_type": "logistic_regression",
                    "feature_set": "full_quant",
                    "split_policy": "purged_v2",
                    "fundamental_lag_days": 45,
                    "n_epochs": 100,
                },
            }
            res = engine.run_backtest(cfg, cache=cache)
            mid = res.metadata["data_provenance"]["input_manifest_id"]
            # Single run_backtest writes EXACTLY 1 input_manifest JSON file!
            im_files = list(cache.input_manifests_dir.glob("*.json"))
            self.assertEqual(len(im_files), 1)

            store = RunHistoryStore(db_path=root / "runs.db")
            try:
                # Deleting a secondary fundamental parquet BEFORE save_run aborts atomically (0 rows committed!)
                refs = res.metadata["data_provenance"]["snapshot_refs"]
                fund_ref = next(r for r in refs if r["kind"] == "fundamentals")
                f_path = cache.fundamentals_snapshots_dir / f"{fund_ref['snapshot_sha256']}.parquet"
                f_bytes = f_path.read_bytes()
                f_path.unlink()
                with self.assertRaises(SnapshotNotFoundError):
                    store.save_run("r_fail_fund", cfg, res.to_dict(), cache=cache)
                self.assertEqual(store.list_runs(), [])
                self.assertEqual(store.list_snapshot_refs(), [])
                f_path.write_bytes(f_bytes)

                # Deleting input_manifest JSON BEFORE save_run aborts atomically!
                im_path = cache.input_manifests_dir / f"{mid}.json"
                im_bytes = im_path.read_bytes()
                im_path.unlink()
                with self.assertRaises(SnapshotNotFoundError):
                    store.save_run("r_fail_im", cfg, res.to_dict(), cache=cache)
                self.assertEqual(store.list_runs(), [])
                im_path.write_bytes(im_bytes)

                # Valid save persists kind="input_manifest" and protects it from zero-age GC
                store.save_run("r_ok", cfg, res.to_dict(), cache=cache)
                saved_kinds = {r["kind"] for r in store.list_snapshot_refs("r_ok")}
                self.assertIn("input_manifest", saved_kinds)
                gc1 = cache.prune_unreferenced_snapshots(store, keep_latest_per_key=0, max_age_days=0.0)
                self.assertEqual(gc1["deleted_input_manifests"], [])
                self.assertTrue(im_path.is_file())

                # After deleting run, unreferenced input_manifest IS pruned!
                store.delete_run("r_ok")
                gc2 = cache.prune_unreferenced_snapshots(store, keep_latest_per_key=0, max_age_days=0.0)
                self.assertIn(mid, gc2["deleted_input_manifests"])
                self.assertFalse(im_path.is_file())

                # keep_latest_per_key on fundamentals: refresh total_revenue v1 -> v2
                _, fm_v1 = cache.get_or_fetch_fundamental("NASDAQ:AAPL", "total_revenue", period="FQ", fundamental_lag_days=45)
                sha_f_v1 = fm_v1["snapshot_sha256"]
                funds_v2 = {k: v.copy() for k, v in funds["NASDAQ:AAPL"].items()}
                funds_v2["total_revenue"]["value"] = funds_v2["total_revenue"]["value"] * 1.25
                cache_f2 = make_stub_cache(
                    root / "tv_cache",
                    {"NASDAQ:AAPL": df},
                    split_frames={"NASDAQ:AAPL": sp_df},
                    fundamentals={"NASDAQ:AAPL": funds_v2},
                    calendar_df=cal,
                )
                _, fm_v2 = cache_f2.get_or_fetch_fundamental(
                    "NASDAQ:AAPL", "total_revenue", period="FQ", fundamental_lag_days=45, refresh=True
                )
                sha_f_v2 = fm_v2["snapshot_sha256"]
                self.assertNotEqual(sha_f_v1, sha_f_v2)
                self.assertIn(sha_f_v1, fm_v2.get("previous_snapshots") or [])
                p_f_v1 = cache.fundamentals_snapshots_dir / f"{sha_f_v1}.parquet"
                p_f_v2 = cache.fundamentals_snapshots_dir / f"{sha_f_v2}.parquet"

                gc_keep1 = cache.prune_unreferenced_snapshots(store, keep_latest_per_key=1, max_age_days=0.0)
                self.assertNotIn(sha_f_v1, gc_keep1["deleted_fundamentals"])
                self.assertTrue(p_f_v1.is_file())
                self.assertTrue(p_f_v2.is_file())

                gc_keep0 = cache.prune_unreferenced_snapshots(store, keep_latest_per_key=0, max_age_days=0.0)
                self.assertIn(sha_f_v1, gc_keep0["deleted_fundamentals"])
                self.assertFalse(p_f_v1.is_file())
                self.assertTrue(p_f_v2.is_file())
            finally:
                store.close()

    def test_p2_1_explicit_purge_gap_cv_reporting_and_wfa_horizon_60(self):
        from schemas import WalkForwardRequest

        df = _make_daily_ohlcv(500, seed=81)
        for mode in ("bar_native", "trading_day_scaled", "calendar_time_scaled"):
            with self.subTest(lookback_mode=mode):
                p = Pipeline(df, feature_set="extended", lookback_mode=mode, interval="1D", calendar_id="XNYS", prediction_horizon_bars=5)
                p.clean_and_prepare()
                p.train_test_split_scale(0.8, purge_gap=20)
                self.assertGreaterEqual(p.split_diagnostics["purged_train_to_test"], 20)
                p.train_val_test_split_scale(0.65, 0.15, purge_gap=20)
                self.assertGreaterEqual(p.split_diagnostics["purged_train_to_val"], 20)
                p.train_val_tune_test_split_scale(0.55, 0.12, 0.13, purge_gap=20)
                self.assertGreaterEqual(p.split_diagnostics["purged_tune_to_test"], 20)
                folds = p.generate_walk_forward_splits(n_folds=3, purge_gap=20, val_ratio=0.15)
                self.assertGreaterEqual(folds[0]["purged_val_to_test"], 20)

        # CV diagnostics report effective horizon-aware purge_gap (12, NOT hardcoded 5)
        df_s = to_session_frame(df, start="2021-01-04")
        with tempfile.TemporaryDirectory(prefix="qb_p2_1_") as td:
            c = make_stub_cache(Path(td) / "tv_cache", {"AMEX:SPY": df_s})
            res = engine.run_backtest(
                {
                    "dataset_id": "AMEX:SPY",
                    "strategy": "MLHybridStrategy",
                    "start_date": df_s.index.min().strftime("%Y-%m-%d"),
                    "end_date": df_s.index.max().strftime("%Y-%m-%d"),
                    "prediction_horizon_bars": 12,
                    "params": {
                        "model_type": "logistic_regression",
                        "feature_set": "basic",
                        "enable_cv": True,
                        "cv_folds": 3,
                        "n_epochs": 100,
                    },
                },
                cache=c,
            )
            self.assertEqual(res.ml_diagnostics["cross_validation"]["purge_gap"], 12)

        # WalkForwardRequest accepts prediction_horizon_bars=60, purge_gap=60 (rejects 59 < 60)
        req_ok = WalkForwardRequest(
            dataset_id="AMEX:SPY",
            strategy="MLHybridStrategy",
            prediction_horizon_bars=60,
            purge_gap=60,
            params={"model_type": "logistic_regression"},
        )
        self.assertEqual(req_ok.purge_gap, 60)
        with self.assertRaises(Exception):
            WalkForwardRequest(
                dataset_id="AMEX:SPY",
                strategy="MLHybridStrategy",
                prediction_horizon_bars=60,
                purge_gap=59,
                params={"model_type": "logistic_regression"},
            )

    def test_intraday_input_manifest_exact_bounds_partial_day_rollover_dst_and_fx(self):
        import time
        from zoneinfo import ZoneInfo
        from fastapi.testclient import TestClient
        import app as fastapi_app_mod
        from tv_cache import SnapshotIdentityMismatchError

        ET = ZoneInfo("America/New_York")

        def _make_us_1h(start_d: str, end_d: str, *, session: str, seed: int) -> pd.DataFrame:
            holidays = {
                dt.date(2024, 1, 1), dt.date(2024, 1, 15), dt.date(2024, 2, 19),
                dt.date(2024, 3, 29), dt.date(2024, 5, 27), dt.date(2024, 6, 19),
                dt.date(2024, 7, 4), dt.date(2024, 9, 2), dt.date(2024, 11, 28),
                dt.date(2024, 12, 25), dt.date(2025, 1, 1), dt.date(2025, 1, 9), dt.date(2025, 1, 20),
            }
            early = {dt.date(2024, 7, 3), dt.date(2024, 11, 29), dt.date(2024, 12, 24)}
            stamps: list[pd.Timestamp] = []
            for d in pd.bdate_range(start_d, end_d, tz="UTC"):
                if d.date() in holidays:
                    continue
                if session == "extended":
                    open_h, open_m, n_bars = 4, 0, (13 if d.date() in early else 16)
                else:
                    open_h, open_m, n_bars = 9, 30, (4 if d.date() in early else 7)
                op = pd.Timestamp(dt.datetime(d.year, d.month, d.day, open_h, open_m, tzinfo=ET)).tz_convert("UTC")
                for b in range(n_bars):
                    stamps.append(op + pd.Timedelta(hours=b))
            idx = pd.DatetimeIndex(stamps, tz="UTC")
            rng = np.random.default_rng(seed)
            close = 150.0 * np.exp(np.cumsum(rng.normal(0.0002, 0.004, size=len(idx))))
            open_p = close * (1.0 + rng.normal(0.0, 0.001, size=len(idx)))
            return pd.DataFrame(
                {
                    "Open": open_p,
                    "High": np.maximum(open_p, close) * 1.003,
                    "Low": np.minimum(open_p, close) * 0.997,
                    "Close": close,
                    "Volume": rng.integers(100_000, 800_000, size=len(idx)).astype(float),
                },
                index=idx,
            )

        def _make_fx_1h(start_d: str, end_d: str, *, seed: int) -> pd.DataFrame:
            stamps: list[pd.Timestamp] = []
            cur = dt.date.fromisoformat(start_d)
            stop = dt.date.fromisoformat(end_d)
            while cur <= stop:
                if cur.weekday() == 6:  # Sunday 17:00 ET opens FX week
                    op = pd.Timestamp(dt.datetime(cur.year, cur.month, cur.day, 17, 0, tzinfo=ET)).tz_convert("UTC")
                    for b in range(7):
                        stamps.append(op + pd.Timedelta(hours=b))
                elif cur.weekday() < 4:  # Mon..Thu 24h
                    op = pd.Timestamp(dt.datetime(cur.year, cur.month, cur.day, 0, 0, tzinfo=ET)).tz_convert("UTC")
                    for b in range(24):
                        stamps.append(op + pd.Timedelta(hours=b))
                elif cur.weekday() == 4:  # Fri 00:00..16:00 ET closes week
                    op = pd.Timestamp(dt.datetime(cur.year, cur.month, cur.day, 0, 0, tzinfo=ET)).tz_convert("UTC")
                    for b in range(17):
                        stamps.append(op + pd.Timedelta(hours=b))
                cur += dt.timedelta(days=1)
            idx = pd.DatetimeIndex(sorted(set(stamps)), tz="UTC")
            rng = np.random.default_rng(seed)
            close = 1.08 * np.exp(np.cumsum(rng.normal(0.00002, 0.0012, size=len(idx))))
            open_p = close * (1.0 + rng.normal(0.0, 0.0004, size=len(idx)))
            return pd.DataFrame(
                {
                    "Open": open_p,
                    "High": np.maximum(open_p, close) * 1.001,
                    "Low": np.minimum(open_p, close) * 0.999,
                    "Close": close,
                    "Volume": np.full(len(idx), 50_000.0),
                },
                index=idx,
            )

        funds = {"NASDAQ:AAPL": _make_equity_fundamentals(start_date="2021-03-31", n_quarters=18)}
        cal = _make_calendar_df(start_date="2024-01-05", n_events=25)
        sw_axes = {
            "x_axis": {"name": "entry_threshold", "type": "number", "min": 0.45, "max": 0.65, "steps": 2},
            "y_axis": {"name": "exit_threshold", "type": "number", "min": 0.20, "max": 0.40, "steps": 2},
        }
        wfa_extra = {"n_folds": 3, "train_ratio": 0.50, "purge_gap": 5}

        # Case 1: Partial-day 1h US equity (regular, full_quant, crossing Jul 3 early close) across direct, /api/backtest, /api/runs, /api/sweeps, /api/wfa
        df_1h = _make_us_1h("2024-06-03", "2024-09-25", session="regular", seed=17)
        sp_1h = df_1h.copy()
        sp_1h[["Open", "High", "Low", "Close"]] *= 1.05
        df_1h_v2 = df_1h.copy()
        df_1h_v2[["Open", "High", "Low", "Close"]] *= 2.5

        with tempfile.TemporaryDirectory(prefix="qb_p4r_intra_") as td:
            root = Path(td)
            cache_root = root / "tv_cache"
            cache_v1 = make_stub_cache(
                cache_root,
                {"NASDAQ:AAPL": df_1h},
                split_frames={"NASDAQ:AAPL": sp_1h},
                fundamentals=funds,
                calendar_df=cal,
            )
            cache_v1.get_ohlcv("NASDAQ:AAPL", interval="1h", start_date="2024-06-03", end_date="2024-09-25")
            cache_v1.get_ohlcv("NASDAQ:AAPL", interval="1h", start_date="2024-06-03", end_date="2024-09-25", adjustment="splits")

            s_iso = "2024-06-03T15:30:00Z"
            e_iso = "2024-09-20T17:30:00Z"
            base_params = {"model_type": "logistic_regression", "feature_set": "full_quant", "n_epochs": 80}
            cfg_1 = {
                "dataset_id": "NASDAQ:AAPL",
                "strategy": "PureMLStrategy",
                "interval": "1h",
                "start_date": s_iso,
                "end_date": e_iso,
                "params": dict(base_params),
            }
            r_init = engine.run_backtest(cfg_1, cache=cache_v1)
            sw_init = sweep.run_parameter_sweep({**cfg_1, **sw_axes}, cache=cache_v1)
            wfa_init = walk_forward.run_walk_forward_analysis({**cfg_1, **wfa_extra}, cache=cache_v1)
            mid_1 = r_init.metadata["data_provenance"]["input_manifest_id"]
            mb_1 = cache_v1.read_input_manifest(mid_1)
            self.assertEqual(mb_1["primary_ohlcv"]["start_date"], s_iso)
            self.assertEqual(mb_1["primary_ohlcv"]["end_date"], e_iso)
            self.assertEqual(mb_1["split_adjusted_ohlcv"]["start_date"], s_iso)
            self.assertEqual(mb_1["split_adjusted_ohlcv"]["end_date"], e_iso)
            init_ts = [int(pt["timestamp"]) for pt in r_init.to_dict()["equity_curve"]]
            init_ev = r_init.ml_diagnostics["missingness_diagnostics"]["macro_event_count"]

            # Advance pointer to v2 (2.5x prices)
            cache_v2 = make_stub_cache(
                cache_root,
                {"NASDAQ:AAPL": df_1h_v2},
                split_frames={"NASDAQ:AAPL": sp_1h},
                fundamentals=funds,
                calendar_df=cal,
            )
            cache_v2.get_ohlcv("NASDAQ:AAPL", interval="1h", start_date="2024-06-03", end_date="2024-09-25", force_refresh=True)

            off_cache = tv_cache.MarketDataCache(cache_root=cache_root, provider=None)
            r_dir = engine.run_backtest({"strategy": "PureMLStrategy", "input_manifest_id": mid_1, "params": dict(base_params)}, cache=off_cache)
            self.assertEqual(len(r_dir.equity_curve), len(r_init.equity_curve))
            self.assertEqual([int(pt["timestamp"]) for pt in r_dir.to_dict()["equity_curve"]], init_ts)
            self.assertEqual(r_dir.metrics["total_return"], r_init.metrics["total_return"])
            self.assertEqual(r_dir.ml_diagnostics["missingness_diagnostics"]["macro_event_count"], init_ev)

            iso_app = fastapi_app_mod.create_app(db_path=root / "runs.db", cache_root=cache_root, cache=off_cache)
            client = TestClient(iso_app)

            def _wait_j(jid: str) -> dict:
                for _ in range(160):
                    st = client.get(f"/api/runs/{jid}").json()
                    if st["status"] in ("completed", "failed"):
                        self.assertEqual(st["status"], "completed", st)
                        return st
                    time.sleep(0.05)
                self.fail(f"Job {jid} timed out")

            try:
                for mode_name, pin_patch in (
                    ("top", {"input_manifest_id": mid_1, "params": dict(base_params)}),
                    ("nested", {"params": {**base_params, "input_manifest_id": mid_1}}),
                ):
                    with self.subTest(replay_mode=mode_name):
                        bt_r = client.post("/api/backtest", json={"strategy": "PureMLStrategy", **pin_patch})
                        self.assertEqual(bt_r.status_code, 200, bt_r.text)
                        bt_j = bt_r.json()
                        self.assertEqual([int(pt["timestamp"]) for pt in bt_j["equity_curve"]], init_ts)
                        self.assertEqual(bt_j["metrics"]["total_return"], r_init.metrics["total_return"])

                        run_id = client.post("/api/runs", json={"strategy": "PureMLStrategy", "save_to_history": False, **pin_patch}).json()["run_id"]
                        run_j = _wait_j(run_id)["result"]
                        self.assertEqual([int(pt["timestamp"]) for pt in run_j["equity_curve"]], init_ts)
                        self.assertEqual(run_j["metrics"]["total_return"], r_init.metrics["total_return"])

                        sw_id = client.post("/api/sweeps", json={"strategy": "PureMLStrategy", **pin_patch, **sw_axes}).json()["run_id"]
                        sw_j = _wait_j(sw_id)["result"]
                        self.assertEqual(sw_j["cells"], sw_init["cells"])
                        self.assertEqual(sw_j["metadata"]["simulated_bars"], sw_init["metadata"]["simulated_bars"])

                        wf_id = client.post("/api/wfa", json={"strategy": "PureMLStrategy", **pin_patch, **wfa_extra}).json()["run_id"]
                        wf_j = _wait_j(wf_id)["result"]
                        self.assertEqual(wf_j["stitched_metrics"]["total_return"], wfa_init["stitched_metrics"]["total_return"])
                        self.assertEqual(wf_j["metadata"]["simulated_oos_bars"], wfa_init["metadata"]["simulated_oos_bars"])

                # Incompatible identity checks -> 409
                for bad in (
                    {"dataset_id": "AMEX:SPY"},
                    {"interval": "1D"},
                    {"session_type": "extended"},
                    {"adjustment": "splits"},
                    {"fundamental_lag_days": 10},
                ):
                    with self.assertRaises(SnapshotIdentityMismatchError):
                        engine.run_backtest({"strategy": "PureMLStrategy", "input_manifest_id": mid_1, **bad, "params": dict(base_params)}, cache=off_cache)
                    rr = client.post("/api/backtest", json={"strategy": "PureMLStrategy", "input_manifest_id": mid_1, **bad, "params": dict(base_params)})
                    self.assertEqual(rr.status_code, 409, f"{bad} -> {rr.status_code} {rr.text}")
            finally:
                client.close()
                if iso_app.state.job_manager is not None:
                    iso_app.state.job_manager.shutdown(wait=True)
                if iso_app.state.history_store is not None:
                    iso_app.state.history_store.close()

            # Old saved manifest compatibility (date-only bounds + omitted calendar_window_*_utc)
            old_body = dict(mb_1)
            old_p = dict(old_body["primary_ohlcv"])
            old_p["start_date"] = "2024-06-03"
            old_p["end_date"] = "2024-09-20"
            old_body["primary_ohlcv"] = old_p
            if old_body.get("split_adjusted_ohlcv"):
                old_s = dict(old_body["split_adjusted_ohlcv"])
                old_s["start_date"] = "2024-06-03"
                old_s["end_date"] = "2024-09-20"
                old_body["split_adjusted_ohlcv"] = old_s
            old_body.pop("calendar_window_start_utc", None)
            old_body.pop("calendar_window_end_utc", None)
            old_mid, _ = off_cache.write_input_manifest(old_body)
            r_old = engine.run_backtest({"strategy": "PureMLStrategy", "input_manifest_id": old_mid, "params": dict(base_params)}, cache=off_cache)
            self.assertGreater(len(r_old.equity_curve), 0)

        # Case 2: EST winter UTC date rollover (2025-01-23 19:00 ET == 2025-01-24T00:00:00Z, excluding full 2025-01-24 ET session!)
        df_ext = _make_us_1h("2024-12-02", "2025-01-24", session="extended", seed=29)
        df_ext_v2 = df_ext.copy()
        df_ext_v2[["Open", "High", "Low", "Close"]] *= 2.1
        with tempfile.TemporaryDirectory(prefix="qb_p4r_roll_") as td:
            root = Path(td)
            c1 = make_stub_cache(root / "tv_cache", {"NASDAQ:AAPL": df_ext}, split_frames={"NASDAQ:AAPL": df_ext}, fundamentals=funds, calendar_df=cal)
            c1.get_ohlcv("NASDAQ:AAPL", interval="1h", session_type="extended", start_date="2024-12-02", end_date="2025-01-24")
            c1.get_ohlcv("NASDAQ:AAPL", interval="1h", session_type="extended", start_date="2024-12-02", end_date="2025-01-24", adjustment="splits")
            cfg_r = {
                "dataset_id": "NASDAQ:AAPL", "strategy": "MLHybridStrategy", "interval": "1h", "session_type": "extended",
                "start_date": "2024-12-02", "end_date": "2025-01-23",
                "params": {"model_type": "logistic_regression", "feature_set": "macro", "n_epochs": 80},
            }
            ri = engine.run_backtest(cfg_r, cache=c1)
            mid_r = ri.metadata["data_provenance"]["input_manifest_id"]
            mbr = c1.read_input_manifest(mid_r)
            self.assertEqual(mbr["primary_ohlcv"]["end_date"], "2025-01-24T00:00:00Z")
            c2 = make_stub_cache(root / "tv_cache", {"NASDAQ:AAPL": df_ext_v2}, split_frames={"NASDAQ:AAPL": df_ext_v2}, fundamentals=funds, calendar_df=cal)
            c2.get_ohlcv("NASDAQ:AAPL", interval="1h", session_type="extended", start_date="2024-12-02", end_date="2025-01-24", force_refresh=True)
            off = tv_cache.MarketDataCache(cache_root=root / "tv_cache", provider=None)
            rr = engine.run_backtest({"strategy": "MLHybridStrategy", "input_manifest_id": mid_r, "params": cfg_r["params"]}, cache=off)
            self.assertEqual([int(pt["timestamp"]) for pt in rr.to_dict()["equity_curve"]], [int(pt["timestamp"]) for pt in ri.to_dict()["equity_curve"]])
            self.assertEqual(rr.metadata["requested_end_date"], "2025-01-24T00:00:00Z")
            self.assertEqual(rr.metadata["simulated_bars"], ri.metadata["simulated_bars"])
            self.assertLess(
                max(int(pt["timestamp"]) for pt in rr.to_dict()["equity_curve"]),
                int(pd.Timestamp("2025-01-24T09:00:00Z").timestamp()),
            )
            self.assertEqual(rr.metrics["total_return"], ri.metrics["total_return"])

        # Case 3: Spring DST transition (2024-02-20T14:00:00Z EST .. 2024-03-22T20:00:00Z EDT across 2024-03-10)
        df_dst = _make_us_1h("2024-02-20", "2024-03-28", session="extended", seed=37)
        df_dst_v2 = df_dst.copy()
        df_dst_v2[["Open", "High", "Low", "Close"]] *= 1.9
        with tempfile.TemporaryDirectory(prefix="qb_p4r_dst_") as td:
            root = Path(td)
            c1 = make_stub_cache(root / "tv_cache", {"NASDAQ:AAPL": df_dst}, split_frames={"NASDAQ:AAPL": df_dst}, fundamentals=funds, calendar_df=cal)
            c1.get_ohlcv("NASDAQ:AAPL", interval="1h", session_type="extended", start_date="2024-02-20", end_date="2024-03-28")
            cfg_d = {
                "dataset_id": "NASDAQ:AAPL", "strategy": "MLHybridStrategy", "interval": "1h", "session_type": "extended",
                "start_date": "2024-02-20T14:00:00Z", "end_date": "2024-03-22T20:00:00Z",
                "params": {"model_type": "logistic_regression", "feature_set": "macro", "n_epochs": 80},
            }
            di = engine.run_backtest(cfg_d, cache=c1)
            mid_d = di.metadata["data_provenance"]["input_manifest_id"]
            mbd = c1.read_input_manifest(mid_d)
            self.assertEqual(mbd["primary_ohlcv"]["start_date"], "2024-02-20T14:00:00Z")
            self.assertEqual(mbd["primary_ohlcv"]["end_date"], "2024-03-22T20:00:00Z")
            c2 = make_stub_cache(root / "tv_cache", {"NASDAQ:AAPL": df_dst_v2}, split_frames={"NASDAQ:AAPL": df_dst_v2}, fundamentals=funds, calendar_df=cal)
            c2.get_ohlcv("NASDAQ:AAPL", interval="1h", session_type="extended", start_date="2024-02-20", end_date="2024-03-28", force_refresh=True)
            off = tv_cache.MarketDataCache(cache_root=root / "tv_cache", provider=None)
            dr = engine.run_backtest({"strategy": "MLHybridStrategy", "input_manifest_id": mid_d, "params": cfg_d["params"]}, cache=off)
            self.assertEqual([int(pt["timestamp"]) for pt in dr.to_dict()["equity_curve"]], [int(pt["timestamp"]) for pt in di.to_dict()["equity_curve"]])
            self.assertEqual(dr.metrics["total_return"], di.metrics["total_return"])

        # Case 4: Non-US / overnight FX_IDC:EURUSD (FX_24_5, Sun 17:00 ET open 2024-03-03T22:00:00Z crossing DST 2024-03-10)
        df_fx = _make_fx_1h("2024-02-18", "2024-03-22", seed=43)
        df_fx_v2 = df_fx.copy()
        df_fx_v2[["Open", "High", "Low", "Close"]] *= 1.4
        with tempfile.TemporaryDirectory(prefix="qb_p4r_fx_") as td:
            root = Path(td)
            c1 = make_stub_cache(root / "tv_cache", {"FX_IDC:EURUSD": df_fx}, calendar_df=cal)
            c1.get_ohlcv("FX_IDC:EURUSD", interval="1h", start_date="2024-02-18", end_date="2024-03-22")
            cfg_fx = {
                "dataset_id": "FX_IDC:EURUSD", "strategy": "MLHybridStrategy", "interval": "1h",
                "start_date": "2024-03-03T22:00:00Z", "end_date": "2024-03-21T19:00:00Z",
                "params": {"model_type": "logistic_regression", "feature_set": "full_quant", "non_equity_fallback": "macro", "n_epochs": 80},
            }
            fi = engine.run_backtest(cfg_fx, cache=c1)
            self.assertEqual(fi.metadata["data_provenance"]["calendar_id"], "FX_24_5")
            self.assertEqual(fi.ml_diagnostics["effective_feature_set"], "macro")
            mid_fx = fi.metadata["data_provenance"]["input_manifest_id"]
            mbfx = c1.read_input_manifest(mid_fx)
            self.assertEqual(mbfx["primary_ohlcv"]["start_date"], "2024-03-03T22:00:00Z")
            self.assertEqual(mbfx["primary_ohlcv"]["end_date"], "2024-03-21T19:00:00Z")
            c2 = make_stub_cache(root / "tv_cache", {"FX_IDC:EURUSD": df_fx_v2}, calendar_df=cal)
            c2.get_ohlcv("FX_IDC:EURUSD", interval="1h", start_date="2024-02-18", end_date="2024-03-22", force_refresh=True)
            off = tv_cache.MarketDataCache(cache_root=root / "tv_cache", provider=None)
            fr = engine.run_backtest({"strategy": "MLHybridStrategy", "input_manifest_id": mid_fx, "params": cfg_fx["params"]}, cache=off)
            self.assertEqual([int(pt["timestamp"]) for pt in fr.to_dict()["equity_curve"]], [int(pt["timestamp"]) for pt in fi.to_dict()["equity_curve"]])
            self.assertEqual(fr.metrics["total_return"], fi.metrics["total_return"])

    def test_provisional_manifest_rejected_synchronously_on_all_async_endpoints(self):
        import sqlite3
        import time
        from fastapi.testclient import TestClient
        from tv_cache import SnapshotIdentityMismatchError
        import app as fastapi_app_mod
        import sweep
        import walk_forward

        df = to_session_frame(_make_daily_ohlcv(560, seed=91), start="2020-01-02")
        sp_df = df.copy()
        sp_df[["Open", "High", "Low", "Close"]] *= 1.07
        funds = {"NASDAQ:AAPL": _make_equity_fundamentals(start_date="2020-03-31", n_quarters=16)}
        cal = _make_calendar_df(start_date="2020-01-10", n_events=55)
        sw_axes = {
            "x_axis": {"name": "entry_threshold", "type": "number", "min": 0.45, "max": 0.65, "steps": 2},
            "y_axis": {"name": "exit_threshold", "type": "number", "min": 0.20, "max": 0.40, "steps": 2},
        }
        wfa_extra = {"n_folds": 3, "train_ratio": 0.50, "purge_gap": 5}
        base_params = {"model_type": "logistic_regression", "feature_set": "full_quant", "n_epochs": 80}

        with tempfile.TemporaryDirectory(prefix="qb_p4r_prov_") as td:
            root = Path(td)
            cache = make_stub_cache(
                root / "tv_cache",
                {"NASDAQ:AAPL": df},
                split_frames={"NASDAQ:AAPL": sp_df},
                fundamentals=funds,
                calendar_df=cal,
            )
            s_d = df.index.min().strftime("%Y-%m-%d")
            e_d = df.index.max().strftime("%Y-%m-%d")
            init = engine.run_backtest(
                {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "start_date": s_d,
                    "end_date": e_d,
                    "params": dict(base_params),
                },
                cache=cache,
            )
            base_mid = init.metadata["data_provenance"]["input_manifest_id"]
            base_body = cache.read_input_manifest(base_mid)

            # Non-replayable provisional manifest (provisional_bar_included=True)
            prov_body = dict(base_body)
            prov_p = dict(prov_body["primary_ohlcv"])
            prov_p["incomplete_bar_policy"] = "include_incomplete_last_bar_explicit"
            prov_p["provisional_bar_included"] = True
            prov_p["observed_window_bar_count"] = len(df)
            prov_body["primary_ohlcv"] = prov_p
            prov_mid, _ = cache.write_input_manifest(prov_body)
            provisional_ids = [prov_mid]
            for policy in (None, "drop_incomplete_last_bar"):
                other_primary = {**prov_p, "incomplete_bar_policy": policy}
                other_mid, _ = cache.write_input_manifest({**prov_body, "primary_ohlcv": other_primary})
                provisional_ids.append(other_mid)

            # Finalized manifest with include_incomplete_last_bar_explicit and provisional_bar_included=False
            fin_body = dict(base_body)
            fin_p = dict(fin_body["primary_ohlcv"])
            fin_p["incomplete_bar_policy"] = "include_incomplete_last_bar_explicit"
            fin_p["provisional_bar_included"] = False
            fin_p["observed_window_bar_count"] = len(df)
            fin_body["primary_ohlcv"] = fin_p
            fin_mid, _ = cache.write_input_manifest(fin_body)

            off_cache = tv_cache.MarketDataCache(cache_root=root / "tv_cache", provider=None)

            # Direct calls MUST raise SnapshotIdentityMismatchError synchronously
            with self.assertRaises(SnapshotIdentityMismatchError):
                off_cache.replay_input_manifest(prov_mid)
            with self.assertRaises(SnapshotIdentityMismatchError):
                engine.run_backtest({"strategy": "PureMLStrategy", "input_manifest_id": prov_mid, "params": dict(base_params)}, cache=off_cache)
            with self.assertRaises(SnapshotIdentityMismatchError):
                sweep.run_parameter_sweep({"strategy": "PureMLStrategy", "input_manifest_id": prov_mid, "params": dict(base_params), **sw_axes}, cache=off_cache)
            with self.assertRaises(SnapshotIdentityMismatchError):
                walk_forward.run_walk_forward_analysis({"strategy": "PureMLStrategy", "input_manifest_id": prov_mid, "params": dict(base_params), **wfa_extra}, cache=off_cache)

            iso_app = fastapi_app_mod.create_app(db_path=root / "runs.db", cache_root=root / "tv_cache", cache=off_cache)
            client = TestClient(iso_app)

            def _wait_j(jid: str) -> dict:
                for _ in range(160):
                    st = client.get(f"/api/runs/{jid}").json()
                    if st["status"] in ("completed", "failed"):
                        self.assertEqual(st["status"], "completed", st)
                        return st
                    time.sleep(0.05)
                self.fail(f"Job {jid} timed out")

            try:
                jobs_before = len(client.get("/api/jobs").json()["jobs"])
                hist_before = len(client.get("/api/history").json()["runs"])
                with sqlite3.connect(root / "runs.db") as conn:
                    persisted_before = conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]
                for ep, ep_extra in (
                    ("/api/backtest", {}),
                    ("/api/runs", {"save_to_history": True}),
                    ("/api/sweeps", sw_axes),
                    ("/api/wfa", wfa_extra),
                ):
                    for mid in provisional_ids:
                        for mode_name, pin_patch in (
                            ("top", {"input_manifest_id": mid, "params": dict(base_params)}),
                            ("nested", {"params": {**base_params, "input_manifest_id": mid}}),
                        ):
                            with self.subTest(endpoint=ep, mode=mode_name, manifest=mid):
                                resp = client.post(ep, json={"strategy": "PureMLStrategy", **pin_patch, **ep_extra})
                                self.assertEqual(resp.status_code, 409, f"{ep} ({mode_name}) -> {resp.status_code} {resp.text}")
                                self.assertIn("provisional", resp.text.lower())
                                self.assertEqual(len(client.get("/api/jobs").json()["jobs"]), jobs_before)
                                self.assertEqual(len(client.get("/api/history").json()["runs"]), hist_before)
                                with sqlite3.connect(root / "runs.db") as conn:
                                    self.assertEqual(conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0], persisted_before)

                # Finalized manifest (provisional_bar_included=False) MUST still replay cleanly on all 4 endpoints
                bt_ok = client.post("/api/backtest", json={"strategy": "PureMLStrategy", "input_manifest_id": fin_mid, "params": dict(base_params)})
                self.assertEqual(bt_ok.status_code, 200, bt_ok.text)
                self.assertEqual(bt_ok.json()["metrics"]["total_return"], init.metrics["total_return"])

                r_ok = client.post("/api/runs", json={"strategy": "PureMLStrategy", "save_to_history": False, "input_manifest_id": fin_mid, "params": dict(base_params)})
                self.assertEqual(r_ok.status_code, 200, r_ok.text)
                self.assertEqual(_wait_j(r_ok.json()["run_id"])["result"]["metrics"]["total_return"], init.metrics["total_return"])

                sw_ok = client.post("/api/sweeps", json={"strategy": "PureMLStrategy", "input_manifest_id": fin_mid, "params": dict(base_params), **sw_axes})
                self.assertEqual(sw_ok.status_code, 200, sw_ok.text)
                _wait_j(sw_ok.json()["run_id"])

                wf_ok = client.post("/api/wfa", json={"strategy": "PureMLStrategy", "input_manifest_id": fin_mid, "params": dict(base_params), **wfa_extra})
                self.assertEqual(wf_ok.status_code, 200, wf_ok.text)
                _wait_j(wf_ok.json()["run_id"])
            finally:
                client.close()
                if iso_app.state.job_manager is not None:
                    iso_app.state.job_manager.shutdown(wait=True)
                if iso_app.state.history_store is not None:
                    iso_app.state.history_store.close()


if __name__ == "__main__":
    unittest.main()
