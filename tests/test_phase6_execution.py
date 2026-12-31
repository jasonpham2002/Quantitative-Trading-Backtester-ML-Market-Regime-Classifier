"""Offline execution contracts; every cache and database path is disposable."""
from __future__ import annotations

import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

_BOOT = tempfile.TemporaryDirectory(prefix="quant-phase6-execution-")
for _key, _name in (
    ("QUANT_RUNS_DB_PATH", "runs.db"), ("QUANT_TV_CACHE_ROOT", "cache"),
    ("MPLCONFIGDIR", "mpl"), ("XDG_CACHE_HOME", "xdg"),
):
    os.environ.setdefault(_key, str(Path(_BOOT.name) / _name))
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "Trading Strategies Backtesting System"))
sys.path.insert(0, str(ROOT))

import numpy as np
import pandas as pd

from backtester import Backtest
import engine
from portfolio import run_portfolio_simulation
from strategy import Strategy
from stress import run_friction_stress, run_monte_carlo
import sweep
import walk_forward
from tests.tv_stub_support import make_stub_cache, to_session_frame


class SignalStrategy(Strategy):
    def __init__(self, frame, signals=None):
        super().__init__(frame.copy())
        self.signals = signals if signals is not None else (np.arange(len(frame)) % 4 < 2).astype(int)

    def generate_signal(self):
        self.data["signal"] = self.signals
        return self.data["signal"]


def gap_frame(n=5):
    closes = np.resize([100.0, 111.0, 112.0, 124.0, 125.0], n)
    opens = np.resize([99.0, 110.0, 111.0, 125.0, 124.0], n)
    return pd.DataFrame({
        "Open": opens, "High": np.maximum(opens, closes) + 1,
        "Low": np.minimum(opens, closes) - 1, "Close": closes, "Volume": 1000.0,
    }, index=pd.date_range("2025-01-02", periods=n, freq="B", tz="UTC"))


def signal_builder(_strategy, frame, *_args):
    return SignalStrategy(frame), {}


class TestHistoricalFills(unittest.TestCase):
    def test_overnight_spread_slippage_commission_and_final_pending(self):
        df = gap_frame()
        bt = Backtest(df, SignalStrategy(df, [1, 1, 0, 0, 1]), starting_cash=1000,
                      commission=0.002, slippage=0.001, execution_mode="next_bar_open",
                      fallback_half_spread_bps=20)
        bt.run()
        entry, exit_price = 110 * 1.003, 125 * 0.997
        qty = int(1000 // (entry * 1.002))
        trade = bt.trades_list[0]
        self.assertAlmostEqual(trade["entry_price"], entry)
        self.assertAlmostEqual(trade["exit_price"], exit_price)
        self.assertEqual(trade["shares"], qty)
        self.assertEqual(trade["entry_date"], df.index[1])
        self.assertEqual(trade["exit_date"], df.index[3])
        self.assertAlmostEqual(bt.current_cash, 1000 - qty * entry * 1.002 + qty * exit_price * 0.998)
        self.assertAlmostEqual(bt.total_fees, qty * (entry + exit_price) * 0.002)
        self.assertEqual(bt.pending_unfilled_final_signal["bar_index"], 4)
        self.assertEqual(bt.cur_own_stocks, 0)

    def test_legacy_fill_formula_ignores_fallback_spread(self):
        df = gap_frame()
        bt = Backtest(df, SignalStrategy(df, [1, 1, 0, 0, 0]), starting_cash=1000,
                      slippage=0.001, fallback_half_spread_bps=20)
        bt.run()
        self.assertAlmostEqual(bt.trades_list[0]["entry_price"], 100 * 1.001)
        self.assertAlmostEqual(bt.trades_list[0]["exit_price"], 112 * 0.999)
        self.assertIsNone(bt.pending_unfilled_final_signal)

    def test_legacy_default_exact_equity(self):
        df = gap_frame()
        bt = Backtest(df, SignalStrategy(df, [1, 1, 0, 0, 1]), starting_cash=1000)
        bt.run()
        np.testing.assert_array_equal(bt.tot_net_worth.values, [1000, 1110, 1120, 1120, 1120])
        self.assertEqual(bt.trade_history[df.index[0]]["Shares"], 10)

    def test_final_exit_stays_pending_and_open_position_is_only_marked(self):
        df = gap_frame(3)
        bt = Backtest(df, SignalStrategy(df, [1, 1, 0]), starting_cash=1000,
                      execution_mode="next_bar_open")
        bt.run()
        self.assertEqual(bt.pending_unfilled_final_signal["position"], -1)
        self.assertEqual(bt.cur_own_stocks, 9)
        self.assertEqual(bt.trades_list[0]["status"], "Open (MTM)")
        self.assertEqual(len(bt.trade_history), 1)

    def test_only_final_entry_never_fills(self):
        df = gap_frame(1)
        bt = Backtest(df, SignalStrategy(df, [1]), execution_mode="next_bar_open")
        bt.run()
        self.assertEqual(bt.cur_own_stocks, 0)
        self.assertEqual(bt.trades_list, [])
        self.assertEqual(bt.pending_unfilled_final_signal["bar_index"], 0)

    def test_fractional_crypto_step_minimum_and_affordability(self):
        df = gap_frame(3)
        df.loc[:, ["Open", "High", "Low", "Close"]] = 30_000.0
        bt = Backtest(df, SignalStrategy(df, [1, 1, 0]), starting_cash=100,
                      execution_mode="next_bar_open", fractional_qty_allowed=True,
                      qty_step=1e-6, min_order_notional=10, commission=0.001)
        bt.run()
        qty = bt.cur_own_stocks
        self.assertAlmostEqual(qty, 0.00333)
        self.assertGreaterEqual(bt.current_cash, 0)
        self.assertAlmostEqual(qty / 1e-6, round(qty / 1e-6))
        self.assertEqual(bt.trades_list[0]["status"], "Open (MTM)")
        too_small = Backtest(df, SignalStrategy(df, [1, 1, 0]), starting_cash=5,
                            execution_mode="next_bar_open", fractional_qty_allowed=True,
                            qty_step=1e-6, min_order_notional=10)
        too_small.run()
        self.assertEqual(too_small.cur_own_stocks, 0)
        self.assertEqual(too_small.current_cash, 5)

    def test_whole_share_lot_cannot_enable_fractional_positions(self):
        df = gap_frame()
        with self.assertRaisesRegex(ValueError, "whole number"):
            Backtest(df, SignalStrategy(df), fractional_qty_allowed=False, qty_step=0.5)
        bt = Backtest(df, SignalStrategy(df), starting_cash=1000, qty_step=3)
        bt.run()
        self.assertEqual(bt.trade_history[df.index[0]]["Shares"], 9)

    def test_invalid_prices_and_execution_costs_fail_closed(self):
        df = gap_frame()
        for col in ("Open", "Close"):
            for value in (0, -1, np.nan, np.inf):
                with self.subTest(col=col, value=value):
                    bad = df.copy()
                    bad.loc[bad.index[1], col] = value
                    with self.assertRaisesRegex(ValueError, "finite positive"):
                        Backtest(bad, SignalStrategy(bad), execution_mode="next_bar_open").run()
        empty = Backtest(df, SignalStrategy(df), starting_cash=0, execution_mode="next_bar_open")
        empty.run()
        self.assertEqual(empty.cal_metrics()["Total returns"], 0)
        self.assertEqual(empty.cal_metrics()["Max drawdown"], 0)
        for kwargs in ({"starting_cash": -1}, {"starting_cash": np.inf}, {"commission": np.nan}, {"commission": -1},
                       {"slippage": np.inf}, {"slippage": -1}, {"slippage": 0.99, "fallback_half_spread_bps": 200}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                Backtest(df, SignalStrategy(df), execution_mode="next_bar_open", **kwargs)
        with self.assertRaisesRegex(ValueError, "requires an 'Open'"):
            bad = df.drop(columns="Open")
            Backtest(bad, SignalStrategy(bad), execution_mode="next_bar_open").run()


class TestHistoricalConsumerPropagation(unittest.TestCase):
    OPTIONS = {"execution_mode": "next_bar_open", "fractional_qty_allowed": True,
               "qty_step": 1e-6, "min_order_notional": 10.0, "fallback_half_spread_bps": 13.0}

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="quant-phase6-consumers-")
        self.addCleanup(self.tmp.cleanup)
        self.df = to_session_frame(gap_frame(240), start="2024-01-02")
        self.cache = make_stub_cache(Path(self.tmp.name), {"AMEX:SPY": self.df})
        self.cfg = {"dataset_id": "AMEX:SPY", "strategy": "MACrossover", "starting_capital": 1000,
                    "commission_pct": 0.2, "slippage_bps": 10, "params": {"short_window": 2, "long_window": 5},
                    "start_date": self.df.index[0].strftime("%Y-%m-%d"),
                    "end_date": self.df.index[-1].strftime("%Y-%m-%d"), **self.OPTIONS}

    def assert_options(self, metadata):
        for key, value in self.OPTIONS.items():
            self.assertEqual(metadata[key], value, key)

    def test_engine_fills_and_regime_mode(self):
        with patch.object(engine, "_build_base_strategy", side_effect=signal_builder):
            result = engine.run_backtest(self.cfg.copy(), cache=self.cache)
        self.assert_options(result.metadata)
        self.assertEqual(result.regime_breakdown["execution_mode"], "next_bar_open")
        self.assertAlmostEqual(result.trades.iloc[0]["entry_price"], 110 * 1.0023)
        self.assertAlmostEqual(result.trades.iloc[0]["exit_price"], 125 * 0.9977)
        self.assertGreater(result.trades.iloc[0]["shares"] % 1, 0)

    def test_sweep_same_numerical_result_as_engine(self):
        cfg = {**self.cfg, "x_axis": {"name": "short_window", "min": 2, "max": 3, "steps": 2, "type": "integer"},
               "y_axis": {"name": "long_window", "min": 5, "max": 6, "steps": 2, "type": "integer"}}
        with patch.object(engine, "_build_base_strategy", side_effect=signal_builder):
            expected = engine.run_backtest(self.cfg.copy(), cache=self.cache)
        with patch.object(sweep, "_build_base_strategy", side_effect=signal_builder):
            result = sweep.run_parameter_sweep(cfg, cache=self.cache)
        self.assert_options(result["metadata"])
        self.assertEqual(result["metadata"]["data_provenance"]["execution_mode"], "next_bar_open")
        for cell in result["cells"]:
            self.assertTrue(cell["valid"])
            self.assertAlmostEqual(cell["total_return"], expected.metrics["total_return"])
            self.assertIn("pending_unfilled_final_signal", cell)

    def test_wfa_all_technical_is_oos_sizing_and_spread(self):
        created = []

        class RecordingBacktest(Backtest):
            def run(bt):
                super().run()
                created.append(bt)

        with patch.object(walk_forward, "Backtest", RecordingBacktest), \
             patch.object(walk_forward, "_build_base_strategy", side_effect=signal_builder), \
             patch.object(walk_forward, "_build_is_candidates", return_value=[self.cfg["params"]]):
            result = walk_forward.run_walk_forward_analysis({**self.cfg, "n_folds": 3}, cache=self.cache)
        self.assert_options(result["metadata"])
        self.assertEqual(len(created), 6)
        for bt in created:
            self.assert_options(vars(bt))
            self.assertAlmostEqual(bt.trades_list[0]["entry_price"], bt.data["Open"].iloc[1] * 1.0023)
        for fold in result["folds"]:
            self.assertIn("pending_unfilled_final_signal", fold)

    def test_legacy_sweep_cells_and_wfa_folds_keep_archived_shape(self):
        cfg = {**self.cfg, "execution_mode": "same_bar_close_legacy",
               "x_axis": {"name": "short_window", "min": 2, "max": 3, "steps": 2, "type": "integer"},
               "y_axis": {"name": "long_window", "min": 5, "max": 6, "steps": 2, "type": "integer"}}
        with patch.object(sweep, "_build_base_strategy", side_effect=signal_builder):
            result = sweep.run_parameter_sweep(cfg, cache=self.cache)
        expected_keys = {"x_idx", "y_idx", "x_val", "y_val", "valid", "sharpe_ratio", "total_return",
                         "max_drawdown", "win_rate", "profit_factor", "profit_factor_infinite", "total_trades", "robustness_sharpe"}
        for cell in result["cells"]:
            self.assertEqual(set(cell), expected_keys)
        with patch.object(walk_forward, "_build_base_strategy", side_effect=signal_builder), \
             patch.object(walk_forward, "_build_is_candidates", return_value=[self.cfg["params"]]):
            wfa = walk_forward.run_walk_forward_analysis({**cfg, "n_folds": 3}, cache=self.cache)
        for fold in wfa["folds"]:
            self.assertNotIn("pending_unfilled_final_signal", fold)

    def test_cv_folds_use_identical_sizing_and_costs(self):
        df = gap_frame()
        state = {"requested_feature_set": "basic", "effective_feature_set": "basic"}
        fold = {"train_df": df, "test_df": df, "val_df": None, "X_train": np.ones((5, 4)),
                "y_train": np.array([1, 1, 0, 0, 1]), "X_val": None, "y_val": None,
                "X_test": np.ones((5, 4)), "y_test": np.array([1, 1, 0, 0, 1]), "transform_state": state}
        pipe = SimpleNamespace(split_policy="purged_v2", generate_walk_forward_splits=lambda **_: [fold])
        fitted = {"oos_probs": np.ones(5), "oos_preds": np.ones(5), "eval_oos": {
            "Accuracy": 1, "Baseline (Always Bullish)": 0.6, "F1-Score": 1}, "roc_auc": 1, "best_fold_params": {}}
        with patch.object(engine, "_fit_predict_fold_ml", return_value=fitted), \
             patch.object(engine, "_build_ml_strategy", side_effect=signal_builder):
            result = engine._run_walk_forward_cv(
                ml_pipe=pipe, full_df=df, ticker="SPY", strategy_id="PureMLStrategy", model_type="logreg",
                params={}, cv_mode="expanding", cv_folds=1, cv_purge_gap=5, threshold=0.5, smooth_window=1,
                starting_capital=1000, commission_frac=0.002, slippage_frac=0.001, **self.OPTIONS)
        expected = Backtest(df, SignalStrategy(df), starting_cash=1000, commission=0.002, slippage=0.001, **self.OPTIONS)
        expected.run()
        self.assert_options(result)
        self.assertAlmostEqual(result["folds"][0]["total_return"], expected.cal_metrics()["Total returns"])

    def test_ml_backtest_cv_and_wfa_forward_all_execution_settings(self):
        created = []

        class RecordingBacktest(Backtest):
            def run(bt):
                super().run()
                created.append(bt)

        cfg = {**self.cfg, "strategy": "PureMLStrategy", "prediction_horizon_bars": 1,
               "params": {"model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 3,
                          "entry_threshold": 0.05, "exit_threshold": 0.01, "smooth_window": 1,
                          "enable_cv": True, "cv_folds": 3}}
        with patch.object(engine, "Backtest", RecordingBacktest):
            result = engine.run_backtest(cfg.copy(), cache=self.cache)
        self.assert_options(result.metadata)
        self.assert_options(result.ml_diagnostics["cross_validation"])
        self.assertEqual(len(created), 4)
        with patch.object(walk_forward, "Backtest", RecordingBacktest):
            wfa = walk_forward.run_walk_forward_analysis({**cfg, "n_folds": 3}, cache=self.cache)
        self.assert_options(wfa["metadata"])
        self.assertEqual(len(created), 10)
        for bt in created:
            self.assert_options(vars(bt))
            self.assertGreaterEqual(bt.current_cash, 0)
            for trade in bt.trades_list:
                self.assertAlmostEqual(trade["entry_price"], bt.data.at[trade["entry_date"], "Open"] * 1.0023)

    def test_friction_preserves_gaps_and_pending_decision(self):
        df = gap_frame()
        bars = [{"date": ts.isoformat(), "timestamp": int(ts.timestamp()), "open": row.Open,
                 "close": row.Close, "signal": sig}
                for (ts, row), sig in zip(df.iterrows(), [1, 1, 0, 0, 1])]
        result = run_friction_stress({"price_series": bars, "starting_capital": 1000,
                                      "max_bps": 50, "steps": 5, **self.OPTIONS})
        expected = Backtest(df, SignalStrategy(df, [1, 1, 0, 0, 1]), starting_cash=1000, **self.OPTIONS)
        expected.run()
        self.assert_options(result["metadata"])
        self.assertAlmostEqual(result["decay_curve"][0]["total_return"], expected.cal_metrics()["Total returns"])
        self.assertEqual(result["decay_curve"][0]["pending_unfilled_final_signal"]["bar_index"], 4)
        bars[1].pop("open")
        with self.assertRaisesRegex(ValueError, "positive 'open'"):
            run_friction_stress({"price_series": bars, "max_bps": 50, "steps": 5, **self.OPTIONS})

    def test_monte_carlo_records_source_execution_mode(self):
        result = run_monte_carlo({"execution_mode": "next_bar_open", "bar_returns": [0.01, -0.01] * 5,
                                  "n_simulations": 500, "block_size": 2})
        self.assertEqual(result["metadata"]["execution_mode"], "next_bar_open")

    def test_portfolio_discloses_mixed_execution_modes(self):
        points = [{"date": ts.isoformat(), "equity": 1000 + i} for i, ts in enumerate(self.df.index[:10])]
        sleeves = [{"run_id": "a", "equity_series": points, "execution_mode": "next_bar_open"},
                   {"run_id": "b", "equity_series": points, "execution_mode": "same_bar_close_legacy"}]
        result = run_portfolio_simulation(sleeves, {})
        self.assertEqual(result["metadata"]["execution_mode"], "mixed")
        self.assertEqual(result["metadata"]["sleeve_execution_modes"], {"a": "next_bar_open", "b": "same_bar_close_legacy"})
        self.assertEqual(result["sleeves"][0]["execution_mode"], "next_bar_open")
        sleeves[1]["execution_mode"] = "next_bar_open"
        self.assertEqual(run_portfolio_simulation(sleeves, {})["metadata"]["execution_mode"], "next_bar_open")


if __name__ == "__main__":
    unittest.main()
