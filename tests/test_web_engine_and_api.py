import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
ML_DIR = REPO_ROOT / "Market_Regime_Prediction"
WEB_BACKEND_DIR = REPO_ROOT / "web" / "backend"

for _p in (str(REPO_ROOT), str(BACKTEST_DIR), str(ML_DIR), str(WEB_BACKEND_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from strategy import MACrossover, RSIMeanReversion
from backtester import Backtest
import engine
from fastapi.testclient import TestClient
from app import app as fastapi_app


def _make_synthetic_ohlcv(n_days: int = 120) -> pd.DataFrame:
    dates = pd.date_range("2023-01-02", periods=n_days, freq="B")
    trend = np.linspace(100.0, 130.0, n_days)
    wave = 8.0 * np.sin(np.linspace(0, 6 * np.pi, n_days))
    close = trend + wave
    return pd.DataFrame(
        {
            "Open": close * 0.998,
            "High": close * 1.006,
            "Low": close * 0.994,
            "Close": close,
            "Volume": np.full(n_days, 1_000_000.0),
        },
        index=dates,
    )


class TestBacktesterExtensions(unittest.TestCase):
    def test_zero_cost_parity_and_trades_dataframe(self):
        df = _make_synthetic_ohlcv(120)
        strat = MACrossover(df.copy(), short_window=5, long_window=15)
        bt = Backtest(df.copy(), strat, starting_cash=100_000.0)
        bt.run()

        trades_df = bt.get_trades_dataframe()
        eq_df = bt.get_equity_dataframe()

        self.assertGreater(len(trades_df), 0)
        self.assertAlmostEqual(bt.total_fees, 0.0, places=8)
        self.assertAlmostEqual(
            float(trades_df["net_pnl"].sum()),
            float(bt.tot_net_worth.iloc[-1]) - 100_000.0,
            places=5,
        )
        self.assertEqual(len(eq_df), len(df))
        self.assertIn("benchmark_equity", eq_df.columns)
        self.assertIn("drawdown", eq_df.columns)

    def test_commission_and_slippage_reconciliation(self):
        df = _make_synthetic_ohlcv(120)
        strat0 = MACrossover(df.copy(), short_window=5, long_window=15)
        bt0 = Backtest(df.copy(), strat0, starting_cash=100_000.0)
        bt0.run()

        strat_cost = MACrossover(df.copy(), short_window=5, long_window=15)
        bt_cost = Backtest(
            df.copy(),
            strat_cost,
            starting_cash=100_000.0,
            commission=0.001,  # 0.10%
            slippage=0.0005,   # 5 bps
        )
        bt_cost.run()

        trades_cost = bt_cost.get_trades_dataframe()
        self.assertGreater(bt_cost.total_fees, 0.0)
        self.assertAlmostEqual(float(trades_cost["fees"].sum()), bt_cost.total_fees, places=5)
        self.assertLess(float(bt_cost.tot_net_worth.iloc[-1]), float(bt0.tot_net_worth.iloc[-1]))
        self.assertAlmostEqual(
            float(trades_cost["net_pnl"].sum()),
            float(bt_cost.tot_net_worth.iloc[-1]) - 100_000.0,
            places=5,
        )

    def test_rsi_custom_thresholds(self):
        df = _make_synthetic_ohlcv(150)
        s_default = RSIMeanReversion(df.copy(), time_window=14)
        sig_default = s_default.generate_signal()

        s_custom = RSIMeanReversion(df.copy(), time_window=14, oversold=40, overbought=60)
        sig_custom = s_custom.generate_signal()

        self.assertEqual(s_default.oversold, 30)
        self.assertEqual(s_default.overbought, 70)
        self.assertFalse(sig_default.equals(sig_custom))


class TestEngineFacade(unittest.TestCase):
    def test_list_datasets_includes_spy(self):
        ds = engine.list_datasets()
        ids = [d["id"] for d in ds]
        self.assertIn("SPY", ids)

    def test_run_backtest_macrossover_spy_baseline(self):
        res = engine.run_backtest({
            "dataset_id": "SPY",
            "strategy": "MACrossover",
            "starting_capital": 100_000.0,
            "commission_pct": 0.0,
            "slippage_bps": 0.0,
            "params": {"short_window": 20, "long_window": 50},
        })
        payload = res.to_dict()
        # Strict JSON serialization without NaN/Inf
        serialized = json.dumps(payload, allow_nan=False)
        self.assertGreater(len(serialized), 100)
        self.assertAlmostEqual(payload["metrics"]["total_return"], 0.1854, places=3)
        self.assertAlmostEqual(payload["metrics"]["sharpe_ratio"], 0.3623, places=3)
        self.assertAlmostEqual(payload["metrics"]["max_drawdown"], -0.2880, places=3)

    def test_run_backtest_rsi_with_costs(self):
        res = engine.run_backtest({
            "dataset_id": "SPY",
            "strategy": "RSIMeanReversion",
            "starting_capital": 100_000.0,
            "commission_pct": 0.05,
            "slippage_bps": 5.0,
            "params": {"time_window": 14, "oversold": 30, "overbought": 70},
        })
        payload = res.to_dict()
        json.dumps(payload, allow_nan=False)
        self.assertGreater(payload["metrics"]["total_fees"], 0.0)
        self.assertGreater(len(payload["trades"]), 0)

    def test_run_backtest_ml_hybrid_numpy_and_pytorch(self):
        res_np = engine.run_backtest({
            "dataset_id": "SPY",
            "strategy": "MLHybridStrategy",
            "starting_capital": 100_000.0,
            "params": {
                "base_strategy": "MACrossover",
                "short_window": 20,
                "long_window": 50,
                "model_type": "logistic_regression",
                "feature_set": "basic",
                "n_epochs": 300,
            },
        })
        payload_np = res_np.to_dict()
        json.dumps(payload_np, allow_nan=False)
        self.assertIsNotNone(payload_np["ml_diagnostics"])
        self.assertEqual(payload_np["ml_diagnostics"]["model_type"], "logistic_regression")
        self.assertGreater(len(payload_np["ml_diagnostics"]["feature_weights"]), 0)

        res_lstm = engine.run_backtest({
            "dataset_id": "SPY",
            "strategy": "MLHybridStrategy",
            "starting_capital": 100_000.0,
            "params": {
                "base_strategy": "MACrossover",
                "short_window": 20,
                "long_window": 50,
                "model_type": "lstm",
                "feature_set": "extended",
                "torch_epochs": 6,
                "seq_len": 20,
            },
        })
        payload_lstm = res_lstm.to_dict()
        json.dumps(payload_lstm, allow_nan=False)
        self.assertIsNotNone(payload_lstm["ml_diagnostics"])
        self.assertEqual(payload_lstm["ml_diagnostics"]["model_type"], "lstm")
        self.assertGreater(len(payload_lstm["ml_diagnostics"]["loss_history"]), 0)


class TestFastApiEndpoints(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.client = TestClient(fastapi_app)

    def test_metadata_endpoints(self):
        r_ds = self.client.get("/api/datasets")
        self.assertEqual(r_ds.status_code, 200)
        self.assertTrue(any(d["id"] == "SPY" for d in r_ds.json()["datasets"]))

        r_st = self.client.get("/api/strategies")
        self.assertEqual(r_st.status_code, 200)
        ids = [s["id"] for s in r_st.json()["strategies"]]
        self.assertEqual(ids, ["MACrossover", "RSIMeanReversion", "MLHybridStrategy", "PureMLStrategy"])

    def test_sync_backtest_and_validation_error(self):
        r_ok = self.client.post("/api/backtest", json={
            "dataset_id": "SPY",
            "strategy": "MACrossover",
            "params": {"short_window": 20, "long_window": 50},
        })
        self.assertEqual(r_ok.status_code, 200)
        self.assertIn("metrics", r_ok.json())

        r_bad = self.client.post("/api/backtest", json={
            "dataset_id": "SPY",
            "strategy": "MACrossover",
            "params": {"short_window": 60, "long_window": 20},
        })
        self.assertEqual(r_bad.status_code, 422)

    def test_async_run_lifecycle(self):
        r_create = self.client.post("/api/runs", json={
            "dataset_id": "SPY",
            "strategy": "RSIMeanReversion",
            "params": {"time_window": 14, "oversold": 30, "overbought": 70},
        })
        self.assertEqual(r_create.status_code, 200)
        run_id = r_create.json()["run_id"]

        # Poll job until completed (short local run)
        import time
        job = None
        for _ in range(50):
            r_get = self.client.get(f"/api/runs/{run_id}")
            self.assertEqual(r_get.status_code, 200)
            job = r_get.json()
            if job["status"] in ("completed", "failed"):
                break
            time.sleep(0.05)

        self.assertIsNotNone(job)
        self.assertEqual(job["status"], "completed")
        self.assertIn("metrics", job["result"])


class TestOnDemandYfinanceCaching(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.client = TestClient(fastapi_app)

    def test_datasets_endpoint_lists_cached_and_watchlist(self):
        r = self.client.get("/api/datasets")
        self.assertEqual(r.status_code, 200)
        datasets = r.json()["datasets"]
        by_id = {d["id"]: d for d in datasets}
        self.assertIn("SPY", by_id)
        self.assertTrue(by_id["SPY"]["cached"])
        self.assertEqual(by_id["SPY"]["source"], "local")
        for sym in ("QQQ", "AAPL", "MSFT", "NVDA", "GLD"):
            self.assertIn(sym, by_id)
            self.assertIn("cached", by_id[sym])

    def test_on_demand_fetch_caches_csv_and_reuses_cache(self):
        df_mock = _make_synthetic_ohlcv(90)
        # Simulate MultiIndex response as yf.download(..., group_by='ticker') returns
        multi_cols = pd.MultiIndex.from_product([["TSLA"], df_mock.columns])
        df_multi = pd.DataFrame(df_mock.values, index=df_mock.index, columns=multi_cols)

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_data = Path(tmpdir)
            with patch.object(engine, "DATA_DIR", tmp_data), patch("pipeline.yf.download", return_value=df_multi) as dl_mock:
                events = []
                res1 = engine.run_backtest(
                    {
                        "dataset_id": "tsla",
                        "strategy": "MACrossover",
                        "start_date": df_mock.index.min().strftime("%Y-%m-%d"),
                        "end_date": df_mock.index.max().strftime("%Y-%m-%d"),
                        "params": {"short_window": 5, "long_window": 15},
                    },
                    progress_cb=events.append,
                )
                self.assertEqual(dl_mock.call_count, 1)
                _, kwargs = dl_mock.call_args
                self.assertTrue(kwargs.get("auto_adjust"))
                self.assertTrue((tmp_data / "TSLA.csv").exists())
                self.assertTrue(any(ev.get("stage") == "fetching" for ev in events))
                self.assertEqual(res1.metadata["ticker"], "TSLA")

                # Second run within cached dates must read locally with 0 yf.download calls
                res2 = engine.run_backtest({
                    "dataset_id": "TSLA",
                    "strategy": "MACrossover",
                    "start_date": df_mock.index.min().strftime("%Y-%m-%d"),
                    "end_date": df_mock.index.max().strftime("%Y-%m-%d"),
                    "params": {"short_window": 5, "long_window": 15},
                })
                self.assertEqual(dl_mock.call_count, 1)
                self.assertAlmostEqual(res1.metrics["total_return"], res2.metrics["total_return"], places=6)

                # Catalog now reflects TSLA as cached locally
                catalog = {d["id"]: d for d in engine.list_datasets()}
                self.assertIn("TSLA", catalog)
                self.assertTrue(catalog["TSLA"]["cached"])

                # Expanding dates outside cached range (>5 days earlier) triggers re-fetch
                wider_dates = pd.date_range("2022-09-01", periods=180, freq="B")
                wider_df = _make_synthetic_ohlcv(180)
                wider_df.index = wider_dates
                wider_multi = pd.DataFrame(
                    wider_df.values,
                    index=wider_df.index,
                    columns=pd.MultiIndex.from_product([["TSLA"], wider_df.columns]),
                )
                dl_mock.return_value = wider_multi
                engine.run_backtest({
                    "dataset_id": "TSLA",
                    "strategy": "MACrossover",
                    "start_date": "2022-09-01",
                    "end_date": df_mock.index.max().strftime("%Y-%m-%d"),
                    "params": {"short_window": 5, "long_window": 15},
                })
                self.assertEqual(dl_mock.call_count, 2)

    def test_invalid_or_empty_ticker_returns_422(self):
        # Empty & malformed symbols fail Pydantic validation with 422 on both endpoints
        for bad in ("", "   ", "INVALID TICKER!!"):
            r_sync = self.client.post("/api/backtest", json={"dataset_id": bad, "strategy": "MACrossover"})
            self.assertEqual(r_sync.status_code, 422)
            r_async = self.client.post("/api/runs", json={"dataset_id": bad, "strategy": "MACrossover"})
            self.assertEqual(r_async.status_code, 422)

        # Valid-looking unknown ticker where yfinance returns empty returns 422 from /api/backtest
        with tempfile.TemporaryDirectory() as tmpdir:
            with patch.object(engine, "DATA_DIR", Path(tmpdir)), patch("pipeline.yf.download", return_value=pd.DataFrame()):
                r_unknown = self.client.post("/api/backtest", json={
                    "dataset_id": "BADSYMBOL99",
                    "strategy": "MACrossover",
                })
                self.assertEqual(r_unknown.status_code, 422)
                self.assertIn("BADSYMBOL99", r_unknown.json()["detail"])


if __name__ == "__main__":
    unittest.main()
