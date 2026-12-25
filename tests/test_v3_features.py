import json
import sys
import tempfile
import threading
import time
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

from strategy import MACrossover
from backtester import Backtest
from regimes import compute_regime_breakdown
from ml_metrics import (
    compute_feature_correlation,
    compute_permutation_importance,
    compute_quant_ml_metrics,
)
from preprocessing_pipeline import Pipeline
from torch_models import DeepRegimeClassifier
import engine
import walk_forward
import stress
import portfolio
from history import RunHistoryStore
from jobs import BacktestJobManager
import app as fastapi_app_mod
from fastapi.testclient import TestClient
from tests.tv_stub_support import make_stub_cache, to_session_frame


def _make_ohlcv(n_days: int = 240, seed: int = 11) -> pd.DataFrame:
    dates = pd.date_range("2022-01-03", periods=n_days, freq="B")
    rng = np.random.default_rng(seed)
    drift = np.linspace(100.0, 145.0, n_days)
    wave = 7.0 * np.sin(np.linspace(0, 8 * np.pi, n_days))
    close = np.maximum(20.0, drift + wave + np.cumsum(rng.normal(0.0, 0.7, n_days)))
    open_p = close * (1.0 + rng.normal(0.0, 0.003, n_days))
    high_p = np.maximum(open_p, close) * 1.007
    low_p = np.minimum(open_p, close) * 0.993
    vol = rng.integers(500_000, 2_000_000, size=n_days).astype(float)
    return pd.DataFrame(
        {"Open": open_p, "High": high_p, "Low": low_p, "Close": close, "Volume": vol},
        index=dates,
    )


class TestRegimeBreakdown(unittest.TestCase):
    def test_regime_breakdown_conservation_and_quadrants(self):
        df = _make_ohlcv(180)
        strat = MACrossover(df.copy(), short_window=10, long_window=30)
        bt = Backtest(df.copy(), strat, starting_cash=100_000.0)
        bt.run()
        eq = bt.get_equity_dataframe()

        res = compute_regime_breakdown(df, eq)
        self.assertIsNotNone(res)
        self.assertFalse(res["used_er_fallback"])
        self.assertEqual(sum(r["days"] for r in res["volatility"]), len(eq))
        self.assertEqual(sum(r["days"] for r in res["trend"]), len(eq))
        self.assertEqual(sum(r["days"] for r in res["quadrants"]), len(eq))
        self.assertEqual(len(res["timeline"]), len(eq))

    def test_regime_breakdown_close_only_er_fallback(self):
        df = _make_ohlcv(140)[["Close"]].copy()
        strat = MACrossover(df.copy(), short_window=5, long_window=20)
        bt = Backtest(df.copy(), strat, starting_cash=100_000.0)
        bt.run()
        eq = bt.get_equity_dataframe()

        res = compute_regime_breakdown(df, eq)
        self.assertIsNotNone(res)
        self.assertTrue(res["used_er_fallback"])
        self.assertEqual(sum(r["days"] for r in res["quadrants"]), len(eq))


class TestQuantMlMetrics(unittest.TestCase):
    def test_feature_correlation_matrix_and_collinearity_detection(self):
        rng = np.random.default_rng(3)
        a = rng.normal(size=100)
        b = 2.0 * a + rng.normal(0.0, 0.05, size=100)
        c = rng.normal(size=100)
        target = (a > 0).astype(int)
        df = pd.DataFrame({"feat_a": a, "feat_b": b, "feat_c": c, "target": target})

        corr = compute_feature_correlation(df, ["feat_a", "feat_b", "feat_c"])
        self.assertEqual(corr["labels"], ["feat_a", "feat_b", "feat_c", "target"])
        mat = np.asarray(corr["matrix"])
        self.assertEqual(mat.shape, (4, 4))
        self.assertTrue(np.allclose(mat, mat.T, atol=1e-4))
        self.assertTrue(np.allclose(np.diag(mat), 1.0))
        self.assertEqual(len(corr["high_collinearity_pairs"]), 1)
        self.assertEqual(corr["high_collinearity_pairs"][0]["feature_a"], "feat_a")
        self.assertEqual(corr["high_collinearity_pairs"][0]["feature_b"], "feat_b")

    def test_quant_metrics_ic_quintiles_mcc_calibration(self):
        n = 100
        probs = np.linspace(0.05, 0.95, n)
        fwd = np.linspace(-0.04, 0.06, n)
        y_true = (probs > 0.5).astype(int)
        y_pred = (probs >= 0.5).astype(int)

        qm = compute_quant_ml_metrics(y_true, y_pred, probs, fwd)
        self.assertGreater(qm["spearman_ic"], 0.95)
        self.assertGreater(qm["q5_minus_q1_spread"], 0.05)
        self.assertAlmostEqual(qm["mcc"], 1.0, places=5)
        self.assertAlmostEqual(qm["balanced_accuracy"], 1.0, places=5)
        self.assertGreater(qm["pr_auc"], 0.9)
        self.assertGreaterEqual(qm["brier_score"], 0.0)
        self.assertLessEqual(qm["brier_score"], 1.0)
        self.assertEqual(len(qm["quintiles"]), 5)
        self.assertGreater(qm["avg_regime_streak"], 10.0)

    def test_pytorch_2d_and_3d_permutation_importance(self):
        df = _make_ohlcv(220)
        pipe = Pipeline(df, feature_set="extended", split_policy="legacy_v1")
        pipe.generate_features()
        pipe.generate_target(horizon=5)
        pipe.clean_and_prepare()
        X_tr, X_val, X_te, y_tr, y_val, y_te = pipe.train_val_test_split_scale(0.65, 0.15)

        mlp = DeepRegimeClassifier("mlp", input_dim=X_tr.shape[1], n_epochs=4, random_state=42)
        mlp.fit(X_tr, y_tr, X_val=X_val, y_val=y_val)
        imp_2d = compute_permutation_importance(mlp, X_te, y_te, pipe.feature_names, n_repeats=2, seed=42)
        self.assertEqual(len(imp_2d), len(pipe.feature_names))

        X_tr_3, y_tr_3 = Pipeline.create_sequences(X_tr, y_tr, seq_len=10)
        X_te_3, y_te_3 = Pipeline.create_sequences(X_te, y_te, seq_len=10, prev_features_2d=X_val)
        lstm = DeepRegimeClassifier("lstm", input_dim=X_tr.shape[1], seq_len=10, hidden_dim=16, n_epochs=4, random_state=42)
        lstm.fit(X_tr_3, y_tr_3)
        imp_3d = compute_permutation_importance(lstm, X_te_3, y_te_3, pipe.feature_names, n_repeats=2, seed=42)
        self.assertEqual(len(imp_3d), len(pipe.feature_names))


class TestWalkForwardStressAndPortfolio(unittest.TestCase):
    def test_walk_forward_rolling_and_cancellation(self):
        df = _make_ohlcv(260)
        with patch.object(walk_forward, "load_dataset", return_value=("SYNTH", df)):
            res = walk_forward.run_walk_forward_analysis({
                "dataset_id": "SYNTH",
                "strategy": "MACrossover",
                "mode": "rolling",
                "n_folds": 4,
                "train_ratio": 0.50,
                "purge_gap": 5,
            })
        self.assertEqual(len(res["folds"]), 4)
        total_oos = sum(f["oos_days"] for f in res["folds"])
        self.assertEqual(len(res["stitched_curve"]), total_oos)
        for f in res["folds"]:
            self.assertLess(f["is_end"], f["oos_start"])
        json.dumps(res, allow_nan=False)

        cancel_ev = threading.Event()
        cancel_ev.set()
        with patch.object(walk_forward, "load_dataset", return_value=("SYNTH", df)):
            with self.assertRaises(engine.JobCancelledError):
                walk_forward.run_walk_forward_analysis(
                    {"dataset_id": "SYNTH", "strategy": "MACrossover", "n_folds": 3},
                    cancel_event=cancel_ev,
                )

    def test_monte_carlo_modes_and_friction_stress(self):
        daily = np.linspace(-0.01, 0.015, 60).tolist()
        trades = [0.03, -0.01, 0.025, -0.015, 0.04, 0.01]

        mc1 = stress.run_monte_carlo({
            "method": "trade_bootstrap",
            "n_simulations": 600,
            "seed": 7,
            "starting_capital": 100_000,
            "trade_returns": trades,
            "daily_returns": daily,
        })
        mc2 = stress.run_monte_carlo({
            "method": "daily_block_bootstrap",
            "n_simulations": 600,
            "block_size": 5,
            "seed": 7,
            "starting_capital": 100_000,
            "trade_returns": trades,
            "daily_returns": daily,
        })
        self.assertEqual(mc1["metadata"]["recommended_method"], "daily_block_bootstrap")
        self.assertIsNotNone(mc1["metadata"]["low_trade_warning"])
        self.assertLessEqual(mc1["summary"]["cvar_95_return"], mc1["summary"]["var_95_return"] + 1e-9)
        last_fan = mc2["fan_curves"][-1]
        self.assertLessEqual(last_fan["p5"], last_fan["p50"])
        self.assertLessEqual(last_fan["p50"], last_fan["p95"])

        with self.assertRaises(ValueError):
            stress.run_monte_carlo({"method": "trade_bootstrap", "trade_returns": [], "daily_returns": daily})

        df = _make_ohlcv(100)
        strat = MACrossover(df.copy(), short_window=5, long_window=20)
        bt = Backtest(df.copy(), strat, starting_cash=100_000)
        bt.run()
        eq = bt.get_equity_dataframe().reset_index()
        series = [
            {"date": row.iloc[0].strftime("%Y-%m-%d"), "close": float(row["close"]), "signal": int(row["signal"])}
            for _, row in eq.iterrows()
        ]
        fr = stress.run_friction_stress({"price_series": series, "starting_capital": 100_000, "max_bps": 100, "steps": 11})
        self.assertEqual(len(fr["decay_curve"]), 11)
        self.assertEqual(len(fr["matrix"]["cells"]), 25)
        self.assertGreaterEqual(fr["decay_curve"][0]["total_return"], fr["decay_curve"][-1]["total_return"])
        json.dumps(fr, allow_nan=False)

    def test_portfolio_simulation_weighting_correlation_and_diversification(self):
        dates = pd.date_range("2024-01-02", periods=60, freq="B")
        x = np.linspace(0, 6 * np.pi, 60)
        eq_a = 100_000.0 * np.cumprod(1.0 + 0.001 + 0.01 * np.sin(x))
        eq_b = 100_000.0 * np.cumprod(1.0 + 0.001 - 0.01 * np.sin(x))
        sleeves = [
            {
                "run_id": "run_a",
                "label": "A",
                "ticker": "SPY",
                "strategy_label": "MA",
                "equity_series": [{"date": d.strftime("%Y-%m-%d"), "equity": float(v)} for d, v in zip(dates, eq_a)],
            },
            {
                "run_id": "run_b",
                "label": "B",
                "ticker": "TLT",
                "strategy_label": "RSI",
                "equity_series": [{"date": d.strftime("%Y-%m-%d"), "equity": float(v)} for d, v in zip(dates, eq_b)],
            },
        ]
        port = portfolio.run_portfolio_simulation(
            sleeves,
            {"weighting": "inverse_vol", "rebalance": "monthly", "alignment": "intersection", "starting_capital": 100_000},
        )
        self.assertGreater(port["metrics"]["diversification_ratio"], 1.1)
        corr = np.asarray(port["correlation"]["matrix"])
        self.assertEqual(corr.shape, (2, 2))
        self.assertAlmostEqual(corr[0, 1], corr[1, 0], places=4)
        self.assertAlmostEqual(sum(s["risk_contribution_pct"] for s in port["sleeves"]), 1.0, places=4)
        json.dumps(port, allow_nan=False)


class TestV3JobsQueueAndFastApi(unittest.TestCase):
    def test_v3_endpoints_and_job_persistence(self):
        df = _make_ohlcv(220)
        with tempfile.TemporaryDirectory() as tmpdir:
            stub_cache = make_stub_cache(
                Path(tmpdir) / "tv_cache", {"AMEX:SPY": to_session_frame(df)}
            )
            iso_app = fastapi_app_mod.create_app(
                db_path=Path(tmpdir) / "test_v3.db",
                cache=stub_cache,
            )
            store = iso_app.state.history_store

            # Seed 2 genuine TradingView history runs (real snapshot + manifest provenance)
            r1 = engine.run_backtest({"dataset_id": "AMEX:SPY", "strategy": "MACrossover", "params": {"short_window": 10, "long_window": 30}}, cache=stub_cache).to_dict()
            r2 = engine.run_backtest({"dataset_id": "AMEX:SPY", "strategy": "RSIMeanReversion", "params": {"time_window": 14}}, cache=stub_cache).to_dict()
            store.save_run("r1", {"dataset_id": "AMEX:SPY", "strategy": "MACrossover"}, r1, label="SPY · MA", cache=stub_cache)
            store.save_run("r2", {"dataset_id": "AMEX:SPY", "strategy": "RSIMeanReversion"}, r2, label="SPY · RSI", cache=stub_cache)

            try:
                with patch.object(walk_forward, "load_dataset", return_value=("SPY", df)):
                    client = TestClient(iso_app)

                    # Build portfolio job
                    p_resp = client.post("/api/portfolio/build", json={"run_ids": ["r1", "r2"], "weighting": "equal"})
                    self.assertEqual(p_resp.status_code, 200)
                    pid = p_resp.json()["run_id"]

                    # Submit WFA job
                    w_resp = client.post("/api/wfa", json={"dataset_id": "SPY", "strategy": "MACrossover", "n_folds": 3, "train_ratio": 0.5})
                    self.assertEqual(w_resp.status_code, 200)
                    wid = w_resp.json()["run_id"]

                    # Poll completion
                    for jid in (pid, wid):
                        for _ in range(50):
                            st = client.get(f"/api/jobs/{jid}").json()
                            if st["status"] == "completed":
                                break
                            time.sleep(0.05)
                        self.assertEqual(st["status"], "completed")
                        self.assertIsNotNone(st["result"])

                    jobs_list = client.get("/api/jobs").json()["jobs"]
                    self.assertGreaterEqual(len(jobs_list), 2)

                    # Cancel missing job -> 404
                    self.assertEqual(client.post("/api/jobs/nonexistent/cancel").status_code, 404)

                    # Validation 422 checks
                    bad_mc = client.post("/api/stress/monte-carlo", json={"method": "trade_bootstrap", "trade_returns": [], "daily_returns": [0.01, -0.01]})
                    self.assertEqual(bad_mc.status_code, 422)

                    bad_port = client.post("/api/portfolio/build", json={"run_ids": ["r1", "r2"], "weighting": "custom", "custom_weights": [1.0]})
                    self.assertEqual(bad_port.status_code, 422)
            finally:
                iso_app.state.job_manager.shutdown(wait=True)
                iso_app.state.history_store.close()


if __name__ == "__main__":
    unittest.main()
