import os
import sys
import tempfile
import threading
import time
import warnings
import unittest
from pathlib import Path
from unittest.mock import patch

# Guard OpenMP before importing torch/xgboost/lightgbm in one process on macOS arm64.
os.environ.setdefault("KMP_DUPLICATE_LIB_OK", "TRUE")
os.environ.setdefault("OMP_NUM_THREADS", "1")

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
ML_DIR = REPO_ROOT / "Market_Regime_Prediction"
WEB_BACKEND_DIR = REPO_ROOT / "web" / "backend"

for _p in (str(REPO_ROOT), str(BACKTEST_DIR), str(ML_DIR), str(WEB_BACKEND_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from strategy import MACrossover, PureMLStrategy
from backtester import Backtest
from ensemble_models import SoftVotingRegimeEnsemble, TreeRegimeClassifier
from hpo import tune_tree_model
import engine
import sweep
import walk_forward
from history import RunHistoryStore
from jobs import BacktestJobManager
import app as fastapi_app_mod
from fastapi.testclient import TestClient
from tests.tv_stub_support import make_stub_cache, to_session_frame


def _make_ohlcv(n_days: int = 260, seed: int = 19) -> pd.DataFrame:
    dates = pd.date_range("2022-01-03", periods=n_days, freq="B")
    rng = np.random.default_rng(seed)
    wave = np.sin(np.linspace(0, 6 * np.pi, n_days)) * 5.0
    close = np.linspace(100.0, 142.0, n_days) + wave + np.cumsum(rng.normal(0.02, 0.7, size=n_days))
    close = np.maximum(close, 25.0)
    open_p = close + rng.normal(0.0, 0.3, size=n_days)
    high = np.maximum(open_p, close) + np.abs(rng.normal(0.4, 0.25, size=n_days))
    low = np.minimum(open_p, close) - np.abs(rng.normal(0.4, 0.25, size=n_days))
    vol = rng.integers(1_200_000, 4_500_000, size=n_days).astype(float)
    return pd.DataFrame(
        {"Open": open_p, "High": high, "Low": low, "Close": close, "Volume": vol},
        index=dates,
    )


class TestPureMLAndEnsembles(unittest.TestCase):
    def setUp(self):
        self.df = _make_ohlcv(260, seed=29)

    def test_pure_ml_hysteresis_single_threshold_and_validation(self):
        probs = np.array([0.30, 0.50, 0.40, 0.34, 0.46, 0.39, 0.20, 0.60])
        sub = self.df.iloc[:len(probs)].copy()
        strat = PureMLStrategy(sub, probs, entry_threshold=0.45, exit_threshold=0.35, smooth_window=1)
        sig = strat.generate_signal()
        # t0=0.30 -> 0; t1=0.50 -> 1; t2=0.40 -> hold(1); t3=0.34 -> 0; t4=0.46 -> 1; t5=0.39 -> hold(1); t6=0.20 -> 0; t7=0.60 -> 1
        np.testing.assert_array_equal(sig, [0, 1, 1, 0, 1, 1, 0, 1])

        # Equal entry & exit thresholds collapse to single-threshold behavior without NaNs
        eq_strat = PureMLStrategy(sub, probs, entry_threshold=0.40, exit_threshold=0.40, smooth_window=1)
        np.testing.assert_array_equal(eq_strat.generate_signal(), [0, 1, 1, 0, 1, 0, 0, 1])

        # Invalid thresholds raise cleanly
        with self.assertRaises(ValueError):
            PureMLStrategy(sub, probs, entry_threshold=0.30, exit_threshold=0.50)

        # Shorter probabilities pad leading zeros with a UserWarning
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            short_strat = PureMLStrategy(sub, probs[-4:], entry_threshold=0.45, exit_threshold=0.35, smooth_window=1)
            self.assertTrue(any("less than asset_data length" in str(item.message) for item in w))
            self.assertEqual(len(short_strat.generate_signal()), len(sub))

        bt = Backtest(sub.copy(), strat, starting_cash=100_000.0, commission=0.001, slippage=0.0005)
        bt.run()
        m = bt.cal_metrics()
        self.assertIn("Sharpe Ratio", m)
        self.assertGreater(bt.total_fees, 0.0)

    def test_tree_regime_classifiers_and_single_class_fallback(self):
        rng = np.random.default_rng(7)
        X_tr = rng.normal(size=(120, 10))
        y_tr = (X_tr[:, 0] + 0.6 * X_tr[:, 1] > 0).astype(int)
        X_val = rng.normal(size=(30, 10))
        y_val = (X_val[:, 0] + 0.6 * X_val[:, 1] > 0).astype(int)
        X_te = rng.normal(size=(40, 10))
        y_te = (X_te[:, 0] + 0.6 * X_te[:, 1] > 0).astype(int)

        for model_name in ("xgboost", "lightgbm", "random_forest"):
            clf = TreeRegimeClassifier(model_name=model_name, n_estimators=40, max_depth=3, patience=10)
            clf.fit(X_tr, y_tr, X_val=X_val, y_val=y_val)
            probs = clf.predict_proba(X_te).ravel()
            preds = clf.predict(X_te, threshold=0.5, smooth_window=2).ravel()
            self.assertEqual(len(probs), len(X_te))
            self.assertTrue(np.all((probs >= 0.0) & (probs <= 1.0)))
            self.assertAlmostEqual(float(clf.feature_importances_.sum()), 1.0, places=5)
            ev = clf.evaluate(y_te, preds, y_prob=probs)
            self.assertIn("ROC-AUC", ev)
            if model_name in {"xgboost", "lightgbm"}:
                self.assertGreater(len(clf.train_loss_history), 0)
                self.assertGreater(len(clf.val_loss_history), 0)

        # Single-class fallback should not crash
        deg = TreeRegimeClassifier(model_name="xgboost", n_estimators=20)
        deg.fit(X_tr, np.ones(len(X_tr), dtype=int))
        self.assertTrue(np.allclose(deg.predict_proba(X_te), 1.0))

    def test_soft_voting_ensemble_mixed_tabular_and_torch(self):
        rng = np.random.default_rng(13)
        X_tr = rng.normal(size=(110, 8))
        y_tr = (X_tr[:, 0] - 0.5 * X_tr[:, 1] > 0).astype(int)
        X_val = rng.normal(size=(25, 8))
        y_val = (X_val[:, 0] - 0.5 * X_val[:, 1] > 0).astype(int)
        X_te = rng.normal(size=(30, 8))
        y_te = (X_te[:, 0] - 0.5 * X_te[:, 1] > 0).astype(int)

        with self.assertRaises(ValueError):
            SoftVotingRegimeEnsemble(member_models=["xgboost"])

        for weighting in ("val_auc", "equal"):
            ens = SoftVotingRegimeEnsemble(
                member_models=["xgboost", "lightgbm", "logistic_regression", "lstm"],
                weighting=weighting,
            )
            ens.fit_members(
                X_tr,
                y_tr,
                X_val,
                y_val,
                params={"n_epochs": 150, "torch_epochs": 6, "tree_n_estimators": 30, "seq_len": 8},
            )
            ctx = np.vstack([X_tr, X_val])
            probs = ens.predict_proba(X_te, prev_ctx_2d=ctx).ravel()
            self.assertEqual(len(probs), len(X_te))
            summary = ens.get_member_summary(X_te, y_te, threshold=0.45, smooth_window=3, prev_ctx_2d=ctx)
            self.assertEqual(len(summary["members"]), 4)
            weight_sum = sum(m["weight"] for m in summary["members"])
            self.assertAlmostEqual(weight_sum, 1.0, places=5)
            if weighting == "equal":
                for m in summary["members"]:
                    self.assertAlmostEqual(m["weight"], 0.25, places=5)

    def test_tree_hpo_and_cancellation(self):
        rng = np.random.default_rng(21)
        X_tr = rng.normal(size=(100, 6))
        y_tr = (X_tr[:, 0] > 0).astype(int)
        X_val = rng.normal(size=(25, 6))
        y_val = (X_val[:, 0] > 0).astype(int)
        X_tune = rng.normal(size=(25, 6))
        y_tune = (X_tune[:, 0] > 0).astype(int)

        for m in ("xgboost", "lightgbm", "random_forest"):
            res = tune_tree_model(m, X_tr, y_tr, X_val, y_val, X_tune, y_tune, n_trials=3, patience=8)
            self.assertEqual(res["hpo_family"], "tree")
            self.assertEqual(len(res["trials"]), 3)

        ev = threading.Event()
        ev.set()
        with self.assertRaises(RuntimeError):
            tune_tree_model("xgboost", X_tr, y_tr, X_val, y_val, X_tune, y_tune, n_trials=3, cancel_event=ev)

    def test_end_to_end_api_pure_ml_ensembles_sweep_wfa_stress_portfolio(self):
        tmp_dir = tempfile.TemporaryDirectory()
        stub_cache = make_stub_cache(
            Path(tmp_dir.name) / "tv_cache",
            {"AMEX:SPY": to_session_frame(self.df), "NASDAQ:QQQ": to_session_frame(self.df * 1.5)},
        )
        iso_app = fastapi_app_mod.create_app(
            db_path=Path(tmp_dir.name) / "runs_test.db",
            cache=stub_cache,
        )
        jm = iso_app.state.job_manager
        store = iso_app.state.history_store
        orig_engine_load = engine.load_dataset
        mock_loader = lambda dataset_id, **kwargs: (dataset_id.upper(), self.df.copy())

        try:
            with (
                patch.object(engine, "load_dataset", side_effect=mock_loader),
                patch.object(sweep, "load_dataset", side_effect=mock_loader),
                patch.object(walk_forward, "load_dataset", side_effect=mock_loader),
            ):
                client = TestClient(iso_app)

                # 1. Strategy schemas include PureMLStrategy + ensemble classifiers
                s_resp = client.get("/api/strategies")
                self.assertEqual(s_resp.status_code, 200)
                schemas = {s["id"]: s for s in s_resp.json()["strategies"]}
                self.assertIn("PureMLStrategy", schemas)
                pure_models = next(p for p in schemas["PureMLStrategy"]["params"] if p["name"] == "model_type")
                model_vals = {o["value"] for o in pure_models["options"]}
                self.assertTrue({"xgboost", "lightgbm", "random_forest", "voting_ensemble"}.issubset(model_vals))

                # 2. PureMLStrategy + XGBoost with separated-set HPO + CV enabled
                bt_pure = client.post("/api/backtest", json={
                    "dataset_id": "SPY",
                    "strategy": "PureMLStrategy",
                    "starting_capital": 100000,
                    "params": {
                        "model_type": "xgboost",
                        "feature_set": "extended",
                        "entry_threshold": 0.45,
                        "exit_threshold": 0.35,
                        "smooth_window": 3,
                        "enable_hpo": True,
                        "hpo_budget": "quick",
                        "enable_cv": True,
                        "cv_folds": 3,
                    },
                })
                self.assertEqual(bt_pure.status_code, 200)
                p_payload = bt_pure.json()
                self.assertEqual(p_payload["metadata"]["strategy"], "PureMLStrategy")
                diag = p_payload["ml_diagnostics"]
                self.assertEqual(diag["hpo"]["hpo_family"], "tree")
                self.assertEqual(len(diag["native_importance"]), 14)
                self.assertGreater(len(diag["permutation_importance"]), 0)
                self.assertIsNotNone(diag["quant_metrics"])
                self.assertIsNotNone(diag["cross_validation"])
                self.assertIsNotNone(p_payload["regime_breakdown"])

                # Invalid PureML thresholds return 422
                bad_pure = client.post("/api/backtest", json={
                    "dataset_id": "SPY",
                    "strategy": "PureMLStrategy",
                    "params": {"model_type": "xgboost", "entry_threshold": 0.30, "exit_threshold": 0.60},
                })
                self.assertEqual(bad_pure.status_code, 422)

                # 3. MLHybridStrategy + Soft-Voting Meta-Ensemble (via /api/backtest + saved into history via /api/runs or direct store)
                bt_vote = client.post("/api/backtest", json={
                    "dataset_id": "SPY",
                    "strategy": "MLHybridStrategy",
                    "params": {
                        "base_strategy": "MACrossover",
                        "model_type": "voting_ensemble",
                        "ensemble_members": ["xgboost", "lightgbm", "logistic_regression", "mlp"],
                        "ensemble_weighting": "val_auc",
                        "feature_set": "extended",
                        "torch_epochs": 6,
                        "n_epochs": 150,
                        "tree_n_estimators": 30,
                    },
                })
                self.assertEqual(bt_vote.status_code, 200)
                v_payload = bt_vote.json()
                self.assertEqual(len(v_payload["ml_diagnostics"]["ensemble_summary"]["members"]), 4)
                self.assertGreater(len(v_payload["ml_diagnostics"]["permutation_importance"]), 0)

                # Save a PureMLStrategy run and a MACrossover run via /api/runs and verify Stress + Portfolio integration
                # Persisted runs use the real engine data path against the isolated stub TradingView cache.
                with patch.object(engine, "load_dataset", orig_engine_load):
                    r1 = client.post("/api/runs", json={
                        "dataset_id": "AMEX:SPY",
                        "strategy": "PureMLStrategy",
                        "params": {"model_type": "lightgbm", "tree_n_estimators": 30, "entry_threshold": 0.45, "exit_threshold": 0.35},
                    }).json()["run_id"]
                    r2 = client.post("/api/runs", json={
                        "dataset_id": "NASDAQ:QQQ",
                        "strategy": "MACrossover",
                        "params": {"short_window": 10, "long_window": 30},
                    }).json()["run_id"]

                    for rid in (r1, r2):
                        st = {}
                        for _ in range(200):
                            st = client.get(f"/api/jobs/{rid}").json()
                            if st["status"] in {"completed", "failed"}:
                                break
                            time.sleep(0.05)
                        self.assertEqual(st.get("status"), "completed", st.get("error"))

                # Parameter Sweep for PureMLStrategy (entry_threshold x exit_threshold)
                sw = sweep.run_parameter_sweep({
                    "dataset_id": "SPY",
                    "strategy": "PureMLStrategy",
                    "params": {"model_type": "lightgbm", "tree_n_estimators": 30},
                    "x_axis": {"name": "entry_threshold", "type": "number", "min": 0.35, "max": 0.65, "steps": 3},
                    "y_axis": {"name": "exit_threshold", "type": "number", "min": 0.25, "max": 0.55, "steps": 3},
                })
                self.assertEqual(sw["metadata"]["valid_cells"], 6)
                self.assertEqual(sw["metadata"]["total_cells"], 9)

                # Walk-Forward Analysis for PureMLStrategy + lightgbm and MLHybridStrategy + voting_ensemble
                wfa_pure = walk_forward.run_walk_forward_analysis({
                    "dataset_id": "SPY",
                    "strategy": "PureMLStrategy",
                    "n_folds": 3,
                    "params": {"model_type": "lightgbm", "tree_n_estimators": 30, "entry_threshold": 0.45, "exit_threshold": 0.35},
                })
                self.assertEqual(len(wfa_pure["folds"]), 3)

                wfa_vote = walk_forward.run_walk_forward_analysis({
                    "dataset_id": "SPY",
                    "strategy": "MLHybridStrategy",
                    "n_folds": 3,
                    "params": {
                        "base_strategy": "MACrossover",
                        "model_type": "voting_ensemble",
                        "ensemble_members": ["xgboost", "logistic_regression"],
                        "tree_n_estimators": 25,
                        "n_epochs": 150,
                    },
                })
                self.assertEqual(len(wfa_vote["folds"]), 3)

                # Monte Carlo + Friction Stress on PureMLStrategy payload
                mc_resp = client.post("/api/stress/monte-carlo", json={
                    "method": "daily_block_bootstrap",
                    "n_simulations": 500,
                    "trade_returns": [float(t["return_pct"]) for t in p_payload["trades"]],
                    "daily_returns": [0.002, -0.001, 0.003] * 10,
                    "actual_equity": [pt["equity"] for pt in p_payload["equity_curve"]],
                })
                self.assertEqual(mc_resp.status_code, 200)

                fr_resp = client.post("/api/stress/friction", json={
                    "price_series": [
                        {"date": pt["date"], "close": pt["close"], "signal": pt["signal"]}
                        for pt in p_payload["equity_curve"]
                    ],
                })
                self.assertEqual(fr_resp.status_code, 200)

                # Multi-Strategy Portfolio Builder combining PureMLStrategy + MACrossover runs
                port_job = client.post("/api/portfolio/build", json={
                    "run_ids": [r1, r2],
                    "weighting": "inverse_vol",
                    "rebalance": "monthly",
                })
                self.assertEqual(port_job.status_code, 200)
                p_jid = port_job.json()["run_id"]
                pst = {}
                for _ in range(80):
                    pst = client.get(f"/api/jobs/{p_jid}").json()
                    if pst["status"] in {"completed", "failed"}:
                        break
                    time.sleep(0.05)
                self.assertEqual(pst.get("status"), "completed")
                self.assertEqual(len(pst["result"]["sleeves"]), 2)
        finally:
            jm.shutdown(wait=True)
            store.close()
            tmp_dir.cleanup()


if __name__ == "__main__":
    unittest.main()
